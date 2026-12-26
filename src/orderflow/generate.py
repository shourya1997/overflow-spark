"""Deterministic synthetic marketplace events with known, injected defects.

Every value is a pure function of a row number and a seed, so the exact clean answer is
known and tests can compare the pipeline's output with it row by row.

Per batch (one batch = one day of arrivals):
  * one hot seller receives `hot_share` of all events (join skew)
  * `late_share` of events happened one to three days before they arrived
  * `dup_share` of events are delivered twice in the same batch
  * `redelivered_share` of the previous batch's events are delivered again (cross-batch dups)
  * `bad_share` of extra records are invalid, split evenly across five defect kinds
"""

from dataclasses import dataclass
from datetime import date, timedelta

from pyspark.sql import functions as F

HOT_SELLER = "S000000"
DEFECTS = ["null_order_id", "unknown_event_type", "negative_amount", "future_ts", "malformed"]


@dataclass(frozen=True)
class GenConfig:
    rows_per_batch: int = 100_000
    sellers: int = 5_000
    hot_share: float = 0.30
    late_share: float = 0.03
    dup_share: float = 0.02
    redelivered_share: float = 0.01
    bad_share: float = 0.01
    seed: int = 7
    start: date = date(2026, 1, 1)
    rate_versions: int = 4


def _u(name, seed, *cols):
    """Uniform [0, 1) from a hash. Unlike rand(), it does not depend on partitioning."""
    h = F.xxhash64(F.lit(name), F.lit(seed), *cols)
    return F.pmod(h, F.lit(1_000_000_007)) / F.lit(1_000_000_007.0)


def batch_date(cfg, batch):
    return cfg.start + timedelta(days=batch)


def clean_events(spark, cfg, batch):
    """The distinct valid events first delivered in `batch`: the ground truth."""
    n = F.col("id")
    day = F.lit(batch_date(cfg, batch)).cast("timestamp")
    s = cfg.seed
    late_days = F.when(
        _u("late", s, n) < cfg.late_share, 1 + F.floor(_u("lateby", s, n) * 3)
    ).otherwise(0)
    seconds = F.floor(_u("sec", s, n) * 86_400)
    offset = (seconds - late_days * 86_400).cast("long")
    seller = F.when(_u("hot", s, n) < cfg.hot_share, F.lit(0)).otherwise(
        1 + F.floor(_u("seller", s, n) * (cfg.sellers - 1))
    )
    e = _u("etype", s, n)
    event_type = (
        F.when(e < 0.40, "placed").when(e < 0.65, "shipped").when(e < 0.88, "delivered")
        .when(e < 0.95, "cancelled").otherwise("returned")
    )
    first = batch * cfg.rows_per_batch
    return spark.range(first, first + cfg.rows_per_batch).select(
        F.format_string("E%012d", n).alias("event_id"),
        F.format_string("O%012d", F.floor(n / 3)).alias("order_id"),
        F.format_string("S%06d", seller.cast("long")).alias("seller_id"),
        event_type.alias("event_type"),
        F.timestamp_seconds(F.unix_timestamp(day) + offset).alias("event_ts"),
        (10_000 + F.floor(_u("amt", s, n) * 490_000)).cast("long").alias("amount_paise"),
        F.when(_u("pay", s, n) < 0.6, "cod").otherwise("prepaid").alias("payment_mode"),
    )


def _bad_events(spark, cfg, batch):
    count = int(cfg.rows_per_batch * cfg.bad_share)
    base = clean_events(spark, cfg, batch).limit(count)
    k = F.pmod(F.substring("event_id", 2, 12).cast("long"), F.lit(len(DEFECTS)))
    kind = F.element_at(F.array(*[F.lit(d) for d in DEFECTS]), (k + 1).cast("int"))
    return base.withColumn("defect", kind).select(
        F.concat(F.lit("B"), F.substring("event_id", 2, 12)).alias("event_id"),
        F.when(F.col("defect") != "null_order_id", F.col("order_id")).alias("order_id"),
        "seller_id",
        F.when(F.col("defect") == "unknown_event_type", "teleported")
        .otherwise(F.col("event_type")).alias("event_type"),
        F.when(F.col("defect") == "future_ts", F.expr("event_ts + INTERVAL 400 DAYS"))
        .otherwise(F.col("event_ts")).alias("event_ts"),
        F.when(F.col("defect") == "negative_amount", -F.col("amount_paise"))
        .otherwise(F.col("amount_paise")).alias("amount_paise"),
        "payment_mode",
        "defect",
    )


def write_batch(spark, cfg, batch, landing):
    """Write one batch of JSON lines to <landing>/batch=<n>."""
    clean = clean_events(spark, cfg, batch)
    parts = [clean, clean.where(_u("dup", cfg.seed, F.col("event_id")) < cfg.dup_share)]
    if batch > 0:
        prev = clean_events(spark, cfg, batch - 1)
        parts.append(prev.where(_u("redo", cfg.seed, F.col("event_id")) < cfg.redelivered_share))
    good = parts[0]
    for p in parts[1:]:
        good = good.unionByName(p)
    rows = good.withColumn("defect", F.lit(None).cast("string"))
    if cfg.bad_share > 0:
        rows = rows.unionByName(_bad_events(spark, cfg, batch))
    line = F.to_json(F.struct(*[c for c in rows.columns if c != "defect"]))
    # A malformed record is a line that was cut off half way.
    text = F.when(F.col("defect") == "malformed", F.substring(line, 1, 60)).otherwise(line)
    path = f"{landing}/batch={batch}"
    rows.select(text.alias("value")).write.mode("overwrite").text(path)
    return path


def seller_rates(spark, cfg):
    """Commission history per seller (SCD type 2): half-open [valid_from, valid_to)."""
    span = 30
    v = F.col("version")
    start = F.lit(cfg.start)
    return (
        spark.range(cfg.sellers).withColumnRenamed("id", "s")
        .crossJoin(spark.range(cfg.rate_versions).withColumnRenamed("id", "version"))
        .select(
            F.format_string("S%06d", "s").alias("seller_id"),
            # The first version reaches back far enough to cover late events.
            F.when(v == 0, F.date_sub(start, 365))
            .otherwise(F.date_add(start, F.floor(v * span / cfg.rate_versions).cast("int")))
            .alias("valid_from"),
            F.when(v == cfg.rate_versions - 1, F.lit(date(9999, 12, 31)))
            .otherwise(F.date_add(start, F.floor((v + 1) * span / cfg.rate_versions).cast("int")))
            .alias("valid_to"),
            (500 + F.floor(_u("bps", cfg.seed, F.col("s"), v) * 1500)).cast("int")
            .alias("commission_bps"),
        )
    )
