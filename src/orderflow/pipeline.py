"""Batch pipeline: landing JSON -> bronze -> staged -> audit -> silver -> gold.

Write-audit-publish: a batch is cleaned into a staging table, audited there, and only
merged into silver if the audit passes. Each step can be re-run for the same batch
without changing the result.
"""

import json
from dataclasses import dataclass
from datetime import UTC, datetime

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

from .quality import evaluate, failure_counts, tag_failures
from .schemas import EVENT_COLUMNS, RAW_EVENT


class GateFailed(RuntimeError):
    def __init__(self, batch, audit):
        super().__init__(f"batch {batch} blocked: {'; '.join(audit.violations)}")
        self.audit = audit


@dataclass(frozen=True)
class Paths:
    root: str

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        return f"{self.root}/{name}"


def _exists(spark, path):
    return DeltaTable.isDeltaTable(spark, path)


def _replace_batch(df, path, batch):
    """Overwrite only this batch's partition, so a retry replaces instead of appending."""
    (
        df.write.format("delta").mode("overwrite").partitionBy("batch")
        .option("replaceWhere", f"batch = {batch}").save(path)
    )


def ingest_bronze(spark, landing, paths, batch, batch_date):
    """Keep the raw values, plus where each row came from. No filtering here."""
    raw = (
        spark.read.schema(RAW_EVENT)
        .option("mode", "PERMISSIVE").option("columnNameOfCorruptRecord", "_corrupt")
        .json(f"{landing}/batch={batch}")
        .withColumn("source_file", F.col("_metadata.file_name"))
        .withColumn("batch_date", F.lit(batch_date))
        .withColumn("batch", F.lit(batch))
    )
    _replace_batch(raw, paths.bronze, batch)


def dedupe(df):
    """One row per event_id. The tie-break makes the choice repeatable."""
    w = Window.partitionBy("event_id").orderBy(F.col("event_ts").desc(), F.xxhash64(*df.columns))
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def stage_and_audit(spark, paths, batch, rules):
    bronze = spark.read.format("delta").load(paths.bronze).where(F.col("batch") == batch)
    tagged = tag_failures(bronze, rules.row_rules)

    _replace_batch(tagged.where(F.size("_failed") > 0), paths.quarantine, batch)
    good = tagged.where(F.size("_failed") == 0).select(
        *EVENT_COLUMNS, F.to_date("event_ts").alias("event_date"), "batch"
    )
    _replace_batch(dedupe(good), paths.staged, batch)

    rows, quarantined, by_rule = failure_counts(tagged, rules.row_rules)
    staged_rows = (
        spark.read.format("delta").load(paths.staged).where(F.col("batch") == batch).count()
    )
    duplicates = rows - quarantined - staged_rows
    history = []
    if _exists(spark, paths.audits):
        history = [
            r["rows"]
            for r in spark.read.format("delta").load(paths.audits)
            .where((F.col("batch") < batch) & F.col("passed")).select("rows").collect()
        ]
    audit = evaluate(rows, quarantined, duplicates, by_rule, rules.batch_checks, history)
    record = spark.createDataFrame(
        [(batch, rows, quarantined, duplicates, json.dumps(by_rule),
          audit.violations, audit.passed, datetime.now(UTC))],
        "batch INT, rows BIGINT, quarantined BIGINT, duplicates BIGINT, by_rule STRING, "
        "violations ARRAY<STRING>, passed BOOLEAN, audited_at TIMESTAMP",
    )
    _replace_batch(record, paths.audits, batch)
    return audit


def _date_list(dates):
    return ", ".join(f"DATE'{d}'" for d in dates)


def publish_silver(spark, paths, batch, prune=True):
    """Insert events not already in silver. Returns the event dates the batch touches.

    `prune` adds the batch's event dates to the merge condition as literals, so Delta skips
    every other partition of the target. It relies on a redelivered event keeping its
    event_ts; if that changed across midnight, the old copy would not be found.
    """
    staged = spark.read.format("delta").load(paths.staged).where(F.col("batch") == batch)
    dates = sorted(r["event_date"] for r in staged.select("event_date").distinct().collect())
    if not _exists(spark, paths.silver):
        staged.limit(0).write.format("delta").partitionBy("event_date").save(paths.silver)
    if not dates:
        return []
    condition = "t.event_id = s.event_id AND t.event_date = s.event_date"
    if prune:
        condition += f" AND t.event_date IN ({_date_list(dates)})"
    (
        DeltaTable.forPath(spark, paths.silver).alias("t")
        .merge(staged.alias("s"), condition).whenNotMatchedInsertAll().execute()
    )
    return dates


def with_commission(events, rates):
    """Attach the commission rate that was valid on the event's own date."""
    r = F.broadcast(rates)
    return events.join(
        r,
        (events.seller_id == r.seller_id)
        & (events.event_date >= r.valid_from) & (events.event_date < r.valid_to),
        "left",
    ).select(
        events["*"],
        F.expr("amount_paise * commission_bps DIV 10000").alias("commission_paise"),
    )


def seller_daily(events):
    placed = F.col("event_type") == "placed"
    return events.groupBy("event_date", "seller_id").agg(
        F.count_if(placed).alias("orders_placed"),
        F.sum(F.when(placed, F.col("amount_paise")).otherwise(0)).alias("gmv_paise"),
        F.sum(F.when(placed, F.col("commission_paise")).otherwise(0)).alias("commission_paise"),
        F.count_if(F.col("event_type") == "cancelled").alias("cancelled"),
        F.count_if(F.col("event_type") == "returned").alias("returned"),
    )


def build_gold(spark, paths, rates, dates=None):
    """Recompute whole days. `dates=None` rebuilds everything; otherwise only those days."""
    if dates is not None and not dates:
        return
    silver = spark.read.format("delta").load(paths.silver)
    if dates is not None:
        silver = silver.where(F.col("event_date").isin(list(dates)))
    out = seller_daily(with_commission(silver, rates))
    writer = out.write.format("delta").mode("overwrite").partitionBy("event_date")
    if dates is not None and _exists(spark, paths.gold):
        writer = writer.option("replaceWhere", f"event_date IN ({_date_list(dates)})")
    writer.save(paths.gold)


def run_batch(spark, landing, paths, batch, batch_date, rules, rates):
    ingest_bronze(spark, landing, paths, batch, batch_date)
    audit = stage_and_audit(spark, paths, batch, rules)
    if not audit.passed:
        raise GateFailed(batch, audit)
    dates = publish_silver(spark, paths, batch)
    build_gold(spark, paths, rates, dates)
    return audit
