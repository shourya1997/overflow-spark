"""End to end, against the generator's known answer."""

from dataclasses import replace

import pytest
from helpers import Lake, assert_same, snapshot
from pyspark.sql import functions as F

from orderflow.generate import clean_events
from orderflow.pipeline import build_gold, dedupe


@pytest.fixture(scope="module")
def lake(spark, tmp_path_factory, cfg, rules, rates):
    lake = Lake(spark, tmp_path_factory.mktemp("lake"), cfg, rules, rates)
    lake.audits = []
    for b in range(3):
        lake.deliver(b)
        lake.audits.append(lake.run(b))
    return lake


def truth(lake, batches):
    out = clean_events(lake.spark, lake.cfg, 0)
    for b in range(1, batches):
        out = out.unionByName(clean_events(lake.spark, lake.cfg, b))
    return out


def test_silver_equals_ground_truth(lake):
    assert_same(lake.events(), truth(lake, 3))


def test_every_defect_kind_is_quarantined_for_the_right_reason(lake):
    # 1% of 3000 rows = 30 bad rows a batch, six of each of the five kinds.
    by_rule = lake.audits[0].failures_by_rule
    assert lake.audits[0].quarantined == 30
    for rule in ("known_event_type", "amount_not_negative", "not_from_future"):
        # Malformed lines also fail these, because their columns are null.
        assert by_rule[rule] >= 6
    assert by_rule["parseable"] == 6
    reasons = {
        tuple(r["_failed"])
        for r in lake.read("quarantine").where("_corrupt IS NULL").select("_failed").collect()
    }
    assert reasons == {("order_id_present",), ("known_event_type",), ("amount_not_negative",),
                       ("not_from_future",)}


def test_no_row_is_lost(lake):
    """Every landed line is either staged, quarantined or counted as a duplicate."""
    for b, audit in enumerate(lake.audits):
        landed = lake.spark.read.text(f"{lake.landing}/batch={b}").count()
        staged = lake.read("staged").where(F.col("batch") == b).count()
        assert landed == audit.rows == staged + audit.quarantined + audit.duplicates


def test_incremental_gold_equals_full_rebuild(lake, spark):
    incremental = snapshot(lake.read("gold"))
    full = replace(lake.paths, root=lake.paths.root + "_full")
    lake.read("silver").write.format("delta").partitionBy("event_date").save(full.silver)
    build_gold(spark, full, lake.rates)
    assert incremental == snapshot(spark.read.format("delta").load(full.gold))


def test_gold_matches_a_plain_python_calculation(lake):
    rates = [r.asDict() for r in lake.rates.collect()]
    expected = {}
    for e in truth(lake, 3).withColumn("d", F.to_date("event_ts")).collect():
        if e["event_type"] != "placed":
            continue
        bps = [r["commission_bps"] for r in rates
               if r["seller_id"] == e["seller_id"] and r["valid_from"] <= e["d"] < r["valid_to"]]
        assert len(bps) == 1
        n, gmv, com = expected.get((e["d"], e["seller_id"]), (0, 0, 0))
        expected[(e["d"], e["seller_id"])] = (
            n + 1, gmv + e["amount_paise"], com + e["amount_paise"] * bps[0] // 10000)
    got = {
        (r["event_date"], r["seller_id"]):
            (r["orders_placed"], r["gmv_paise"], r["commission_paise"])
        for r in lake.read("gold").where("orders_placed > 0").collect()
    }
    assert got == expected


def test_rerunning_a_batch_changes_nothing(lake):
    tables = ("silver", "gold", "quarantine", "staged", "bronze")
    before = {t: snapshot(lake.read(t)) for t in tables}
    lake.run(1)
    for t in tables:
        assert snapshot(lake.read(t)) == before[t], t


def test_dedupe_is_repeatable_whatever_the_partitioning(lake, spark):
    df = spark.createDataFrame(
        [("a", "2026-01-01 00:00:00", 1), ("a", "2026-01-01 00:00:00", 2),
         ("a", "2025-12-31 00:00:00", 3), ("b", "2026-01-01 00:00:00", 4)],
        "event_id STRING, ts STRING, v INT",
    ).withColumn("event_ts", F.to_timestamp("ts"))
    results = {str(snapshot(dedupe(df.repartition(n)))) for n in (1, 2, 5)}
    assert len(results) == 1
    assert dedupe(df).count() == 2
