"""A bad batch must leave the published tables alone, and recover once it is fixed."""

from dataclasses import replace

import pytest
from helpers import Lake, assert_same, snapshot
from pyspark.sql import functions as F

from orderflow.generate import clean_events
from orderflow.pipeline import GateFailed, publish_silver


def test_blocked_batch_then_recovery(spark, tmp_path, cfg, rules, rates):
    lake = Lake(spark, tmp_path, cfg, rules, rates)
    lake.deliver(0)
    lake.run(0)
    silver, gold = snapshot(lake.read("silver")), snapshot(lake.read("gold"))

    lake.deliver(1, replace(cfg, bad_share=0.2))
    with pytest.raises(GateFailed, match="max_quarantine_ratio"):
        lake.run(1)
    assert snapshot(lake.read("silver")) == silver
    assert snapshot(lake.read("gold")) == gold
    # The evidence is kept for whoever investigates.
    assert lake.read("quarantine").where("batch = 1").count() == 600
    assert not lake.read("audits").where("batch = 1").first()["passed"]

    lake.deliver(1)
    assert lake.run(1).passed
    assert_same(
        lake.events(), clean_events(spark, cfg, 0).unionByName(clean_events(spark, cfg, 1))
    )
    assert lake.read("audits").where("batch = 1").count() == 1


def test_pruned_and_unpruned_merge_agree(spark, tmp_path, cfg, rules, rates):
    lake = Lake(spark, tmp_path, cfg, rules, rates)
    for b in range(2):
        lake.deliver(b)
        lake.run(b)
    other = replace(lake.paths, root=lake.paths.root + "_unpruned")
    lake.read("staged").write.format("delta").partitionBy("batch").save(other.staged)
    for b in range(2):
        publish_silver(spark, other, b, prune=False)
    assert_same(lake.events(), spark.read.format("delta").load(other.silver))


def test_known_limit_changed_timestamp_is_not_recognised_as_duplicate(
    spark, tmp_path, cfg, rules, rates
):
    """Documents the assumption behind partition pruning rather than hiding it."""
    lake = Lake(spark, tmp_path, cfg, rules, rates)
    lake.deliver(0)
    lake.run(0)
    row = lake.read("staged").limit(1).withColumn("batch", F.lit(1)).withColumn(
        "event_ts", F.expr("event_ts - INTERVAL 2 DAYS")
    ).withColumn("event_date", F.to_date("event_ts"))
    event_id = row.first()["event_id"]
    row.write.format("delta").mode("append").save(lake.paths.staged)
    publish_silver(spark, lake.paths, 1)
    assert lake.read("silver").where(F.col("event_id") == event_id).count() == 2
