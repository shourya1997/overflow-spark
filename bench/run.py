"""Measure one design choice at a time.

    python bench/run.py {prepare,quality,join,merge,gold} [--reps 3]

Variants are interleaved (A B C, A B C, ...) after one unrecorded warm-up round, so JIT and
file cache effects do not favour whichever runs last. Timings are wall clock. Task-level
numbers come from the Spark event log. Results are written to bench/results/<name>.json.
"""

import argparse
import json
import os
import shutil
import statistics
import time
from collections import defaultdict
from functools import reduce
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from orderflow.generate import GenConfig, clean_events, seller_rates
from orderflow.pipeline import Paths, build_gold, publish_silver
from orderflow.quality import Rules, failure_counts, tag_failures
from orderflow.session import get_spark

ROOT = Path("data/bench")
LOGS = ROOT / "eventlogs"
RESULTS = Path("bench/results")
DAYS = 30
CFG = GenConfig(rows_per_batch=500_000, sellers=200_000, hot_share=0.5)


def session():
    shutil.rmtree(LOGS, ignore_errors=True)
    LOGS.mkdir(parents=True)
    return get_spark("bench", memory="8g", extra={
        "spark.eventLog.enabled": "true",
        "spark.eventLog.dir": LOGS.resolve().as_uri(),
        "spark.eventLog.compress": "false",
        "spark.eventLog.rolling.enabled": "false",
    })


def noop(df):
    """Run the whole plan and discard the rows, so output I/O is not measured."""
    df.write.format("noop").mode("overwrite").save()


def measure(spark, name, variants, reps, facts=None, reset=None):
    times = defaultdict(list)
    for rep in range(reps + 1):
        for label, fn in variants.items():
            if reset:
                reset()
            spark.sparkContext.setLocalProperty("bench.label", f"{label}#{rep}")
            t = time.perf_counter()
            fn()
            elapsed = time.perf_counter() - t
            spark.sparkContext.setLocalProperty("bench.label", None)
            if rep:
                times[label].append(round(elapsed, 2))
            print(f"{name:8} rep {rep} {label:34} {elapsed:6.2f}s", flush=True)
    spark.stop()
    tasks = task_metrics()
    out = {
        "experiment": name, "cores": 4, "reps": reps, "facts": facts or {},
        "variants": {
            label: {"median_s": statistics.median(ts), "all_s": ts, **tasks.get(label, {})}
            for label, ts in times.items()
        },
    }
    RESULTS.mkdir(exist_ok=True)
    (RESULTS / f"{name}.json").write_text(json.dumps(out, indent=2) + "\n")
    print(json.dumps(out, indent=2))


def task_metrics():
    """Per label, from the last repetition: the stage holding the longest task, and totals."""
    stage_label, stage_tasks = {}, defaultdict(list)
    for path in LOGS.iterdir():
        for line in path.open():
            e = json.loads(line)
            if e["Event"] == "SparkListenerJobStart":
                label = (e.get("Properties") or {}).get("bench.label")
                if label:
                    stage_label.update({s: label for s in e["Stage IDs"]})
            elif e["Event"] == "SparkListenerTaskEnd" and e.get("Task Metrics"):
                stage_tasks[e["Stage ID"]].append(e)
    runs = defaultdict(list)
    for stage, label in stage_label.items():
        if stage in stage_tasks:
            runs[label].append(stage_tasks[stage])
    out = {}
    for key in sorted(runs, key=lambda k: int(k.split("#")[1])):
        stages = runs[key]
        ms = [[t["Task Info"]["Finish Time"] - t["Task Info"]["Launch Time"] for t in s]
              for s in stages]
        worst = max(ms, key=max)
        every = [t["Task Metrics"] for s in stages for t in s]
        out[key.split("#")[0]] = {
            "slowest_stage_tasks": len(worst),
            "slowest_task_s": round(max(worst) / 1000, 2),
            "median_task_s": round(statistics.median(worst) / 1000, 2),
            "shuffle_write_mb": round(
                sum(m["Shuffle Write Metrics"]["Shuffle Bytes Written"] for m in every) / 1e6, 1),
            "spill_mb": round(sum(m["Disk Bytes Spilled"] for m in every) / 1e6, 1),
        }
    return out


def prepare(_):
    """30 days of clean events as silver, plus one more day staged for the merge."""
    shutil.rmtree(ROOT, ignore_errors=True)
    spark = session()
    paths = Paths(str(ROOT))
    days = [clean_events(spark, CFG, b).withColumn("batch", F.lit(b)) for b in range(DAYS + 1)]
    dated = [d.withColumn("event_date", F.to_date("event_ts")) for d in days]
    (reduce(lambda a, b: a.unionByName(b), dated[:DAYS]).repartition(16, "event_date")
        .write.format("delta").partitionBy("event_date").save(paths.silver))
    dated[DAYS].write.format("delta").partitionBy("batch").save(paths.staged)
    seller_rates(spark, CFG).write.format("delta").save(paths.rates)
    print(spark.read.format("delta").load(paths.silver).count(), "silver rows")
    spark.stop()


def load(spark, name):
    return spark.read.format("delta").load(getattr(Paths(str(ROOT)), name))


def quality(reps):
    spark = session()
    rules = Rules.load("conf/rules.yaml").row_rules
    df = (load(spark, "silver").withColumn("_corrupt", F.lit(None).cast("string"))
          .withColumn("batch_date", F.date_add("event_date", 1)))

    def per_rule():
        for name, expr in rules:
            df.where(~F.coalesce(F.expr(expr), F.lit(False))).count()
            assert name

    def direct():
        bad = [~F.coalesce(F.expr(e), F.lit(False)) for _, e in rules]
        df.agg(F.count(F.lit(1)), F.count_if(reduce(lambda a, b: a | b, bad)),
               *[F.count_if(b) for b in bad]).first()

    measure(spark, "quality", {
        "one job per rule": per_rule,
        "single pass over _failed array": lambda: failure_counts(tag_failures(df, rules), rules),
        "single pass, direct counts": direct,
    }, reps, {"rows": DAYS * CFG.rows_per_batch, "rules": len(rules)})


def join(reps):
    spark = session()
    ev, rates = load(spark, "silver"), load(spark, "rates")
    salts = 16
    base = {
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
    }
    aqe = "spark.sql.adaptive.enabled"
    skew = "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes"
    advisory = "spark.sql.adaptive.advisoryPartitionSizeInBytes"

    def result(e, r, on):
        cond = on & (e.event_date >= r.valid_from) & (e.event_date < r.valid_to)
        return e.join(r, cond, "left").select(
            e.event_id, F.expr("amount_paise * commission_bps DIV 10000").alias("c"))

    def run(conf, build):
        def go():
            for k, v in {**base, **conf}.items():
                spark.conf.set(k, v)
            try:
                noop(build())
            finally:
                for k in {**base, **conf}:
                    spark.conf.unset(k)
        return go

    def plain():
        return result(ev, rates, ev.seller_id == rates.seller_id)

    def salted():
        e = ev.withColumn("salt", F.pmod(F.xxhash64("event_id"), F.lit(salts)).cast("int"))
        r = rates.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(salts - 1))))
        return result(e, r, (e.seller_id == r.seller_id) & (e.salt == r.salt))

    def broadcast():
        return result(ev, F.broadcast(rates), ev.seller_id == rates.seller_id)

    checks = {n: tuple(f().agg(F.count("c"), F.sum("c")).first())
              for n, f in (("plain", plain), ("salted", salted), ("broadcast", broadcast))}
    assert len(set(checks.values())) == 1, checks
    measure(spark, "join", {
        "sort-merge, AQE off": run({aqe: "false"}, plain),
        "sort-merge, AQE defaults": run({aqe: "true"}, plain),
        "sort-merge, AQE tuned (16 MB)": run({aqe: "true", skew: "16m", advisory: "16m"}, plain),
        "sort-merge, salted, AQE off": run({aqe: "false"}, salted),
        "broadcast": run({}, broadcast),
    }, reps, {"rows": DAYS * CFG.rows_per_batch, "rate_rows": CFG.sellers * CFG.rate_versions,
              "hot_seller_share": CFG.hot_share, "salts": salts})


def merge(reps):
    spark = session()
    paths = Paths(str(ROOT))
    table = DeltaTable.forPath(spark, paths.silver)
    files = {}

    def go(label, prune):
        def f():
            publish_silver(spark, paths, DAYS, prune=prune)
            m = table.history(1).first()["operationMetrics"]
            files[label] = {k: m.get(k) for k in ("numTargetRowsInserted", "executionTimeMs")}
        return f

    before = table.toDF().count()
    facts = {"target_rows": before, "source_rows": CFG.rows_per_batch, "metrics": files}
    measure(spark, "merge", {
        "no pruning": go("no pruning", False), "pruned to batch dates": go("pruned", True),
    }, reps, facts, reset=lambda: table.restoreToVersion(0))
    spark = session()
    DeltaTable.forPath(spark, paths.silver).restoreToVersion(0)
    spark.stop()


def gold(reps):
    spark = session()
    paths = Paths(str(ROOT))
    rates = load(spark, "rates")
    dates = [r[0] for r in load(spark, "staged").select("event_date").distinct().collect()]
    known = [r[0] for r in load(spark, "silver").select("event_date").distinct().collect()]
    dates = sorted(set(dates) & set(known))
    build_gold(spark, paths, rates)
    measure(spark, "gold", {
        "full rebuild": lambda: build_gold(spark, paths, rates),
        "affected days only": lambda: build_gold(spark, paths, rates, dates),
    }, reps, {"rows": DAYS * CFG.rows_per_batch, "days_total": len(known),
              "days_recomputed": len(dates)})


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("experiment", choices=["prepare", "quality", "join", "merge", "gold"])
    p.add_argument("--reps", type=int, default=3)
    a = p.parse_args()
    os.environ.setdefault("PYTHONUNBUFFERED", "1")
    globals()[a.experiment](a.reps)
