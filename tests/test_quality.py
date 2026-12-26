from datetime import date

from orderflow.pipeline import with_commission
from orderflow.quality import evaluate, failure_counts, tag_failures

CHECKS = {
    "min_rows": 1, "max_quarantine_ratio": 0.05, "max_duplicate_ratio": 0.1,
    "max_volume_change": 0.5,
}


def test_clean_batch_passes():
    assert evaluate(100, 5, 10, {}, CHECKS, [100, 110]).passed


def test_each_batch_check_can_fail():
    assert "quarantine" in evaluate(100, 6, 0, {}, CHECKS, []).violations[0]
    assert "duplicate" in evaluate(100, 0, 11, {}, CHECKS, []).violations[0]
    assert "volume" in evaluate(40, 0, 0, {}, CHECKS, [100]).violations[0]


def test_empty_batch_fails_without_dividing_by_zero():
    assert evaluate(0, 0, 0, {}, CHECKS, [100]).violations == ["min_rows: 0 < 1"]


def test_all_reasons_are_reported_and_null_is_a_failure(spark):
    rules = [("positive", "x > 0"), ("small", "x < 10"), ("named", "n IS NOT NULL")]
    df = spark.createDataFrame([(5, "a"), (None, None), (50, "b"), (-1, "c")], "x INT, n STRING")
    tagged = tag_failures(df, rules)
    got = {r["n"]: r["_failed"] for r in tagged.collect()}
    assert got == {"a": [], None: ["positive", "small", "named"], "b": ["small"],
                   "c": ["positive"]}
    assert failure_counts(tagged, rules) == (4, 3, {"positive": 2, "small": 2, "named": 1})


def test_commission_rate_changes_exactly_on_its_start_date(spark):
    day = [date(2026, 1, d) for d in range(1, 5)]
    rates = spark.createDataFrame(
        [("S1", day[0], day[2], 1000), ("S1", day[2], day[3], 2000)],
        "seller_id STRING, valid_from DATE, valid_to DATE, commission_bps INT",
    )
    events = spark.createDataFrame(
        [("S1", d, 10_000) for d in day] + [("S2", day[0], 10_000)],
        "seller_id STRING, event_date DATE, amount_paise BIGINT",
    )
    got = [tuple(r) for r in with_commission(events, rates)
           .select("seller_id", "event_date", "commission_paise").collect()]
    # One row per event (no double match), and a missing rate stays visible as null.
    assert sorted(got) == [
        ("S1", day[0], 1000), ("S1", day[1], 1000), ("S1", day[2], 2000), ("S1", day[3], None),
        ("S2", day[0], None),
    ]
