"""Data quality gate: declarative rules, evaluated in a single pass over the batch."""

from dataclasses import dataclass, field
from statistics import median

import yaml
from pyspark.sql import functions as F


@dataclass(frozen=True)
class Rules:
    row_rules: list
    batch_checks: dict

    @classmethod
    def load(cls, path):
        with open(path) as f:
            raw = yaml.safe_load(f)
        return cls([(r["name"], r["expr"]) for r in raw["row_rules"]], raw["batch_checks"])


@dataclass
class Audit:
    rows: int
    quarantined: int
    duplicates: int
    failures_by_rule: dict
    violations: list = field(default_factory=list)

    @property
    def passed(self):
        return not self.violations


def tag_failures(df, row_rules):
    """Add `_failed`, the array of rule names each row breaks. Narrow: no shuffle."""
    checks = [
        # coalesce: `NULL >= 0` is NULL, and an unknown must not pass as good.
        F.when(~F.coalesce(F.expr(expr), F.lit(False)), F.lit(name))
        for name, expr in row_rules
    ]
    return df.withColumn("_failed", F.array_compact(F.array(*checks)))


def failure_counts(tagged, row_rules):
    """Total, quarantined and per-rule counts from one aggregation."""
    row = tagged.agg(
        F.count(F.lit(1)).alias("rows"),
        F.count_if(F.size("_failed") > 0).alias("quarantined"),
        *[F.count_if(F.array_contains("_failed", n)).alias(f"r_{n}") for n, _ in row_rules],
    ).first()
    return row["rows"], row["quarantined"], {n: row[f"r_{n}"] for n, _ in row_rules}


def evaluate(rows, quarantined, duplicates, by_rule, checks, history):
    """Batch-level decision. Pure Python, so it is unit tested without Spark."""
    audit = Audit(rows, quarantined, duplicates, by_rule)
    if rows < checks["min_rows"]:
        audit.violations.append(f"min_rows: {rows} < {checks['min_rows']}")
        return audit
    for name, count in (("quarantine", quarantined), ("duplicate", duplicates)):
        limit = checks[f"max_{name}_ratio"]
        if count / rows > limit:
            audit.violations.append(f"max_{name}_ratio: {count / rows:.4f} > {limit}")
    if history:
        base = median(history)
        change = abs(rows - base) / base
        if change > checks["max_volume_change"]:
            audit.violations.append(
                f"max_volume_change: {change:.2f} > {checks['max_volume_change']}"
            )
    return audit
