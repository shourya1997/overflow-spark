from pyspark.sql import functions as F

from orderflow.generate import batch_date, write_batch
from orderflow.pipeline import Paths, run_batch
from orderflow.schemas import EVENT_COLUMNS


class Lake:
    """A pipeline rooted in a temp folder."""

    def __init__(self, spark, tmp, cfg, rules, rates):
        self.spark, self.cfg, self.rules, self.rates = spark, cfg, rules, rates
        self.landing = f"{tmp}/landing"
        self.paths = Paths(f"{tmp}/lake")

    def deliver(self, batch, cfg=None):
        write_batch(self.spark, cfg or self.cfg, batch, self.landing)

    def run(self, batch):
        return run_batch(
            self.spark, self.landing, self.paths, batch, batch_date(self.cfg, batch),
            self.rules, self.rates,
        )

    def read(self, table):
        return self.spark.read.format("delta").load(getattr(self.paths, table))

    def events(self):
        return self.read("silver").select(*EVENT_COLUMNS)


def assert_same(a, b):
    """Equal as multisets of rows: order is ignored, duplicates are not."""
    b = b.select(*a.columns)
    assert a.count() == b.count()
    assert a.exceptAll(b).isEmpty()
    assert b.exceptAll(a).isEmpty()


def snapshot(df):
    return sorted(map(tuple, df.select(*[F.col(c).cast("string") for c in df.columns]).collect()),
                  key=str)
