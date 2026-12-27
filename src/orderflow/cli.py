"""python -m orderflow.cli --root data/demo --batches 3 --rows 100000"""

import argparse
import sys

from .generate import GenConfig, batch_date, seller_rates, write_batch
from .pipeline import GateFailed, Paths, run_batch
from .quality import Rules
from .session import get_spark


def main(argv=None):
    p = argparse.ArgumentParser(description="Generate batches and run the pipeline on them.")
    p.add_argument("--root", default="data/demo")
    p.add_argument("--rules", default="conf/rules.yaml")
    p.add_argument("--batches", type=int, default=3)
    p.add_argument("--rows", type=int, default=100_000)
    p.add_argument("--break-batch", type=int, help="give this batch 20%% bad rows")
    args = p.parse_args(argv)

    spark = get_spark()
    rules, paths = Rules.load(args.rules), Paths(f"{args.root}/lake")
    base = GenConfig(rows_per_batch=args.rows)
    rates = seller_rates(spark, base).cache()
    blocked = 0
    for b in range(args.batches):
        cfg = GenConfig(rows_per_batch=args.rows, bad_share=0.2) if b == args.break_batch else base
        write_batch(spark, cfg, b, f"{args.root}/landing")
        try:
            a = run_batch(
                spark, f"{args.root}/landing", paths, b, batch_date(cfg, b), rules, rates
            )
            print(f"batch {b}: published rows={a.rows} quarantined={a.quarantined} "
                  f"duplicates={a.duplicates}")
        except GateFailed as e:
            blocked += 1
            print(e)
    spark.read.format("delta").load(paths.gold).orderBy(
        "event_date", "orders_placed", ascending=[True, False]
    ).show(5)
    spark.stop()
    return 1 if blocked else 0


if __name__ == "__main__":
    sys.exit(main())
