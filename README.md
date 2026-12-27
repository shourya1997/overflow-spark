# orderflow-spark

A PySpark and Delta Lake pipeline for marketplace order events. Its main idea is
**write-audit-publish**: every batch is cleaned into a staging table and audited there, and it
reaches the published tables only if it passes.

This is a personal learning project on synthetic data. It runs on one
machine and has never carried production traffic.

```
landing JSON ─► bronze ─► rules ─┬─► quarantine  (bad rows, with every reason)
                                 └─► staged ─► audit ─┬─ fail ─► stop, nothing published
                                                      └─ pass ─► MERGE into silver ─► gold
```

## What it handles

| Problem in the data | What the pipeline does |
|---|---|
| The same event delivered twice in one batch | Window dedupe with a repeatable tie-break |
| The same event delivered again a day later | Insert-only `MERGE` on `event_id` |
| Events that arrive one to three days late | Lands in its own event date; only those days of gold are recomputed |
| Malformed or invalid records | Quarantined with the list of rules they broke |
| A batch that is bad as a whole | Gate fails on quarantine, duplicate or volume limits (`conf/rules.yaml`) |
| A job that is retried | Each step replaces its own output, so a re-run changes nothing |
| Commission rates that change over time | Joined on the rate valid on the event's date (SCD type 2) |

## Run it

Needs Python 3.10+ and Java 17 or 21. The first run downloads the Delta jars from Maven.

```bash
pip install -e ".[dev]"
python -m orderflow.cli --batches 3 --break-batch 2   # the last batch is blocked by the gate
pytest -q
```

## Measured results

15 million events, 4 cores, Spark 4.3.0 in local mode with an 8 GB driver, Delta 4.5.0. Median
of 3 runs after a warm-up round, with the variants interleaved. Raw numbers are in
`bench/results/`; reproduce them with `python bench/run.py prepare`, then `quality`, `join`,
`merge` or `gold`.

**Skewed join.** One seller has half of all events. 15M events join 800k commission rates.

| Strategy | Time | Shuffle written |
|---|---|---|
| Sort-merge, AQE off | 7.03 s | 244 MB |
| Sort-merge, AQE defaults | 5.65 s | 244 MB |
| Sort-merge, AQE with 16 MB skew threshold and partition size | 4.93 s | 244 MB |
| Sort-merge, salted 16 ways, AQE off | 7.44 s | 445 MB |
| Broadcast (used by the pipeline) | 3.69 s | 0 MB |

With AQE off, the longest task took 3.60 s against a median of 0.46 s. The default AQE settings
left the longest task unchanged at 3.62 s, which fits the hot partition being smaller than the
256 MB skew threshold. Lowering the threshold brought the longest task to 1.97 s. Salting also
removed the straggler, but copying the rates 16 times nearly doubled the shuffle and made it
slower than doing nothing.

**Incremental work.**

| Step | Everything | Only what the batch touches | Ratio |
|---|---|---|---|
| Merge 500k events into 15M | 6.29 s | 4.19 s (partition-pruned) | 1.5x |
| Rebuild gold | 8.16 s (33 days) | 2.13 s (3 days) | 3.8x |

**Evaluating eight quality rules.** This one did not go as expected.

| Strategy | Time |
|---|---|
| One Spark job per rule | 2.99 s |
| One pass over the `_failed` array (used by the pipeline) | 2.86 s |
| One pass, counting each rule directly | 2.28 s |

One pass was expected to win easily. It barely does, because the table is columnar and each
single-rule job reads only the column it needs. The pipeline keeps the array version: it is
0.6 s slower at this size, but the audit counts and the quarantine table come from the same
column and so cannot disagree.

## Limits

* Merge pruning assumes a redelivered event keeps its timestamp. If the timestamp moves to
  another date, the event is stored twice. `test_known_limit_...` shows it.
* A batch is not one transaction across tables. If the job dies between silver and gold, gold is
  stale until the batch is re-run.
* Silver is insert-only. A corrected version of an event that is already published is ignored.
* Batches must run one at a time and in order.
* Local mode has no network shuffle and no executor loss, so the ratios will differ on a cluster.
* There is no streaming path.

## Tests

The generator is deterministic, so the correct answer is known. The tests compare silver with it
row by row, recompute gold in plain Python, re-run a batch and check nothing changes, and check
that a blocked batch leaves the published tables alone.
