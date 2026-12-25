# Faultline

**The job says success. The data is wrong.**

Streaming pipelines can lose or double-count data without raising an error. The cause is usually a crash or a lost reply at exactly the wrong moment, so normal tests rarely catch it.

Faultline runs a small streaming job thousands of times with random timing and faults. When the output is wrong, it shrinks that run to a short example you can replay step by step.

**[Watch the failures](https://prashanthkunduru5.github.io/faultline/)**

## What it models

```
partitioned log -> sources -> keyed shuffle -> windowed sums -> table
```

- Checkpoint barriers that line up across partitions, as in Flink
- Event-time watermarks with out-of-order data
- Files that are staged first and committed later, as in Iceberg
- Producer retries, crashes, lost commit replies and orphan file cleanup

Every scheduling decision comes from a list of numbers. The same list always gives the same run, so any failure can be replayed exactly.

## The seven bugs

The correct pipeline should pass every run. Each version below has one deliberate mistake, and Faultline has to find it.

| Bug | Mistake | Result |
|---|---|---|
| `blind_retry` | Retries a commit without checking if it already worked | Counted twice |
| `no_dedupe` | Trusts the producer never to send a payment twice | Counted twice |
| `max_watermark` | Uses the fastest partition's watermark, not the slowest | Lost |
| `first_barrier` | Snapshots state at the first barrier | Lost |
| `early_commit` | Commits files before the checkpoint is complete | Counted twice |
| `forgotten_commit` | Forgets staged files after a crash | Lost |
| `eager_cleanup` | Cleanup deletes files still waiting to be committed | Lost |

Similar problems have been reported in real systems:

- [FLINK-23896](https://issues.apache.org/jira/browse/FLINK-23896): a Kafka sink dropped data if the job failed between the checkpoint and the commit
- [FLINK-29367](https://issues.apache.org/jira/browse/FLINK-29367): recovering from an old checkpoint could commit the same files twice
- [Iceberg PR 15913](https://github.com/apache/iceberg/pull/15913): data files that arrived after a checkpoint's first barrier could be lost
- [Iceberg maintenance docs](https://iceberg.apache.org/docs/1.4.0/maintenance): a short orphan-file retention can delete files that are still being written

## Run it

Python 3.10 or later. No other packages are needed, except pytest for the tests.

```bash
python -m faultline                      # search for all seven bugs
python -m faultline --bug blind_retry    # look at one
python -m faultline --html report.html   # write the visual replay
python -m pytest
```

## How it works

1. **Simulate.** `model.py` is the whole job as a single-threaded state machine. At each step it lists what could happen next, and a number picks one.
2. **Check.** After the run, every row in the table is compared with the right answer, worked out from the unique payments in the log.
3. **Search.** `search.py` tries random runs until one is wrong.
4. **Shrink.** It removes payments and decisions while the run still fails. A failure of 114 steps can come down to 19.

## Limits

This is a model, not a test of Flink or Iceberg themselves. Passing thousands of random runs is strong evidence, not proof. The set of seen payment IDs also grows forever here, while a real job would expire it.
