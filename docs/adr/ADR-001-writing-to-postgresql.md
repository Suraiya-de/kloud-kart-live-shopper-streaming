# ADR-001: How the stream writes to PostgreSQL

* Status: accepted
* Date: 2026-12-20
* Related: ADR-002 (duplicate safety), ADR-003 (late data), docs/architecture.md, jobs/kk_sink.py

## Context

Spark's `foreachBatch` promises each micro-batch is delivered **at least**
once: if the job dies after writing to PostgreSQL but before recording the
batch in its checkpoint, it runs the same batch again on restart. Nana needs
the opposite guarantee in the database: every row exactly once, raw events and
scoreboard alike, after a crash in the middle of a write (Drill 1).

The naive design (Spark's JDBC writer appending each batch) was run as the
baseline (`loadtest\run_baseline.ps1`, 20 December 2026): with a re-upload of 30
files it stored 7,005 rows for 4,678 distinct events, 2,327 extra copies
(`results/baseline/naive_counts.txt`). A crash
between the write and the checkpoint would add another copy of the batch on
top.

## Decision

Each micro-batch is applied by `kk_sink.write_batch` in **one PostgreSQL
transaction**, from the Spark driver, using psycopg:

1. Claim the batch in the ledger: `INSERT INTO live.batches (query_id, batch_id) ... ON CONFLICT DO NOTHING`.
   If the row already exists the batch was committed before; skip it.
   `query_id` is read from the checkpoint's `metadata` file, so a new
   checkpoint starts a new key sequence and never collides with the old one.
2. `COPY` the batch's lines (collected to the driver) into a temporary table.
3. Classify every line (inserted, duplicate, conflict, quarantined, header, blank)
   and write events, scoreboard increments, quarantine, conflicts and per-file
   counts with set-based SQL.
4. Record the batch totals and the commit time, then `COMMIT`.

Either all of it is visible or none of it is. A crash anywhere before
`COMMIT` leaves no trace; a crash after it is caught by step 1 on the retry.

## Alternatives considered

| Alternative | Why it lost | Cost if we had chosen it |
|---|---|---|
| Spark JDBC writer, append (baseline) | Not idempotent: every re-run or re-upload adds rows. Measured: +2,327 copies from one re-upload | Purchases over-stated, the exact failure Nana fears |
| JDBC writer into a staging table, then a separate SQL merge | Two transactions; a crash between them leaves staged rows that the next batch must recognise. Needs its own clean-up and batch keys anyway | More moving parts for the same guarantee; parallel JDBC writes buy nothing at 26 rows/s |
| Same single transaction, but no ledger | Honestly, still correct today: a re-run batch inserts no new events, so it adds nothing to the scoreboard. The ledger is kept because it makes a retry visible (`"skipped": true` in the log, a row in `live.batches`), costs one insert per batch, and protects any future write that is not naturally idempotent (a per-batch counter, an audit row) | Low today; the first non-idempotent addition would silently double on a retry |
| Kafka-style exactly-once sink / Delta Lake | Not available: PostgreSQL is the analytics database and isn't changing | n/a |

## Consequences

* Good: exactly-once in effect, provable from `live.batches` and
  `jobs/reconcile.py`; the scoreboard can never disagree with the raw table
  (ADR-002); per-file landed-to-queryable time is recorded in the same
  transaction, so freshness is measured from data, not from logs.
* Good: Spark keeps no state of its own, so losing the checkpoint loses
  nothing but the list of files already read. Re-reading every file is safe
  (each line is classified as a duplicate), only slower.
* Bad: the batch is collected to the driver (2 GB). That bounds batch size;
  the job caps a batch at 500 files (about 40,000 rows at normal file sizes)
  so a backlog after an outage is drained in steps. The load test
  (latency_report.md, ADR-004) measures where this stops keeping up.
* Bad: one writer at a time. Two jobs on the same database would make the
  row-count check in `write_batch` fail and roll back, which is the safe
  failure, but they would not both make progress.

## Cost if we're wrong

If the driver became the bottleneck at Kloud Kart's real volume, the fix is
local to `kk_sink.py`: write from the executors into an unlogged staging
table keyed by `(query_id, batch_id)`, then run the same classification SQL
in one transaction. The tables and the guarantee do not change.

## What would make us revisit it

Batches regularly above about 100,000 lines, or the collect step becoming a
large share of batch time in `checkpoints/_logs/live_events.log`
(`collect_s` vs `total_s`).
