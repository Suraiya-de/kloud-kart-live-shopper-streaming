# ADR-002: How raw events and scoreboard counts stay duplicate-safe

* Status: accepted
* Date: 2026-12-20
* Related: ADR-001 (one transaction per batch), ADR-003 (late data), data_findings.md F-01, F-02, `results/run_all/e2e/`

## Context

Copies of the same event reach us four ways, all measured:

| How | Measured | Where |
|---|---|---|
| Whole files re-sent under new names (last month's outage, `--replay`) | baseline: one re-upload of 30 files added 2,260 repeat rows | `results/baseline/naive_counts.txt`, `results/diagnosis/profile_baseline_folder.json` |
| The same row twice inside one file | 227 rows in a 20-minute feed | `results/diagnosis/profile_e2e_run.json` (`repeat_rows`) |
| An old event id re-sent with *different* content | 100 rows in the same 20 minutes | same file |
| Spark re-running a batch after a crash (at-least-once `foreachBatch`) | rehearsed: batch 33 redone after a kill | `results/drill1_rehearsal/timeline.txt` |

Nana wants a plain yes or no, with a reason, for raw events **and** for the
scoreboard's counts.

## Decision

1. **Raw events: `event_id` is the primary key of `live.events`, and the first
   copy received wins.** A later line with a stored id is never inserted. If
   its content is identical it is counted as a duplicate; if it differs it is
   a conflict, kept in `live.event_conflicts` for the record and never
   counted. "First" is arrival order: earlier batch, then earlier file
   landing time, then file name, then line, so replays and rebuilds choose the
   same row every time.
2. **Scoreboard: incremented only from the rows that the same transaction
   just inserted into `live.events`.** A line the events table rejects, for
   any reason, cannot reach the scoreboard. The scoreboard is therefore a pure
   function of the stored events, which `jobs/reconcile.py` checks cell by
   cell and `sql/10_rebuild_scoreboard.sql` can recompute at any time.
3. Both happen in one transaction with the batch ledger (ADR-001), so a
   re-run batch is either fully skipped or fully applied once.

The duplicate check therefore has no time limit: an event re-sent a day, a
week or a month later is still recognised, because the check is against the
table, not against a memory that expires.

## Alternatives considered

| Alternative | Why it lost | Cost if we had chosen it |
|---|---|---|
| Spark `dropDuplicatesWithinWatermark` + windowed aggregation in Spark | Spark only remembers ids for the watermark period. The re-sent-id rows reuse ids from much earlier batches; once Spark has forgotten an id, its copy reaches the scoreboard while `live.events` (primary key) rejects it, and the two disagree. Spark state also has to be preserved across restarts and code changes (Drill 2) | Scoreboard higher than the raw table; no provable yes for Nana |
| `dropDuplicates` without a watermark | Remembers every id forever in Spark's state store: grows without limit on a job meant to run unattended | Memory exhaustion weeks into production |
| Last copy wins (upsert content) | The re-sent-id rows are not corrections: they copy another row's content under an old id. Overwriting would replace a real event with a copy of a different one | Silent corruption of genuine events |
| Count from the raw table with a view (no scoreboard table) | Correct, but every refresh re-aggregates the whole day; the brief asks for a scoreboard table built in from the start, and a view cannot record when a minute last changed | Slower reads as the table grows; no "last updated" per cell |

## The answer for Nana

**Raw events: yes, duplicate-safe.** An event is stored at most once, keyed
on its id, whenever and however often it is re-sent.

**Scoreboard: yes, duplicate-safe.** It only ever counts events that were
stored for the first time in the same step, so it cannot count anything the
raw table did not accept, and the two are checked against each other.

## Consequences

* Good: provable. `jobs/reconcile.py` re-derives every event and every
  scoreboard cell from the files and fails on any difference.
* Good: no memory to lose. Checkpoint loss, restarts and code changes cannot
  weaken the guarantee.
* Bad: the primary key index grows with the table. At today's measured feed
  (30,869 distinct events in 20 minutes) that is about 2.2 million ids a day; PostgreSQL handles a
  primary-key lookup per row at this size without difficulty, but the table
  will need a retention or partitioning decision after some months
  (postmortem.md follow-ups).
* Bad: a re-sent id whose **original was rejected** (bad timestamp, bad
  quantity) is accepted as new, because nothing was stored under that id.
  Measured: 1 such row in a 20-minute feed (data_findings.md F-02).

## Cost if we're wrong

If event ids were not unique for genuinely different events (two real events
sharing an id), the second would be counted as a conflict and lost from the
numbers. Measured: every conflict examined copies another row's content
(data_findings.md F-02), so today they are re-sends, not collisions. The
conflict table keeps every one, so they can be re-admitted if that changes.

## What would make us revisit it

The storefront team changing how ids are generated, or conflicts appearing
whose content matches no other row.
