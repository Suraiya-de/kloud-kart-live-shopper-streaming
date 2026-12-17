# Post-mortem: the streaming job died in the middle of writing a batch

* Incident: Drill 1, **rehearsal run** on 2026-12-17, 10:12–10:17 UTC. To be
  re-issued with the instructor's drill timestamps on the day; the procedure
  and the evidence format will not change.
* Written: 2026-12-17, same day
* Blameless: this describes what the system allowed to happen, not who did what.
* Status: final for the rehearsal
* Evidence: `results/drill1_rehearsal/timeline.txt`, `timeline_case_b.txt`,
  `results/proof/logs/live_events.log`, `results/proof/logs/freshness_alert.log`,
  `results/alert/drill1_rehearsal_mails.txt`, `results/proof/reconcile_after_feed.txt`

## Summary

The streaming job was killed (`kill -9`) at 10:12:42 while batch 55 was
inside its database transaction. Nothing of batch 55 became visible. The
freshness alert mailed on-call 31.5 seconds later. The job was restarted from
the runbook at 10:13:51, redid batch 55, then caught up on a 50-file backlog
by 10:15:25. For about 3 minutes Nana's live scoreboard stopped moving; no
event was lost or counted twice, proven by a row-by-row reconciliation.

## Impact on Nana's numbers

| | |
|---|---|
| Live scoreboard | frozen at its 10:12:27 state until 10:15:02, fully caught up at 10:15:25: **about 3 minutes stale** |
| Files late | 65 files landed while it was down; 49 waited more than 30 s; worst 172.3 s (`results/latency/proof_run_summary.txt`, outage window) |
| Raw events and daily totals | **No effect.** Reconciliation after the run: 31,485 rows = 30,817 stored + 227 duplicates + 100 conflicts + 341 rejected; 0 lost, 0 extra, scoreboard equal to the events in every minute and category (`results/proof/reconcile_after_feed.txt`, `RESULT: PASS`) |
| Wrong numbers visible at any time | None. The batch in flight was never partly visible |

## What was in flight, and what happened to it

Batch 55 (2 files, 179 data rows). Spark had recorded its plan
(`offsets/55`) but not its completion (`commits/55` missing). In PostgreSQL its
transaction had been open for 9.5 s and had already written its ledger row and
its new events, uncommitted, and was waiting to update the scoreboard
(`pg_stat_activity` at 10:12:40, in the timeline). When the process died the
connection dropped, PostgreSQL rolled the transaction back, and the ledger
showed batch 54 as the last committed batch. On restart Spark re-ran batch 55
with exactly the same two files; this time it committed (171 inserted,
4 duplicates, 4 rejected).

The other crash window (database committed, Spark not yet recorded) was
rehearsed separately (`timeline_case_b.txt`): Spark re-ran batch 171, the
ledger recognised it and skipped it (`"skipped": true`), and every count stayed
the same (30,817 events, 30,689 on the scoreboard).

## Timeline (UTC)

| Time | Event | Source |
|---|---|---|
| 10:07:03 | Job running (query `cfd482d6…`); feed started 10:07:38 | job log |
| 10:12:27.07 | Batch 54 committed (last good commit) | `live.batches` |
| 10:12:27.59 | Rehearsal harness holds a lock on the scoreboard so the next batch blocks mid-transaction | timeline |
| ~10:12:30.6 | Batch 55 opens its transaction (9.5 s old at 10:12:40) | `pg_stat_activity` |
| **10:12:42.49** | **Job killed** (`.\kk.ps1 kill`) | timeline |
| 10:12:54.42 | Lock released; the dead job's transaction is rolled back; batch 55 absent from `live.batches` | timeline |
| **10:13:13.98** | **FIRING mail**: "47 s behind, 16 files waiting" | `live.alert_log`, Mailpit |
| 10:13:51.38 | On-call runs runbook section 6: `.\kk.ps1 start` | timeline |
| 10:14:17.95 | Job up, same query id (checkpoint kept) | job log |
| 10:15:02.84 | Batch 55 redone and committed | job log |
| 10:15:25.12 | Batch 56: 50-file backlog committed; scoreboard current | job log |
| **10:16:44.06** | **RESOLVED mail** ("after 3.5 min") | `live.alert_log`, Mailpit |
| 10:28:10 | Reconciliation after the feed ended: PASS | `results/proof/reconcile_after_feed.txt` |

## Detection

By the freshness alert, **31.5 s after the kill**: two checks 10 s apart
had to see a file waiting more than 30 s. Nobody had to notice the
scoreboard had stopped. It could be ~10 s faster with a single confirming
check, at the cost of paging on every slow first batch (ADR-005).

## Recovery: what the runbook got right and wrong

| Step | Worked as written? | Change |
|---|---|---|
| 6.1 confirm dead (`.\kk.ps1 status`) | Yes | none |
| 6.2 do not touch checkpoints | Yes, and the rehearsal of case B showed why: moving one checkpoint file by hand, without its hidden `.crc` partner, made Spark stop with `SparkConcurrentModificationException` | Section 8 now says never edit files inside a checkpoint; move the whole folder or nothing |
| 6.3 `.\kk.ps1 start` | Yes; but the first batch took 45 s after the process started (cold JVM, first collect 11.5 s) | Runbook says wait 30 s; changed expectation to "up to 90 s for the first batch" |
| 6.4–6.5 read the log and status | Yes | none |
| 6.6 reconcile | Yes, PASS | none |
| `.\kk.ps1 stop` (used after the run) | **No**: timed out and killed the job, because it waited for Spark to be idle and Spark was busy listing a slow folder | Fixed in `jobs/stream_events.py`: stop whenever no database write is in progress |

## Contributing factors

* **Nothing restarts the job by itself.** It is a single process started by
  hand; when it dies it stays dead until a person acts. Here that cost 69 s
  between the alert and the restart.
* **A cold start is slow.** 26 s to start the JVM and the query, then 45 s to
  the first committed batch. The backlog grows meanwhile.
* **The alert checker runs in the same container as the job.** It survived
  this kill (a process kill), but a container crash would take both down and
  nobody would be told.
* **The folder listing was on a Windows shared folder** during this run,
  slowing every batch by 2.5–3 s (since moved to a Docker volume, latency_report.md).

## What went well

* The batch in flight was all-or-nothing, as designed; no number was ever wrong.
* One FIRING mail and one RESOLVED mail for the whole incident, both with
  the figure Nana's team needs ("47 s behind").
* The reconciliation tool answered "nothing lost, nothing doubled" in one
  command, from the files, without trusting the pipeline's own counts.

## Follow-up actions

| Action | Type | Owner | Status |
|---|---|---|---|
| Run the job under a supervisor that restarts it on exit (a restart loop or a dedicated container with `restart: unless-stopped`) | prevent / mitigate | Data engineer (pipeline owner) | open |
| Move the freshness checker into its own container so it outlives the job's container | detect | Data engineer | open |
| Fix `.\kk.ps1 stop` so it stops outside a write instead of waiting for an idle trigger | mitigate | Data engineer | **done** (`jobs/stream_events.py`) |
| Runbook: "never edit files inside a checkpoint", first-batch wait up to 90 s | mitigate | Data engineer | **done** (runbook sections 6, 8) |
| Tell Nana's operations lead how a stale-scoreboard mail will read and what it means for decisions during a sale | detect | Data engineer with Nana's operations lead | open |
| Decide table retention for `live.events` and the quarantine (the primary-key index grows ~2.2 million ids a day at the measured feed rate) | prevent | Data engineer with Nana | open |
