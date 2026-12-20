# Post-mortem: the streaming job died in the middle of writing a batch

* Incident: Drill 1, **rehearsal run** on 2026-12-20, 10:51–10:57 UTC (an 8-minute
  feed, database `kloudkart_drill1`). To be re-issued with the instructor's drill
  timestamps on the day; the procedure and the evidence format will not change.
* Written: 2026-12-20, same day
* Blameless: this describes what the system allowed to happen, not who did what.
* Status: final for the rehearsal
* Evidence: `results/drill1_rehearsal/timeline.txt`, `job.log`, `batches.txt`,
  `freshness_alert.log`, `alert_log.txt`, `mailpit_inbox.txt`,
  `latency_windows.txt`, `files.csv`, `reconcile_after_drill1.txt`

## Summary

The streaming job was killed (`kill -9`) at 10:51:21 while batch 33 was inside
its database transaction. Nothing of batch 33 became visible. The freshness
alert mailed on-call 28 seconds later. The job was restarted from the runbook
at 10:52:14, redid batch 33 at 10:52:28, then caught up on a 27-file backlog
two seconds later. For about 1.5 minutes Nana's live scoreboard stopped moving;
no event was lost or counted twice, proven by a row-by-row reconciliation.

## Impact on Nana's numbers

| | |
|---|---|
| Live scoreboard | frozen at its 10:51:05 state until the backlog batch committed at 10:52:30: **about 1 minute 25 seconds stale** |
| Files late | 25 files landed between 10:51:05 and 10:52:20; 18 waited more than 30 s; worst 81.9 s (`latency_windows.txt`) |
| Raw events and daily totals | **No effect.** Reconciliation after the feed: 12,607 rows = 12,340 stored + 89 duplicates + 44 conflicts + 134 rejected; 0 lost, 0 extra, scoreboard equal to the events in every minute and category (`reconcile_after_drill1.txt`, `RESULT: PASS`) |
| Wrong numbers visible at any time | None. The batch in flight was never partly visible |

## What was in flight, and what happened to it

Batch 33 (1 file, 98 data rows). Spark had recorded its plan (`offsets/33`)
but not its completion (`commits/33` missing); the last completed batch was 32.
In PostgreSQL its transaction had been open for 10.9 s and was waiting for a
lock on the scoreboard (`pg_stat_activity` at 10:51:20, in the timeline; the
lock was held by the rehearsal on purpose so the batch would be caught
mid-transaction). When the process died the connection dropped, PostgreSQL
rolled the transaction back, and `live.batches` showed batch 32 as the last
committed batch. On restart Spark re-ran batch 33 with the same file; this
time it committed (96 inserted, 2 rejected).

The other crash window (database committed, Spark not yet recorded) was **not
rehearsed in this run**. By design the ledger recognises the batch on replay and
skips it (`"skipped": true`, ADR-001); this is an open follow-up below.

## Timeline (UTC)

| Time | Event | Source |
|---|---|---|
| 10:48:03 | Rehearsal begins; job and freshness alert started 10:48:19, feed started | timeline |
| 10:51:05.24 | Batch 32 committed (last good commit) | `live.batches` |
| 10:51:09.5 | Rehearsal harness holds a lock on the scoreboard so the next batch blocks mid-transaction | timeline |
| 10:51:20.8 | Batch 33's transaction is 10.9 s old, waiting on the lock | `pg_stat_activity` |
| **10:51:21.40** | **Job killed** (`.\kk.ps1 kill`) | timeline |
| **10:51:49.70** | **FIRING mail**: "43 s behind, 15 files waiting" | `live.alert_log`, Mailpit |
| 10:52:14.46 | On-call runs runbook section 6: `.\kk.ps1 start` | timeline |
| 10:52:24.14 | Job up, same query id (checkpoint kept) | job log |
| 10:52:28.93 | Batch 33 redone and committed | job log |
| 10:52:30.80 | Batch 34: 27-file backlog committed; scoreboard current | job log |
| **10:53:49.79** | **RESOLVED mail** ("after 2.0 min") | `live.alert_log`, Mailpit |
| 10:56:25 | Feed finished | timeline |
| 10:57:11 | Reconciliation after the feed ended: PASS (9 of 9) | `reconcile_after_drill1.txt` |

## Detection

By the freshness alert, **28.3 s after the kill** (44.5 s after the last commit,
when the scoreboard stopped moving): two checks 10 s apart had to see a file
waiting more than 30 s. Nobody had to notice the scoreboard had stopped. It
could be about 10 s faster with a single confirming check, at the cost of paging
on every slow first batch (ADR-005).

## Recovery: what the runbook got right

| Step | Worked as written? | Change |
|---|---|---|
| 6.2 do not touch checkpoints | Yes: the checkpoint was kept and the restart reused the same query id | none |
| 6.3 `.\kk.ps1 start` | Yes; the first batch committed 14.5 s after the start command (up to 90 s is still the written expectation for a cold start with a larger backlog) | none |
| 6.4 read the log | Yes: the first batch after `started` was batch 33, `"skipped": false`, the interrupted batch redone | none |
| 6.6 reconcile | Yes, PASS, 9 of 9 | none |

Not exercised here: 6.1 and 6.5 as typed commands (the rehearsal script checked the
same facts with SQL), and the second crash window (see above).

## Contributing factors

* **Nothing restarts the job by itself.** It is a single process started by
  hand; when it dies it stays dead until a person acts. The rehearsal waited
  20 s after the alert before restarting, so 25 s passed between the alert and the
  restart command; with nobody at the keyboard it would be much longer.
* **A cold start is not instant.** 10 s from the command to the query starting,
  then 4.8 s to the first committed batch. Files wait meanwhile.
* **The alert checker runs in the same container as the job.** It survived
  this kill (a process kill), but a container crash would take both down and
  nobody would be told.

## What went well

* The batch in flight was all-or-nothing, as designed; no number was ever wrong.
* One FIRING mail and one RESOLVED mail for the whole incident, both with the
  figure Nana's team needs ("43 s behind").
* The reconciliation tool answered "nothing lost, nothing doubled" in one
  command, from the files, without trusting the pipeline's own counts.

## Follow-up actions

| Action | Type | Owner | Status |
|---|---|---|---|
| Run the job under a supervisor that restarts it on exit (a restart loop or a dedicated container with `restart: unless-stopped`) | prevent / mitigate | Data engineer (pipeline owner) | open |
| Move the freshness checker into its own container so it outlives the job's container | detect | Data engineer | open |
| Rehearse the second crash window (kill after the database commit, before Spark records it) and keep the `"skipped": true` log line as evidence | verify | Data engineer | open |
| Tell Nana's operations lead how a stale-scoreboard mail will read and what it means for decisions during a sale | detect | Data engineer with Nana's operations lead | open |
| Decide table retention for `live.events` and the quarantine (the primary-key index grows about 2.2 million ids a day at the measured feed rate) | prevent | Data engineer with Nana | open |
