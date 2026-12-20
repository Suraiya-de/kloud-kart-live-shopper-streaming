# Runbook: Kloud Kart live shopper pipeline

For the teammate on call who has never seen this code. Every command runs
from the repository folder in **PowerShell**, with Docker Desktop running.
Commands are the `.\kk.ps1` launcher; `.\kk.ps1 help` lists them all.

**If PowerShell says "running scripts is disabled":** run
`Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass` once in that window,
then try again.

**Rehearsing or testing? Use a separate database first.** The launcher works on
whatever three environment variables say, and the defaults are the live ones
(`DB_NAME` from `.env`, `SOURCE_DIR=live`, `CHECKPOINT=live_events`). To practise
without touching live data, set all three in your window before any command:

```powershell
$env:DB_NAME = 'kloudkart_demo'; $env:SOURCE_DIR = 'demo'; $env:CHECKPOINT = 'demo'
.\kk.ps1 db-init        # creates the demo database; then continue with section 1
# when finished:  Remove-Item Env:DB_NAME, Env:SOURCE_DIR, Env:CHECKPOINT
```

`reset-data` and `retire-checkpoint` are for these test names only: never run
`reset-data` against the live settings. Every other command in this runbook reads
the same three variables, so the commands below work unchanged on a demo name.

What it is: shopper events land as CSV files in `landing/live/`. A Spark job
picks them up every 5 seconds and writes them to PostgreSQL (schema `live`).
Nana's scoreboard is `live.scoreboard_minute` (views `live.scoreboard_today`,
`live.scoreboard_last_hour`); daily figures for Finance are
`live.daily_category`. A separate checker mails on-call when the numbers are
more than 30 seconds behind the feed.

## 1. Start everything (cold start)

```powershell
Copy-Item .env.example .env      # first time only, then edit .env in Notepad:
                                 #   POSTGRES_PASSWORD= and PGPASSWORD= : the same long random password
                                 #   LANDING_DIR=spark_landing  CHECKPOINT_DIR=spark_checkpoints
                                 # Never commit .env.
.\kk.ps1 up                       # PostgreSQL, Spark container, Mailpit inbox
.\kk.ps1 db-init                  # creates or updates tables and views; safe to repeat
.\kk.ps1 start                    # the streaming job
.\kk.ps1 alert-start              # the freshness checker
.\kk.ps1 cart-alert-start         # the cart-stall alert (sales team)
.\kk.ps1 status                   # see section 3
.\kk.ps1 feed --minutes 3         # rehearsal only: a fake feed; run it in a second
                                 # window, it blocks until the 3 minutes are over
```

In production the storefront writes the files, so you do not run `feed`. The job
takes about 20 seconds to start and usually commits its first batch within 30
seconds (allow up to 90). The alert inbox is http://localhost:8025.

The landing folder and the checkpoint live in Docker volumes, not in folders
you can open on your machine (the `landing/` and `checkpoints/` folders inside the
repository are not used when `.env` names volumes; a Windows shared folder is too slow: listing a
day of files takes 22 s there). Look at them with `.\kk.ps1 ls` (newest feed
files) and `.\kk.ps1 cat-log <name>` (logs).

## 2. Stop and restart

| Want to | Command | Safe? |
|---|---|---|
| Stop between batches (planned work) | `.\kk.ps1 stop` | Yes. Waits up to 60 s for the current batch to finish. |
| Restart | `.\kk.ps1 start` | Yes. It resumes from the checkpoint: files already read are not read again; files that landed while it was down are read now. |
| Kill now | `.\kk.ps1 kill` | Yes, data-wise. A batch that had not committed is discarded and redone on restart (section 6). |
| Stop the checker | `.\kk.ps1 alert-stop` | Yes, but nobody is told if the numbers go stale. Restart it straight after. |

A Spark start takes 20-30 s before its first batch; with files waiting, the
freshness alert can fire once and clear after the backlog drains (in the
Drill 1 rehearsal on 2026-12-20 it fired 28 s after the kill and cleared 2.0
minutes after the restart). Say so in the channel before a planned restart.

## 3. Healthy or stuck?

Run `.\kk.ps1 status`. It prints whether the job process is running, then
`live.pipeline_health`, then the last five batches.

| Signal | Healthy | Stuck or dead |
|---|---|---|
| `job:` line | `RUNNING` | `NOT RUNNING`: go to section 6 |
| `seconds_since_last_commit` while the feed is running | under 15 | over 30 and rising |
| `p95_s` (landed-to-queryable, last 15 min) | under 30 (normally 3 to 10; see the note below) | over 30 for several minutes |
| last batches | `committed_at` every ~5 s, `inserted` > 0 most batches | no new rows, or `committed_at` empty |
| `.\kk.ps1 log` | a `batch {...}` line every ~5 s | a Python traceback, `query failed`, or nothing new |

Note: for a few minutes after a restart, `p95_s` and the worst file can briefly
read over 30 while the backlog drains, even though nothing is wrong. Judge by
`seconds_since_last_commit` (is it coming back down?) and by new `batch` lines.

`.\kk.ps1 log` follows the job log live and never returns: press Ctrl+C to leave
it (the job keeps running). For a one-off read use `.\kk.ps1 cat-log`, which
prints the whole job log (named after the checkpoint, for example
`live_events.log`); other logs are named, e.g. `.\kk.ps1 cat-log freshness_alert.log`.

Note: with no feed running (no new files), no batches run. That is normal;
the `feed_silent` alert covers it (section 5).

## 4. The freshness alert fired

The mail says **FIRING freshness: Live shopper numbers are N s behind the
feed (limit 30 s)**. It fires when, on two checks 10 s apart, some file has
been waiting more than 30 s to become queryable. It repeats every 15 minutes
while still true and sends one **RESOLVED** mail after 60 s back under the
limit. Who acts: the data engineer on call.

First five minutes:

1. `.\kk.ps1 status`.
2. **Job not running** → `.\kk.ps1 start`, then follow section 6 from step 3.
3. **Job running, `seconds_since_last_commit` climbing** → `.\kk.ps1 log`.
   * Traceback mentioning PostgreSQL / connection: check `docker compose ps`;
     if `kloudkart_analytics` is not healthy, `docker compose up -d db`, then
     `.\kk.ps1 kill` and `.\kk.ps1 start`.
   * No traceback, batches just slow (`total_s` in the log lines large, or
     many `files` per batch): a backlog after an outage or a feed burst. It
     drains on its own in batches of up to 500 files; watch `p95_s` fall.
     If it does not fall within 10 minutes, the feed is faster than this
     machine can keep up with: see latency_report.md for the measured limit
     and tell Nana's team the scoreboard is behind.
4. Tell Nana's team (operations channel) the live scoreboard is behind by the
   figure in the mail, and again when the RESOLVED mail arrives. Daily
   figures are not affected: nothing is lost while the job is behind.

## 4b. The cart-stall alert fired (sales team)

Mail to sales-ops: "CART STALL <category>: N purchases per 100 cart-adds (normal M)".
Who acts: the sales lead for that category, not the engineer. First checks are in the
mail (promotion live and priced right; a test checkout; prices and delivery fees).
The engineer's only check: `.\kk.ps1 status`. If the freshness alert is also firing,
the numbers are behind, but the cart-stall check pauses itself while that is true.
Start or stop it: `.\kk.ps1 cart-alert-start` / `cart-alert-stop`. Design: docs/improvement-cart-stall-alert.md.

## 5. The feed_silent alert fired

No feed file has landed for 2 minutes. The pipeline may be fine; the
storefront has stopped sending. Check `.\kk.ps1 ls` to confirm,
then contact the web team. Nothing to do in this pipeline. (Expected after a
planned feed stop, e.g. the end of a test run.)

## 6. Drill 1: the job died mid-batch

What happened to the batch in flight: each batch is written to PostgreSQL in
one transaction. If the job died before that transaction committed, none of
the batch is visible and Spark runs the same batch again on restart. If it
died after the commit but before Spark recorded the batch, Spark runs it
again and the ledger (`live.batches`) recognises it and skips it (`"skipped":
true` in the log). Either way: nothing lost, nothing counted twice.

1. Confirm it is dead: `.\kk.ps1 status` shows `NOT RUNNING`. Note the time.
2. Do **not** delete or edit anything under `checkpoints/`. Do not touch
   `landing/`.
3. `.\kk.ps1 start`. The first batch usually takes 15-30 s (allow up to 90).
4. `.\kk.ps1 cat-log` and look for the first `batch` line after the `started`
   line (press Ctrl+C if you use `log` instead). It is one of three things:
   the interrupted batch redone (`"skipped": false`, same batch id as the one
   that was in flight); the already-committed batch skipped (`"skipped": true`);
   or simply the next batch id with `"skipped": false`, which means the kill
   landed between batches and nothing was in flight. All three are correct.
5. `.\kk.ps1 status`: `seconds_since_last_commit` back under 15.
6. Prove it: `.\kk.ps1 reconcile --json /opt/kloudkart/checkpoints/_logs/reconcile_after_drill1.json`.
   Every line must say `PASS` and the last line `RESULT: PASS`. This
   re-derives every event and every scoreboard cell from the files on disk
   and compares them with the database; files still waiting are listed as
   in flight, not failures. If anything says FAIL, do not change data: keep
   the output and escalate.
7. Write down for the post-mortem: the kill time, the restart time, the
   batch id that was in flight (`SELECT query_id, batch_id, started_at,
   committed_at FROM live.batches ORDER BY started_at DESC LIMIT 5;` via
   `.\kk.ps1 sql`), and the reconcile result.

## 7. Drill 2: a scoreboard change the checkpoint cannot absorb

Rehearsed end to end on 2026-12-20 (scoreboard by 5 minutes and device, checkpoint
kept, 30 s from `stop` to the first batch on the new code); outputs in
`results/drill2_rehearsal/`.

Nana asks for a different scoreboard (for example by 5 minutes and device
instead of by minute). Principle: the scoreboard is always rebuildable from
`live.events`, so history never has to be replayed from files; the switch
happens at a batch boundary so every event is counted by exactly one of the
old and the new scoreboard path.

Prepare while the old version runs:

1. Add the new table in a new file `sql/04_<name>.sql` (`CREATE TABLE IF NOT
   EXISTS ...`, new name; never alter the old table in place). `.\kk.ps1 db-init`.
2. In `jobs/kk_sink.py`, change `_BUMP_SCOREBOARD` to increment the new
   table at the new grain, from `outcome WHERE outcome = 'inserted' AND
   arrival_lag_s <= %(lag_limit)s` exactly as now.
3. Write the back-fill: a copy of `sql/10_rebuild_scoreboard.sql` that fills
   the new table at the new grain from `live.events WHERE counted_live`.

Switch (about one minute; the freshness alert may fire, say so in the channel first):

4. `.\kk.ps1 stop`. Wait for "stopped cleanly". Record the last batch:
   `.\kk.ps1 sql -c "SELECT query_id, MAX(batch_id), MAX(committed_at) FROM live.batches GROUP BY 1"`.
5. Run the back-fill: `.\kk.ps1 sql-file sql\<your back-fill>.sql`. The job
   is stopped, so the new table now counts exactly the events stored so far.
6. Checkpoint decision:
   * If the change is only in the SQL (step 2), Spark's query is unchanged:
     **keep** the checkpoint.
   * If Spark itself refuses to start with the old checkpoint (an error about
     the checkpoint or incompatible state in `.\kk.ps1 log`), **retire** it,
     do not delete it: `.\kk.ps1 retire-checkpoint`.
     The new run re-reads every file in the landing folder (in batches of 500);
     every old line is classified as a duplicate, so nothing is counted again.
7. `.\kk.ps1 start`.

Prove the switch (keep the outputs for the post-mortem):

8. Totals at the switch: old table and new table hold the same counts in
   total (same events, different grain):
   `.\kk.ps1 sql -c "SELECT SUM(views), SUM(cart_adds), SUM(purchases) FROM live.scoreboard_minute"`
   and the same on the new table. Equal before restart.
9. After 5 minutes running: the new table equals a fresh aggregation of
   `live.events WHERE counted_live` at the new grain, in both directions
   (`EXCEPT` returns 0 rows each way). A worked example, with its output, is
   `results/drill2_rehearsal/prove_switch.sql` and `prove_switch_output.txt`.
10. The first batch after the restart in `live.batches` is the next number
    (same checkpoint) or batch 0 of a new `query_id` (new checkpoint); no file
    in `live.ingested_files` has `inserted > 0` on two reads.

## 8. Checkpoints: when it is safe to delete one

The checkpoint (`/opt/kloudkart/checkpoints/live_events` in the checkpoint
volume) only records which files Spark has already read and which batch it is
on. All counting is in PostgreSQL.

* **Never delete it while the job is running.**
* **Never edit, move or delete single files inside it.** Spark keeps a hidden
  checksum beside each file; moving one without the other can stop the job.
  Move the whole folder or nothing.
* Deleting it is **safe for the numbers** but costly: the next start re-reads
  every file in `landing/live/`, and each old line is checked and classified
  as a duplicate. Slow (proportional to the folder size), not wrong.
* Prefer **moving** it aside (`.\kk.ps1 retire-checkpoint`) to deleting it,
  and delete the retired copy only after `.\kk.ps1 reconcile` has passed on the
  new run.
* If the checkpoint is lost or corrupted: `.\kk.ps1 retire-checkpoint` (if
  anything is left), `.\kk.ps1 start`, then `.\kk.ps1 reconcile`.

## 9. Housekeeping: keep the landing folder small

Spark lists the whole landing folder every 5 seconds, and that gets slower as
it grows. Once a day: `.\kk.ps1 archive` moves files that are loaded and more
than 26 hours old into `_archive/` in the same volume. It never moves a file
that has not been loaded, and moving a loaded file cannot change any number.
`.\kk.ps1 reconcile` reads the archive too.

## 10. Last month's re-upload happened again

Nothing to do. Re-sent files have new names, so Spark reads them, and every
line is classified as a duplicate in `live.ingested_files.duplicates`. To
confirm: `.\kk.ps1 reconcile` passes, and
`.\kk.ps1 sql -c "SELECT file_name, data_rows, inserted, duplicates FROM live.ingested_files ORDER BY committed_at DESC LIMIT 20"`
shows `inserted = 0` for the re-sent files.

## 11. The scoreboard looks wrong

`.\kk.ps1 reconcile` first. If its scoreboard check fails but the events
checks pass, rebuild the scoreboard from the events (safe while running):
`.\kk.ps1 rebuild-scoreboard`, then reconcile again.

## 12. Escalation

Data engineer on call first. If PostgreSQL itself is down or the disk is
full, the infrastructure owner. Nana's operations team is told whenever the
scoreboard is behind (section 4).

## 10. Test record

On 2026-12-20 an independent reader (an AI assistant that had seen only this
file and `.\kk.ps1 help`, not the code) followed it cold on a separate demo
database: start, healthy-or-stuck check, kill and recovery (Drill 1), then stop.
Recovery worked as written and `reconcile` ended `RESULT: PASS` (9 of 9). The run
found gaps that are now fixed above: how to start a feed, how to rehearse on a
separate database, the execution-policy message, how to leave `.\kk.ps1 log`, the
default log name, a first-batch time that was too pessimistic, the case where the
kill landed between batches, and a pointer to a worked Drill 2 proof. It was not
tested by a person unfamiliar with the project.
