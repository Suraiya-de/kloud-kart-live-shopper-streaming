# Drill 2 rehearsal: a scoreboard change the checkpoint cannot absorb

Status 2026-12-20, 10:57-11:06 UTC: **run and proven** on database `kloudkart_drill2`
(folder and checkpoint `drill2`), following runbook.md section 7. The example change:
the scoreboard by 5 minutes and device instead of by minute and category.

What happened (timeline.txt):

* 10:58:04 job and a 7-minute feed started; the old by-minute scoreboard is live.
* 11:00:34 prepare, job still running: new table (`04_scoreboard_5min_device.sql`) created,
  `jobs/kk_sink.py` patched with `bump_5min_device.sql.txt` (takes effect only on restart).
* 11:00:36 `.\kk.ps1 stop` (stopped within about 2 s); last batch 29 at 11:00:35.
  Old scoreboard totals at the switch: views 3,304, cart-adds 484, purchases 110, revenue 250,823.88.
* 11:00:40 back-fill from `live.events` (`11_backfill_scoreboard_5min_device.sql`): the new table
  holds exactly the same totals (3,304 / 484 / 110 / 250,823.88).
* Checkpoint **kept**: only the SQL changed, Spark's query is unchanged. Same query id after the restart.
* 11:00:40 `.\kk.ps1 start`; first batch on the new code committed 11:01:06, 30 s after the stop.
* 11:05:07 feed finished; 11:06:07 proof.

Proof (prove_switch_output.txt, `prove_switch.sql`):

* new table totals = events counted live: 9,121 views, 1,393 cart-adds, 322 purchases, GHS 749,578.64.
* new table against a fresh aggregation of `live.events` at the new grain, both directions: **0 rows each way**.
* one query id for the whole run, batches 0 to 79 with no gap; **0 files inserted on two reads**.
* the old table stopped at the switch (110 purchases) while the new one kept counting (322), as intended.

After the rehearsal `jobs/kk_sink.py` was restored and the temporary `sql/04_scoreboard_5min_device.sql`
removed; the files here are the staged change, kept as the record.
Note: `.\kk.ps1 reconcile` compares the old by-minute table with the files, so it is not meaningful
after this switch; `prove_switch.sql` is the check for the new table.
