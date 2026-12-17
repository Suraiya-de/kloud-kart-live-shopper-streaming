# Drill 2 rehearsal: prepared, NOT run

Status 2026-12-17 14:05 UTC: the files here are ready for the procedure in
runbook.md section 7 (example change: scoreboard by 5 minutes and device).
The rehearsal itself was not run for lack of time, so the switch-over is
not yet demonstrated.

* `04_scoreboard_5min_device.sql`: new table beside the old one.
* `bump_5min_device.sql.txt`: replacement text for `_BUMP_SCOREBOARD` in jobs/kk_sink.py.
* `11_backfill_scoreboard_5min_device.sql`: back-fill from live.events while the job is stopped.
* `prove_switch.sql`: totals, EXCEPT both ways, batch continuity, no file inserted twice.

To run: separate database and folder (`DB_NAME=kloudkart_drill2 SOURCE_DIR=drill2
CHECKPOINT=drill2`), feed ~5 min, then follow runbook section 7 steps 1-10,
saving each output here. Revert kk_sink.py afterwards.
