# Latency report: landed to queryable

**Question.** Once a feed file lands, how long until its rows can be queried in
PostgreSQL, and does that stay within 30 seconds?

**Short answer.** Yes, in normal running: on the full 20-minute rebuild every
file was queryable within 14.4 seconds (median 2.8 s; within 6.6 s once the
job had warmed up; 7.9 s at worst in a repeat run), and at every load step up
to 3,000 events per second for Spark (8,000 for the simpler loader), about 116 times
(309 times) today's feed of 25.9 events per second. It does not hold in three
situations, each covered below: while the job is down (by design, and the
freshness alert fires), in the first minute after a restart at high rates (close
to the limit at 3,000/s), and above about 3,000 events per second for Spark.

## Machine every number here was measured on

| | |
|---|---|
| Host | Intel Core i7-10510U, 4 cores / 8 threads, 31.8 GB RAM, Windows 11 |
| Docker | 29.9.2 for every section, WSL2 VM with 8 vCPU and 15.5 GiB |
| Spark container (job, poll loader, alert checkers) | **2 CPUs, 4 GiB** (`SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`, driver 2 GiB), Spark 4.1.3 `local[2]`, Python 3.10.12 |
| PostgreSQL container | PostgreSQL 16.15 for every section, no CPU or memory limit (shares the VM) |
| Generator | its own short-lived container (`.\kk.ps1 feed`), so it never takes CPU from the job |

Source: `results/env/hardware.txt`.

## How it is measured

* **Landed** is the file's modification time as the job sees it (`_metadata.file_modification_time`, millisecond precision). The generator writes a hidden file and renames it when complete, so this is the moment the whole file became visible.
* **Queryable** is the commit time of the PostgreSQL transaction that stored the file's rows (`live.ingested_files.committed_at`, `clock_timestamp()` just before commit). After that commit any query sees the rows.
* Per file: `live.file_freshness.landed_to_queryable_s`. Summaries: `sql/91_latency_summary.sql`.
* Clock check: the container clock was +0.22 to +0.35 s ahead of the host (each reading +/- 0.3 s; `results/latency/clock_skew.txt`). Files written inside a container have no skew. All latencies are therefore accurate to well under 1 second.
* Load steps start from an empty folder and database each time (`loadtest\run_step.ps1`); the first 60 seconds of each step are reported separately because they include JVM start-up.

## 1. A forced outage: the Drill 1 rehearsal

Normal feed, 160 files, 12,762 lines, 10:48:21-10:56:19 UTC on 20 December, on
Docker volumes. The job was killed on purpose at 10:51:21 and restarted at
10:52:14 (Drill 1 rehearsal, postmortem.md).

| Files | Count | p50 | p95 | max | over 30 s |
|---|---|---|---|---|---|
| Normal running (all files outside the outage window) | 135 | 2.68 s | 5.15 s | 9.75 s | **0** |
| of which after the first minute | 115 | 2.66 s | 5.03 s | 8.53 s | **0** |
| Landed while the job was dead or catching up (10:51:05-10:52:20) | 25 | 47.63 s | 80.12 s | 81.86 s | 18 |

Sources: `results/drill1_rehearsal/latency_windows.txt`, per-file
`results/drill1_rehearsal/files.csv`, whole-run summary `latency.txt`
(160 files, p50 3.31 s, max 81.86 s, 18 over 30 s: all 18 are the outage).

**30 seconds held for every file outside the forced outage.** During the
outage the freshness alert fired 28 s after the kill (43 s behind) and cleared
2.0 minutes later (ADR-005, postmortem.md).

### Why the folder is on a Docker volume: the folder listing

The job lists the whole landing folder every trigger. Listing a folder on a
Windows bind mount (a Windows folder shared into a container) through Docker is
slow, and it grows with the number of files:

| Files in folder | Windows bind mount | Docker volume (container file system) |
|---|---|---|
| 500 | 317 ms | 1.4 ms |
| 2,000 | 1,239 ms | 6.7 ms |
| 8,000 | 4,947 ms | 22.9 ms |
| 28,800 (one day) | 21,964 ms | 75.0 ms |

Source: `results/latency/listing_bench.txt` (`loadtest/listing_bench.py`, median of three list + stat passes; the bind mount was measured through a throwaway container)

One day of files on the bind mount takes 22 seconds just to list, about
three quarters of the 30-second budget before any parsing or writing. **Change made:** landing and checkpoints live in Docker volumes (two
lines in `.env`, runbook section 1), and files older than 26 hours are archived
out of the folder (`.\kk.ps1 archive`, runbook section 9). Everything below ran
on volumes.

## 1b. A real run on Docker volumes: the full 20-minute rebuild

`run_all` on a fresh database (folder and checkpoint `e2e`), 21:56-22:18 UTC
on 19 December: normal feed of 399 files and 31,538 rows, then half of it
re-uploaded at once (199 files, 15,899 rows, in about 80 seconds). It ran
start to finish in one go: 22 minutes 29 seconds from "containers up" to
"done" (feed 20 min 9 s, re-upload and checks 1 min 31 s). The first build of
the Spark image took 6 min 52 s, almost all of it downloading the PostgreSQL
driver package over a slow connection; it is cached afterwards.

| Files | Count | p50 | p95 | p99 | max | over 30 s |
|---|---|---|---|---|---|---|
| Feed, all files | 399 | 2.79 s | 5.05 s | 6.65 s | 14.36 s | **0** |
| Feed, after the first minute | 379 | 2.71 s | 4.99 s | 5.20 s | 6.64 s | **0** |
| Re-upload burst | 199 | 2.86 s | 5.11 s | 5.29 s | 5.36 s | **0** |

The four slowest files (14.4, 12.8, 9.8 and 6.8 s) are the first four files of
the feed: they landed in the first 9 seconds, while the job was still starting
(section 3). Every file after the first minute was queryable within 6.6 s.

Source: `results/run_all/e2e/latency.txt`. Reconcile passed 9 of 9 after the
feed and after the re-upload; events, board purchases and the scoreboard
fingerprint were identical before and after the re-upload
(`results/run_all/e2e/`). Neither alert fired while the run was going
(`alert_log.txt` is empty); the "feed silent" alert fired at 22:20, two
minutes after the feed ended, which is what it is for.

**30 seconds held for every file, with a worst case of 14.4 seconds (6.6 seconds after the first minute).**

### Repeat run

The same command again on 20 December, 11:46-12:09 UTC (folder `e2e4`, results in
`results/run_all/e2e4/`), after the code clean-up: 22 minutes 30 seconds from
"containers up" to "done". The feed wrote 400 files and 31,657 rows (the first run
wrote 399 and 31,538: the generator runs for 20 minutes of wall-clock time, so the
last file can fall either side of the cut); 30,987 events and 871 purchases were stored;
the re-upload sent 200 files and 16,018 rows.

| Files | Count | p50 | p95 | p99 | max | over 30 s |
|---|---|---|---|---|---|---|
| Feed, all files | 400 | 2.88 s | 5.13 s | 5.32 s | 7.90 s | **0** |
| Feed, after the first minute | 380 | 2.87 s | 5.13 s | 5.23 s | 5.45 s | **0** |
| Re-upload burst | 200 | 2.86 s | 5.11 s | 5.32 s | 5.42 s | **0** |

Reconcile passed 9 of 9 after the feed and after the re-upload, the events, purchases
and scoreboard fingerprint were identical before and after the re-upload, and no alert
fired during the run. The slowest files in both runs are the first files of the feed,
while the job was starting; they were slower in the first run (14.4 s) than in the
repeat (7.9 s). I did not isolate why, so treat start-up as the variable part and the
figures after the first minute (5.5-6.6 s) as the steady state.

## 2. Load test: the same job at rising rates (Docker volumes)

Run on 20 December 2026, 17:41-19:00 UTC, on the machine above (Docker 29.9.2,
PostgreSQL 16.15; the container limits are in `results/env/hardware.txt`).
Each step: 3 minutes of feed at the rate asked for, then up to 5 minutes to
drain. "Files" and the latency columns leave out files landing in the first 60 s
("after warm-up"). The ladder stops at the first step where 30 s is not held.
Raw: `results/loadtest/steps.jsonl`, per-file `*.files.csv`, CPU and memory
samples `*.stats`, job log `*.loader.log`, console `ladder.log`.

### Spark job

| Step | Asked (events/s) | Achieved | Files | p50 | p95 | max | 30 s held | Container CPU mean / max | Memory max |
|---|---|---|---|---|---|---|---|---|---|
| normal feed | (as generated) | 25.9 | 40 | 3.11 s | 5.19 s | 5.43 s | yes | 48.7 % / 197.22 % | 1,104 MiB |
| flash sale | (as generated) | 63.3 | 40 | 3.02 s | 5.15 s | 5.31 s | yes | 29.5 % / 191.11 % | 1,190 MiB |
| r100 | 100 | 100 | 155 | 2.85 s | 5.05 s | 5.33 s | yes | 39.1 % / 196.11 % | 1,320 MiB |
| r250 | 250 | 250 | 370 | 3.07 s | 5.33 s | 6.45 s | yes | 59.5 % / 208.03 % | 1,355 MiB |
| r500 | 500 | 500 | 746 | 3.17 s | 5.38 s | 6.01 s | yes | 69.6 % / 187.13 % | 1,340 MiB |
| r1000 | 1,000 | 1,000 | 1,477 | 3.80 s | 6.04 s | 6.67 s | yes | 100.2 % / 202.04 % | 1,323 MiB |
| r2000 | 2,000 | 2,000 | 2,963 | 4.91 s | 7.21 s | 8.55 s | yes | 135.7 % / 200.61 % | 1,443 MiB |
| r3000 | 3,000 | 3,000 | 4,443 | 6.70 s | 14.22 s | 19.21 s | yes | 135.1 % / 208.27 % | 1,675 MiB |
| r4000 | 4,000 | 4,000 | 5,923 | 68.94 s | 94.54 s | 99.30 s | **no** | 152.2 % / 206.47 % | 1,745 MiB |

CPU is a percentage of one core; the container's quota is 200 %.

**Where it breaks: between 3,000 and 4,000 events per second.** It held 30 s
through 3,000/s (worst file 19.2 s) and failed at 4,000/s (worst file 99.3 s,
median 68.9 s). Every step drained eventually (nothing was lost), but at
4,000/s the backlog grew faster than the job could clear it. Why, from the job's
own batch log (`results/loadtest/spark_batch_breakdown.txt`, made by
`python loadtest/batch_breakdown.py`, batches in the first minute left out):

| Step | Files per batch | Rows per batch | Time between commits | Spark read + parse | PostgreSQL write | Rest of the cycle |
|---|---|---|---|---|---|---|
| normal | 2 | 131 | 5.0 s | 0.09 s | 0.03 s | 4.9 s |
| r1000 | 60 | 4,952 | 5.0 s | 0.37 s | 0.24 s | 4.4 s |
| r2000 | 121 | 9,891 | 4.9 s | 0.64 s | 0.55 s | 3.7 s |
| r3000 | 182 | 14,941 | 5.5 s | 1.18 s | 1.15 s | 3.2 s |
| r4000 | 468 | 38,387 | 12.9 s | 3.75 s | 3.11 s | 6.0 s |

"Rest of the cycle" is the time between commits minus the time inside the batch:
waiting for the next 5 s trigger, listing the folder, planning and writing
checkpoint files. Up to 3,000/s a cycle fits inside the 5 s trigger (4.9-5.5 s).
At 4,000/s a batch carries about 468 files and 38,000 rows, the cycle stretches
to 12.9 s, and the queue grows. The database write is the smaller part; most of
the cycle is Spark's own work on 2 CPUs.

### The simpler design: a plain Python loader, same database logic

`jobs/poll_loader.py` lists the folder every 5 s, parses new files with the
same rules (`jobs/kk_rules.py`, the independent implementation reconcile uses)
and writes through the same transaction (`jobs/kk_sink.py`). Same container,
same 2-CPU limit.

| Step | Asked (events/s) | Achieved | Files | p50 | p95 | max | 30 s held | Container CPU mean / max | Memory max |
|---|---|---|---|---|---|---|---|---|---|
| normal feed |  | 25.9 | 40 | 2.82 s | 4.90 s | 4.93 s | yes | 0.9 % / 3.7 % | 161 MiB |
| flash sale |  | 63.3 | 40 | 2.85 s | 4.97 s | 5.09 s | yes | 1.7 % / 6.2 % | 160 MiB |
| r100 | 100 | 100 | 155 | 2.65 s | 4.85 s | 5.09 s | yes | 2.2 % / 6.54 % | 161 MiB |
| r250 | 250 | 250 | 370 | 2.65 s | 4.91 s | 5.16 s | yes | 0.6 % / 11.52 % | 162 MiB |
| r500 | 500 | 500 | 747 | 2.73 s | 5.02 s | 5.29 s | yes | 5.2 % / 17.53 % | 164 MiB |
| r1000 | 1,000 | 1,000 | 1,477 | 3.01 s | 5.24 s | 5.74 s | yes | 1.5 % / 27.73 % | 168 MiB |
| r2000 | 2,000 | 2,000 | 2,963 | 3.56 s | 5.82 s | 6.37 s | yes | 22.5 % / 81.04 % | 176 MiB |
| r3000 | 3,000 | 3,000 | 4,444 | 3.85 s | 6.10 s | 6.80 s | yes | 16.9 % / 64.6 % | 183 MiB |
| r4000 | 4,000 | 4,000 | 5,923 | 4.35 s | 6.68 s | 8.69 s | yes | 7.9 % / 75.68 % | 190 MiB |
| r8000 | 8,000 | 8,000 | 11,878 | 9.91 s | 14.72 s | 17.53 s | yes | 18.6 % / 111.48 % | 228 MiB |
| r16000 | 16,000 | 16,000 | 23,809 | 134.76 s | 193.93 s | 200.00 s | **no** | 50.1 % / 140.7 % | 240 MiB |

**Where it breaks: between 8,000 and 16,000 events per second.** It held 30 s
through 8,000/s (worst file 17.5 s) and failed at 16,000/s (worst file 200 s).
It has no start-up cost, so its first minute is as fast as the rest.

The generator reached every rate asked for, up to 16,000/s, so in both ladders
the pipeline broke first, not the generator.

**Memory.** The poll loader's container peaked at 161 MiB at the normal feed
and 240 MiB at 16,000/s; Spark's at 1,104 MiB and up to 1,745 MiB. Both were
read the same way (`docker stats` on the whole container, sampled every 4 s).
The earlier author's run reported 22 MiB for the loader; this run measured 160
MiB or more at every step, and I did not isolate the difference.

## 3. The first minute after a start

Including the first 60 s, Spark's worst file in a step was 11.3 s (normal),
9.1 s (flash), 9.3 s (r100), 7.1 s (r250), 10.8 s (r500), 12.3 s (r1000),
20.3 s (r2000) and 28.7 s (r3000) (`latency_s_all` in `steps.jsonl`). From the
engine starting to the first batch being saved took 20-28 s in the steps checked
(normal 25 s, r1000 20 s, r3000 28 s, from the job logs); files that land
meanwhile wait.
So **a restart of the Spark job can briefly exceed 30 s** when a backlog has
built up or the rate is high (28.7 s at 3,000/s is already close). The freshness alert needs two checks over
30 s ten seconds apart before it mails. In the Drill 1 rehearsal (section 1) the
files that landed during the outage and restart were up to 81.9 s late; the alert
mailed 28 s after the kill and cleared 2.0 minutes after the restart
(`results/drill1_rehearsal/mailpit_inbox.txt`). In the two full runs the slowest file
after the first minute was 6.6 s and 5.5 s, and in the two cart-stall runs the
freshness alert did not fire. Expect one short
page per cold start with files waiting; runbook section 2 says to warn the channel first. The poll loader's worst first-minute file
was 5.0 s at the normal feed, and no worse than its steady state at any step.

## Did 30 seconds hold?

| Situation | Held? | Evidence |
|---|---|---|
| Normal running, real 20-minute feed | **Yes**: max 14.4 s, 6.6 s after the first minute (p50 2.8 s) | section 1b |
| Re-upload of half a run at once | **Yes**, max 5.4 s | section 1b |
| Flash sale (2.4 times the traffic) | **Yes**, max 5.3 s | spark_flash |
| Tripled volume plus a flash sale on top (25.9 x 3 x 2.4 = about 190 events/s) | **Yes**: the 250/s step held at max 6.5 s | spark_r250 |
| Job down or stuck | **No**, by definition; detected 28 s after the kill (43 s behind) by the freshness alert | section 1, ADR-005 |
| First minute after a restart | **Not always**: up to 28.7 s at 3,000/s (under the bar, but only just) | section 3 |
| Above about 3,000 events/s (Spark) / 8,000 (poll loader) | **No** | section 2 |

## What I couldn't verify

* **PostgreSQL's own CPU and memory** were not measured: only the Spark container was sampled. The database does the duplicate check and scoreboard work for both loaders, so it is part of the cost at high rates.
* **A full day of files** was not run. Listing cost at one day's file count was measured on its own (75 ms on a volume) and archiving keeps the folder small, but latency after 24 hours of continuous running is not measured.
* **Other hardware.** Every number is from this one laptop. A server with faster disks and more cores will differ, in both directions for Spark (more cores help it; the start-up cost stays).
* **The load ladder ran once** (one run per rate, one machine); the two 20-minute runs were repeated, the ladder was not. The 4,000/s Spark and 16,000/s loader failures each ended their ladder, so nothing was run above them.
* **Each step lasted 3 minutes.** Slow drift over hours (memory, checkpoint growth) is not measured beyond the 20-minute full run (section 1b).
