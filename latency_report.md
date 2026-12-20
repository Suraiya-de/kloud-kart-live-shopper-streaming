# Latency report: landed to queryable

**Question.** Once a feed file lands, how long until its rows can be queried in
PostgreSQL, and does that stay within 30 seconds?

**Short answer.** Yes, in normal running: on the full 20-minute rebuild every
file was queryable within 14.4 seconds (median 2.8 s; within 6.6 s once the
job had warmed up; 7.9 s at worst in a repeat run), and at every load step up
to 2,000 events per second, about 75 times today's feed. It does
not hold in three situations, each covered below: while the job is down (by
design, and the freshness alert fires), in the first minute after a cold start
at higher rates, and above about 2,000 events per second.

## Machine every number here was measured on

| | |
|---|---|
| Host | Intel Core i7-10510U, 4 cores / 8 threads, 31.8 GB RAM, Windows 11 |
| Docker | 29.9.2 for sections 1 and 1b (29.7.2 for the load test in section 2), WSL2 VM with 8 vCPU and 15.5 GiB |
| Spark container (job, poll loader, alert checkers) | **2 CPUs, 4 GiB** (`SPARK_CPUS=2`, `SPARK_MEM_LIMIT=4g`, driver 2 GiB), Spark 4.1.3 `local[2]`, Python 3.10.12 |
| PostgreSQL container | PostgreSQL 16.15 for sections 1 and 1b (16.16 for the load test in section 2), no CPU or memory limit (shares the VM) |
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

Each step: 3 minutes of feed at the rate asked for, then up to 5 minutes to
drain. "After warm-up" leaves out files landing in the first 60 s.
Raw: `results/loadtest/steps.jsonl`, per-file `*.files.csv`, CPU and memory
samples `*.stats`, job log `*.loader.log`.

### Spark job

| Step | Asked (events/s) | Achieved | Files | p50 | p95 | max | 30 s held | Spark container CPU mean / max | Memory max |
|---|---|---|---|---|---|---|---|---|---|
| normal feed | (as generated) | 25.6 | 40 | 3.83 s | 5.72 s | 6.25 s | yes | 64 % / 218 % | 1,289 MiB |
| flash sale | (as generated) | 62.6 | 40 | 3.65 s | 5.46 s | 6.12 s | yes | 54 % / 207 % | 1,368 MiB |
| r100 | 100 | 100 | 155 | 3.71 s | 6.23 s | 7.01 s | yes | 84 % / 220 % | 1,293 MiB |
| r250 | 250 | 250 | 370 | 3.24 s | 5.47 s | 6.16 s | yes | 72 % / 238 % | 1,430 MiB |
| r500 | 500 | 500 | 746 | 3.93 s | 6.49 s | 7.48 s | yes | 86 % / 205 % | 1,268 MiB |
| r1000 | 1,000 | 1,000 | 1,477 | 4.88 s | 7.21 s | 8.26 s | yes | 112 % / 207 % | 1,337 MiB |
| r2000 | 2,000 | 2,000 | 2,963 | 7.24 s | 14.20 s | 18.26 s | yes | 145 % / 209 % | 1,733 MiB |
| r3000 | 3,000 | 3,000 | 4,444 | 54.06 s | 66.61 s | 70.49 s | **no** | 155 % / 220 % | 1,645 MiB |
| r4000 | 4,000 | 4,000 | 5,923 | 89.70 s | 124.02 s | 130.10 s | **no** | 148 % / 208 % | 2,089 MiB |

CPU is a percentage of one core; the container's quota is 200 %.

**Where it breaks: between 2,000 and 3,000 events per second.** Every step
drained eventually (nothing was lost), but from 3,000/s the backlog grew
faster than the job could clear it. Why, from the job's own batch log
(`results/loadtest/spark_batch_breakdown.txt`, warm-up batches left out):

| Step | Files per batch | Rows per batch | Time between commits | Spark read + parse | PostgreSQL write | Rest of the cycle |
|---|---|---|---|---|---|---|
| normal | 2 | 128 | 4.8 s | 0.33 s | 0.08 s | 4.4 s (mostly waiting for the next 5 s trigger) |
| r1000 | 65 | 5,229 | 4.8 s | 0.79 s | 0.47 s | 3.5 s (mostly waiting) |
| r2000 | 173 | 14,047 | 5.8 s | 1.76 s | 1.00 s | 3.1 s |
| r3000 | 408 | 33,023 | 13.2 s | 4.50 s | 2.26 s | 6.5 s |
| r4000 | 442 | 35,791 | 14.2 s | 4.17 s | 3.06 s | 7.0 s |

At 3,000/s files arrive at about 37 per second (about 81 rows each), so a
13-second cycle has to take about 480 files to keep up; it took 408 on
average, and each larger batch takes longer still, so the queue grows. The database write is the smallest part;
most of the cycle is Spark's own work on 2 CPUs.

### The simpler design: a plain Python loader, same database logic

`jobs/poll_loader.py` lists the folder every 5 s, parses new files with the
same rules (`jobs/kk_rules.py`, the independent implementation reconcile uses)
and writes through the same transaction (`jobs/kk_sink.py`). Same container,
same 2-CPU limit.

| Step | Asked | Achieved | Files | p50 | p95 | max | 30 s held | Container CPU mean / max | Memory max |
|---|---|---|---|---|---|---|---|---|---|
| normal feed | | 25.8 | 40 | 2.17 s | 4.21 s | 4.23 s | yes | 0.5 % / 4 % | 22 MiB |
| flash sale | | 63.0 | 40 | 2.83 s | 4.90 s | 5.02 s | yes | 0.7 % / 5 % | 22 MiB |
| r100 | 100 | 100 | 155 | 2.60 s | 4.86 s | 5.28 s | yes | 1.3 % / 9 % | 23 MiB |
| r250 | 250 | 250 | 370 | 2.62 s | 4.87 s | 5.16 s | yes | 2.0 % / 14 % | 24 MiB |
| r500 | 500 | 500 | 747 | 2.77 s | 5.02 s | 6.07 s | yes | 3.2 % / 15 % | 26 MiB |
| r1000 | 1,000 | 1,000 | 1,477 | 3.16 s | 5.41 s | 7.20 s | yes | 9.3 % / 114 % | 30 MiB |
| r2000 | 2,000 | 2,000 | 2,963 | 3.72 s | 6.06 s | 7.90 s | yes | 13.9 % / 67 % | 37 MiB |
| r3000 | 3,000 | 3,000 | 4,444 | 5.22 s | 8.62 s | 10.77 s | yes | 36.2 % / 109 % | 47 MiB |
| r4000 | 4,000 | 4,000 | 5,923 | 5.67 s | 10.61 s | 14.95 s | yes | 35.0 % / 102 % | 78 MiB |
| r8000 | 8,000 | 8,000 | 11,878 | 32.71 s | 37.74 s | 41.62 s | **no** | 62.5 % / 114 % | 84 MiB |

**Where it breaks: between 4,000 and 8,000 events per second.** It has no
start-up cost, so its first minute is as fast as the rest.

The generator reached every rate asked for, up to 8,000/s, so in both
ladders the pipeline broke first, not the generator.

## 3. The first minute after a start

Including the first 60 s, Spark's worst file in a step was 25.0 s (normal),
32.1 s (r100), 28.6 s (r250), 23.6 s (r500), 30.8 s (r1000) and 38.7 s
(r2000) (`latency_s_all` in `steps.jsonl`). The JVM takes 20-30 s to start,
plan the query and run its first batch; files that land meanwhile wait.
So **a restart of the Spark job can briefly exceed 30 s**, even at normal
volume when a backlog has built up. The freshness alert needs two checks over
30 s ten seconds apart before it mails. In the Drill 1 rehearsal (section 1) the
files that landed during the outage and restart were up to 81.9 s late; the alert
mailed 28 s after the kill and cleared 2.0 minutes after the restart
(`results/drill1_rehearsal/mailpit_inbox.txt`). In the two full runs the slowest file
after the first minute was 6.6 s and 5.5 s, and in the two cart-stall runs the
freshness alert did not fire. Expect one short
page per cold start with files waiting; runbook section 2 says to warn the channel first. The poll loader's worst first-minute file
was 4.3 s at the normal feed.

## Did 30 seconds hold?

| Situation | Held? | Evidence |
|---|---|---|
| Normal running, real 20-minute feed | **Yes**: max 14.4 s, 6.6 s after the first minute (p50 2.8 s) | section 1b |
| Re-upload of half a run at once | **Yes**, max 5.4 s | section 1b |
| Flash sale (2.4 times the traffic) | **Yes**, max 6.1 s | spark_flash |
| Tripled volume plus a flash sale on top (26.3 x 3 x 2.4 = about 190 events/s) | **Yes**: the 250/s step held at max 6.2 s | spark_r250 |
| Job down or stuck | **No**, by definition; detected 28 s after the kill (43 s behind) by the freshness alert | section 1, ADR-005 |
| First minute after a cold start | **Not always**: up to 38.7 s at 2,000/s | section 3 |
| Above about 2,000 events/s (Spark) / 4,000 (poll loader) | **No** | section 2 |

## What I couldn't verify

* **PostgreSQL's own CPU and memory** were not measured: only the Spark container was sampled. The database does the duplicate check and scoreboard work for both loaders, so it is part of the cost at high rates.
* **A full day of files** was not run. Listing cost at one day's file count was measured on its own (75 ms on a volume) and archiving keeps the folder small, but latency after 24 hours of continuous running is not measured.
* **Other hardware.** Every number is from this one laptop. A server with faster disks and more cores will differ, in both directions for Spark (more cores help it; the start-up cost stays).
* **Each step lasted 3 minutes.** Slow drift over hours (memory, checkpoint growth) is not measured beyond the 20-minute full run (section 1b).
