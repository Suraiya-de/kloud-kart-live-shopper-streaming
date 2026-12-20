# ADR-004: Is Spark justified at this volume?

* Status: accepted. Verdict: Spark is not justified on volume. Owner's decision (2026-12-20): **keep Spark** in production; the simple loader stays built and proven as the fallback
* Date: 2026-12-20
* Related: latency_report.md, `results/loadtest/` (steps.jsonl, spark_batch_breakdown.txt, reconcile_poll_flash.txt), `jobs/stream_events.py`, `jobs/poll_loader.py`, `loadtest\run_ladder.ps1`

Every number below was measured on one laptop: Intel i7-10510U (4 cores / 8
threads), 31.8 GB RAM, Docker VM 8 vCPU / 15.5 GiB, with the loader's
container capped at **2 CPUs and 4 GiB**; PostgreSQL 16.15 in its own container
without a cap (`results/env/hardware.txt`). Load test run on 20 December 2026,
17:41-19:00 UTC.

## Context

Nana asks, fairly, whether Kloud Kart has "big data". The volumes:

| | Events per second | Source |
|---|---|---|
| Today's feed (normal day) | **25.9-26.3** | generator, 20-min run: 31,538 rows in 1,198.6 s; load step: 25.9 |
| Flash sale | **63.3** (2.4 times normal) | spark_flash step |
| Tripled within a year | about **79** | 3 x 26.3 |
| Tripled, plus a flash sale on top | about **190** | 79 x 2.4 |

That is one CSV file every ~3 seconds, about 2.3 million events a day.
Each day's raw data is about 0.25 GB of CSV (3.5 MB per 20 minutes, `data/feed_normal`). All of it fits in one
PostgreSQL table on one machine for years.

Two designs were built and measured with **identical database logic**: both
write each batch through the same one-transaction sink (`jobs/kk_sink.py`), so
duplicate-safety, late data and the scoreboard behave the same.

* **Spark**: Structured Streaming file source, trigger every 5 s, `local[2]`, `foreachBatch` into the sink.
* **Simpler design**: `jobs/poll_loader.py`, a plain Python loop that lists the folder every 5 s, parses new files with the same rules, and writes through the same sink. It remembers what it has read in `live.ingested_files`, inside the same transaction as the rows, so it resumes after a crash exactly where it stopped.

Both were driven with the generator's `--rate` in steps from the normal feed
to past where freshness broke (3 minutes per step, each from an empty state).

## The numbers

Landed-to-queryable, files after the first minute, worst file in the step:

| Events/s asked | Achieved | Spark max | Spark held 30 s | Poll loader max | Poll held 30 s |
|---|---|---|---|---|---|
| normal (25.9) | 25.9 | 5.43 s | yes | 4.93 s | yes |
| flash sale (63.3) | 63.3 | 5.31 s | yes | 5.09 s | yes |
| 100 | 100 | 5.33 s | yes | 5.09 s | yes |
| 250 (beyond tripled + flash) | 250 | 6.45 s | yes | 5.16 s | yes |
| 500 | 500 | 6.01 s | yes | 5.29 s | yes |
| 1,000 | 1,000 | 6.67 s | yes | 5.74 s | yes |
| 2,000 | 2,000 | 8.55 s | yes | 6.37 s | yes |
| 3,000 | 3,000 | 19.21 s | yes | 6.80 s | yes |
| 4,000 | 4,000 | 99.30 s | **no** | 8.69 s | yes |
| 8,000 | 8,000 | (not run, broken at 4,000) |  | 17.53 s | yes |
| 16,000 | 16,000 | (not run, broken at 4,000) |  | 200.00 s | **no** |

What each costs to run at today's volume (normal-feed step):

| | Spark | Poll loader |
|---|---|---|
| CPU, mean (of a 200 % quota) | 49 % | 0.9 % |
| Memory, max | 1,104 MiB | 161 MiB |
| Start-up before the first batch | 20-28 s (engine start to first batch saved: 25 s, 20 s, 28 s in three steps) | 5 s (the first 5 s poll) |
| Worst file in the first minute after a start | 11.3 s (28.7 s at 3,000/s) | 5.0 s |
| Code specific to it | `stream_events.py` + `kk_parse.py` (Spark parsing) | `poll_loader.py` (reuses `kk_rules.py`) |
| Proven duplicate-safe | reconcile 9/9 after feed and after a re-upload (`results/run_all/e2e/`) | reconcile on a repeat of its flash-sale step (`results/loadtest/reconcile_poll_flash.txt`) |

Why Spark is the slower one here (`spark_batch_breakdown.txt`, made by
`python loadtest/batch_breakdown.py`): up to 3,000/s a batch cycle fits inside
the 5 s trigger. At 4,000/s a cycle took 12.9 s, of which the PostgreSQL write
was 3.1 s, Spark's reading and parsing 3.8 s, and Spark's per-batch
bookkeeping (listing, planning, checkpoint files) about 6.0 s. Spark's
strength is spreading work over many machines; with 2 CPUs on one machine,
and every batch funnelled to one database transaction (which is what makes it
duplicate-safe), it pays that bookkeeping without getting the spread.

## Decision (verdict)

**No: Spark is not justified at Kloud Kart's volume.** On this hardware the
simpler loader is faster at every step, uses about one seventh of the memory (161 MiB against 1,104 MiB) and
almost no CPU (0.9 % against 49 %), starts instantly, and has the same guarantees because the
guarantees live in PostgreSQL, not in Spark.

What the simpler design needs:

* **At today's volume:** one small process on the existing machine. Measured: max 4.9 s against a 30-second bar, 161 MiB, under 1 % of a CPU. Headroom: it held 30 s up to 8,000 events/s, **309 times today's feed**.
* **At tripling (79/s, about 190/s with a flash sale on top):** nothing more. The 250/s step held at 5.2 s max. Headroom over tripled-plus-flash: about 40 times.
* What it needs that Spark gives for free: its own record of files read (done: `live.ingested_files`, in the same transaction), a stop/restart procedure (done: `.\kk.ps1 poll-start` / `poll-stop`), and its parsing rules kept in one place (they already are: `kk_rules.py` is the rule set reconcile trusts).

What Spark buys here, honestly:

* A mature, checkpointed "which files have I read" that we did not have to write. (The simple loader gets the equivalent from one query on `live.ingested_files`, in a 74-line program, because the database already holds it.)
* The queue swap (stretch, ADR-006 if built) is a one-option change in Spark (`format("kafka")`). The simpler loader would need a Kafka consumer added: small, but new code.
* A path to many machines if volume ever outgrows one. At Kloud Kart's numbers that is far away (below).
* It is the tool the team learned in Module 5A, so there is one familiar engine for batch and streaming.

What it costs: 1.1 GB of memory (1.7 GB at the highest rate) and a JVM to run and patch; 20-28 s restarts
that can push a few files past 30 s; slower freshness than the simple loader
at every rate measured; more moving parts for whoever is on call.

## When the answer flips

* **Volume:** the simple loader broke between 8,000 and 16,000 events per second on 2 CPUs: **309-618 times today's feed, 42-84 times tripled-plus-flash**. Spark broke between 3,000 and 4,000: 116-154 times today's feed. Even there the first move is cheaper than Spark: parse files in parallel processes or give the container more CPUs. Spark only wins once the work must be spread across several machines, and then the single PostgreSQL write path becomes the limit for both designs.
* **Shape of the work:** if Nana later wants stateful streaming logic that PostgreSQL can't do per batch (for example joins between live streams with time windows, or per-session state over hours), Spark's engine earns its keep regardless of volume.
* **Feed source:** a move to a message queue with many partitions and replay needs shifts the balance a little towards Spark (ADR-006 if built), but not past the volume test above.

## Alternatives considered

* **Poll every minute (the developer's suggestion).** Fails the bar by design: a file landing just after a poll waits up to 60 s. Polling every 5 s, as measured, is the same idea done fast enough.
* **Kafka.** Solves delivery, not volume; Kloud Kart's volume does not need it (stretch ADR covers cost and timing).
* **Spark with more CPUs.** Not measured beyond 2. It would raise Spark's ceiling but not its start-up time or memory, and the simple loader already clears the bar with about 40 times headroom over the year's growth.

## Consequences

* The Spark job stays delivered and working (it meets the bar with 116 times headroom: it held 30 s up to 3,000 events/s), and is the documented default in `run_all.ps1` and the runbook because the brief asks for it.
* The verdict was put to the owner, who chose to **keep Spark** (2026-12-20). It meets the bar with 116 times headroom, and the reasons in "What Spark buys" (the queue swap, one engine for batch and streaming) outweigh the running cost at this size. The simple loader stays as a tested fallback: switching is one command each way (`.\kk.ps1 stop` then `.\kk.ps1 poll-start`), the tables do not change, and both read the same folder.
* Two parsers now exist (Spark's in `kk_parse.py`, Python's in `kk_rules.py`). Keeping both in step is enforced by reconcile, which fails if they disagree. If Spark is retired, `kk_parse.py` goes with it.

## Cost if wrong

If volume grows far faster than "triple in a year" (past ~8,000 events/s
sustained) on the simple loader, freshness breaks and the alert fires. The
fallback, the Spark job, is already built and proven on the same tables;
the switch back is minutes, not a rebuild. Nothing is lost either way,
because both write through the same duplicate-safe transaction.

## Revisit

* When sustained volume passes **1,000 events per second** (about 40 times today), re-run `loadtest\run_ladder.ps1` on the production machine.
* When the feed moves to a queue, or Nana asks for cross-stream or per-session logic.
* If the production machine is not like this laptop (numbers are from this hardware only).

What I couldn't verify: PostgreSQL's own CPU was not sampled in the ladder;
steps lasted 3 minutes, so slow drift over hours is not measured for either
loader; Spark beyond 2 CPUs was not measured. The poll loader is checked by
reconcile with the same rule code it runs on, so that check proves the
database logic, not the parsing rules (Spark's run, checked against a
different implementation, does that).
