# Kloud Kart live shopper activity

A Spark Structured Streaming job reads the storefront's CSV feed as files land
and writes raw events plus a per-minute scoreboard to PostgreSQL. It is
duplicate-safe against re-uploads, measured within 30 seconds from landing to
queryable, and watched by two alerts: freshness, and carts not converting.

Start with **docs/memo.md** (the client answer), then **docs/architecture.md**.

## Run everything with one command

Needs Docker Desktop on Windows. All commands are PowerShell. The PowerShell scripts were run only on Windows; on macOS or Linux they would need PowerShell 7 (`pwsh`) and are untested there.

```powershell
Copy-Item .env.example .env
notepad .env
# set POSTGRES_PASSWORD and PGPASSWORD to the same new password (never commit .env), and set
#   LANDING_DIR=spark_landing
#   CHECKPOINT_DIR=spark_checkpoints
# (Docker volumes: the Windows shared folder is too slow to list, latency_report.md section 1)
.\run_all.ps1
```

`run_all.ps1` builds and starts the containers, creates every table and view,
starts the job and both alerts, runs the 20-minute feed, re-uploads half of it
(last month's incident), reconciles every row, and prints landed-to-queryable
latency. Outputs go to `results/run_all/<SOURCE_DIR>/`. It refuses to run over
a folder that already holds files (the feed re-sends the same event ids each
time); use new names or `-Reset`:

```powershell
.\run_all.ps1 -Database kloudkart_e2e -SourceDir e2e -Checkpoint e2e   # what was run for results/run_all/e2e/
.\run_all.ps1 -FeedMinutes 5 -SourceDir try1 -Checkpoint try1     # shorter feed
```

Mail from both alerts lands in Mailpit: http://localhost:8025.

On the machine in the Machine section below, the first run took 22 min 29 s from
`containers up` to `done` (feed 20 min 9 s, re-upload and checks 1 min 31 s; a repeat run took 22 min 30 s), after a
one-off image build of 6 min 52 s that depends on your connection.

## Run the unit tests

The parsing contract has dependency-free regression tests. Use Python 3.10 or
newer:

```powershell
py -3.10 -m unittest discover -s tests -v
```

On macOS/Linux, use `python3.10 -m unittest discover -s tests -v`. The full
pipeline launcher and operator commands below are PowerShell scripts and are
tested on Windows; the containers provide the pipeline's runtime dependencies.

## Day-to-day commands (`.\kk.ps1 help` lists them all)

| Command | What it does |
|---|---|
| `.\kk.ps1 up` / `db-init` | start containers / create or update tables (idempotent) |
| `.\kk.ps1 start` / `stop` / `status` / `log` | the streaming job; `stop` waits for a batch boundary |
| `.\kk.ps1 feed --minutes 20` | run the generator into the landing folder |
| `.\kk.ps1 replay` | re-upload the second half of what landed |
| `.\kk.ps1 reconcile` | prove events and scoreboard against the files (9 checks, PASS/FAIL) |
| `.\kk.ps1 alert-start` / `cart-alert-start` | freshness alert / cart-stall alert, in the background |
| `.\kk.ps1 poll-start` / `poll-stop` | the plain-Python loader (ADR-004) instead of Spark |
| `.\kk.ps1 archive` | move loaded files older than 26 h out of the folder |
| `.\kk.ps1 rebuild-scoreboard` | recompute the scoreboard from stored events |
| `.\kk.ps1 retire-checkpoint` | move the checkpoint aside (never delete) |
| `.\kk.ps1 sql -c "SELECT ..."` | psql against the chosen database |
| `.\kk.ps1 stall-demo` | demo: a live feed in which one category stops buying |

Settings are environment variables: `$env:DB_NAME`, `$env:SOURCE_DIR` (default `live`), `$env:CHECKPOINT` (default `live_events`), `$env:COHORT` (default `cohort_1`). Clear one with `Remove-Item Env:DB_NAME`.

Every folder in `results/` (`run_all`, `drill1_rehearsal`, `drill2_rehearsal`, `cart_stall`, `loadtest`, `baseline`) was produced on 19 and 20 December 2026 with these PowerShell scripts, and so is `results/diagnosis/profile_baseline_folder.json` (written by `run_baseline.ps1`).

## Other commands that produced the results

```powershell
.\loadtest\run_ladder.ps1            # load test, both loaders (results/loadtest/); needs Python
.\loadtest\run_ladder.ps1 -SkipDone  # resume an interrupted ladder
.\loadtest\run_baseline.ps1         # the naive design and a re-upload (results/baseline/); about 6 minutes
python jobs\cart_stall_sizing.py 0.2172 50.1  # alert sizing (results/cart_stall/sizing.txt)
.\kk.ps1 sql-file sql\90_diagnosis_queries.sql
.\kk.ps1 sql-file sql\92_impact_if_uncaught.sql
.\kk.ps1 sql-file sql\91_latency_summary.sql -v "from='2026-12-19 21:56:00+00'" -v "to='2026-12-19 22:19:00+00'"
```

## Where things are

| Deliverable | File |
|---|---|
| 1. Diagnosis, every row reconciled, ranked by revenue risk | `data_findings.md` |
| 2. Pipeline and SQL | `jobs/stream_events.py`, `jobs/kk_parse.py`, `jobs/kk_sink.py`, `sql/01_schema.sql`, `sql/02_views.sql`, `sql/03_roles.sql` |
| 3. ADRs: writing to PostgreSQL, duplicate safety, late data; latency | `docs/adr/ADR-001..003`, `latency_report.md` |
| 4. Load test and "Is Spark justified?" | `loadtest/`, `results/loadtest/`, `docs/adr/ADR-004-is-spark-justified.md` |
| 5. Freshness alert | `jobs/freshness_alert.py`, `docs/adr/ADR-005-freshness-alert.md`, `results/drill1_rehearsal/` |
| 6. Runbook and post-mortem | `runbook.md`, `postmortem.md`, `results/drill1_rehearsal/`; Drill 2 rehearsed 2026-12-20: `results/drill2_rehearsal/README.md` |
| 7. Memo to Nana | `docs/memo.md` |
| 8. Improvement: cart-stall alert | `jobs/cart_stall_alert.py`, `docs/improvement-cart-stall-alert.md`, `results/cart_stall/` |
| Parser regression tests | `tests/test_kk_rules.py` |
| Queue path decision (prototype; end-to-end proof pending) | `docs/adr/ADR-006-kafka-queue-swap.md` |
| Architecture diagrams | `docs/architecture.md` |

Supporting code: `jobs/kk_rules.py` (the same rules in plain Python, used by
reconcile and the poll loader), `jobs/reconcile.py`, `jobs/profile_feed.py`
(feed profiler), `jobs/poll_loader.py`, `jobs/archive_landing.py`,
`jobs/baseline_naive.py` (the naive first attempt, for comparison only).

## Machine

All numbers: Intel i7-10510U 4C/8T, 31.8 GB RAM, Windows 11, Docker VM 8 vCPU
/ 15.5 GiB, Spark container 2 CPUs / 4 GiB and Python 3.10.12
(`results/env/hardware.txt`).

## Secrets

The password lives only in `.env` (ignored by `.gitignore`). No script,
report or result file contains it; containers read it from the environment.
