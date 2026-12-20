# Data findings: Kloud Kart's live shopper feed

What is wrong with the feed, how each problem was found, what it would do to
Nana Adjei's numbers if nobody caught it, and what the pipeline does about it.
Ranked by danger to revenue, not by the order found.

**Evidence base.** One 20-minute run of the feed at normal pace (cohort
`cohort_1`, 399 files, 19 Dec 2026 21:56–22:17 UTC) followed by the
re-upload incident replayed on top (199 more files). Every number below comes
from one of these, re-runnable with the command shown:

* file-level profile, independent of the pipeline: `python3 jobs/profile_feed.py --landing <folder> --out <file>.json`, run inside the Spark container on the 399 files that landed before the re-upload (`results/diagnosis/profile_e2e_run.json`) and on all 598 files (`profile_e2e_run_with_replay.json`)
* price and repeated-content checks: `python3 jobs/diagnosis_extras.py --landing <folder>` → `results/diagnosis/price_consistency_e2e_run.txt`, `same_content_different_ids_e2e_run.txt`
* the loaded tables (these include the re-upload's 199 files): `sql/90_diagnosis_queries.sql` → `results/diagnosis/detection_queries_e2e_run.txt`
* impact if uncaught: `sql/92_impact_if_uncaught.sql` → `results/diagnosis/impact_if_uncaught_e2e_run.txt`
* row-by-row proof: `.\kk.ps1 reconcile` → `results/run_all/e2e/reconcile_after_feed.txt`, `reconcile_after_replay.txt`

The generator is seeded by the cohort name, so any 20-minute `cohort_1` run
has nearly the same defects in the same rows; counts differ by a few rows from
run to run.

## Every row, top to bottom

| Step | Rows | Where from |
|---|---|---|
| Lines in the 399 files | 31,928 | profile `lines_header` + `data_rows` |
| − header lines (9 files have none) | 390 | |
| = data rows | **31,538** | |
| − rejected, kept in `live.quarantine` with the reason | 342 | 175 bad quantity, 89 bad event time, 78 truncated |
| − same row again (same id, same content) | 227 | in-file copies |
| − old id re-sent with different content, kept in `live.event_conflicts` | 100 | |
| = distinct events stored in `live.events` | **30,869** | 25,971 views, 4,025 cart adds, 873 purchases |
| − arrived more than 30 minutes late (in daily totals, not on the live scoreboard, ADR-003) | 128 | |
| = events on the live scoreboard | **30,741** | `live.scoreboard_minute` total |
| Re-upload: 199 files, 15,899 data rows | → 0 stored | 15,678 duplicates, 49 conflicts, 172 rejected |

Purchases: 873 (872 dated 19 Dec, 1 dated 18 Dec), 1,223 units, GHS
1,893,709.02 for the 866 with a usable price; 7 purchases have no usable
price. `.\kk.ps1 reconcile` re-derives every one of these rows from the files
with an independent implementation of the rules and finds 0 differences
(9 of 9 checks pass, before and after the re-upload).

## Findings, ranked by danger to revenue

| Rank | Finding | How detected | Evidence | Impact on Nana's numbers if uncaught | Risk | Fix / decision |
|---|---|---|---|---|---|---|
| 1 | **F-06 Prices in pesewas.** Some rows give the price in pesewas with currency `GHp` | profile `spellings.currency`; `sql/92` F-06 | 364 rows (1.2%), 12 of them purchases (11 with a readable price). After ÷100 the price equals the product's usual price in 353 of 353 rows (`results/diagnosis/price_consistency_e2e_run.txt`) | Read as cedis, those 11 purchases add **GHS 3.23 million** to GHS 1.89 million of real revenue: revenue overstated **2.7×** in 20 minutes | Critical | Divide by 100, flag `price_in_pesewas`. Decided (Q4) |
| 2 | **F-01 Whole files re-sent under new names** (last month's outage) | `--replay`; `live.ingested_files` (`inserted = 0`); `sql/90` F-01 | 199 files, 15,899 rows re-sent; 444 of them purchases | A loader that appends adds **437 purchases on top of 873 (+50%)** for the afternoon. The baseline did exactly this: 7,005 rows for 4,678 events (`results/baseline/naive_counts.txt`, measured 20 Dec 2026 with `loadtest\run_baseline.ps1`) | Critical | `event_id` is the key, first copy wins; scoreboard only counts newly stored rows (ADR-002). Proven: 0 stored, every figure unchanged (`results/run_all/e2e/before_replay.txt` = `after_replay.txt`) |
| 3 | **F-05 One event, many spellings** | profile `spellings.event_type`; `sql/92` F-05 | purchases arrive as `purchase` 468, `PURCHASE` 153, `Purchase` 141, `checkout` 131; views in 4 spellings, cart adds in 3 | A report matching `purchase` exactly sees **52.5% of purchases** (458 of 873); ignoring case still misses all 126 `checkout` purchases (14.4%) | Critical | Fold to `view` / `cart_add` / `purchase`; `checkout` counts as a purchase (Q3). Original kept in `source_event_type` |
| 4 | **F-04 Impossible quantities** (0, −1, −2) | profile `non_positive_quantity` | 175 rows; 14 purchase lines | Units −19 and revenue **−GHS 54,135** (negative sales cancel real ones) | High | Quarantined with reason `bad_quantity` (Q4) |
| 5 | **F-02 Old event id re-sent with different content** | pipeline classification; profile `repeat_rows` | 100 rows (1 purchase, 17 cart adds). Every one carries the exact content of another stored event (`conflicts_whose_content_equals_another_accepted_event` = 100), so they are copies under a recycled id, not new events | Counted, they add 100 phantom events; last-wins would overwrite 100 real events with copies of others | High | First version wins; the copy goes to `live.event_conflicts` (ADR-002) |
| 6 | **F-07 Prices that are not numbers** | profile `unparseable_price_text`; `results/diagnosis/price_consistency_e2e_run.txt` | 254 rows: `GHS 240.00` 49, `1,240.00` 41, `N/A` 34, `null` 35, empty 95. The `GHS 240.00` / `1,240.00` values match the product's real price in **0 of 90 rows**: placeholders, not prices | 7 purchases have unknown revenue. A parser that "cleans" the text invents revenue (GHS 240 in this run) | Medium | Only plain numbers are trusted; the event still counts, revenue left unknown and flagged (`price_not_a_number`, `price_missing`). This **changed my recommended Q4 answer** after the evidence |
| 7 | **F-03 Files without a header line** | profile `files_without_header`; baseline | 9 of 399 files (2.3%) | A reader told "first line is a header" silently drops one real row per such file: 4 rows lost in the baseline (7,009 lines, 7,005 stored + 0 header rows) | Medium | Every line read as text; a header is recognised by its content, not its position |
| 8 | **F-08 Late arrivals** | `arrival_lag_s`; `sql/90` F-08 | 1,048 events 1–30 min late; 128 more than 2 hours late (max 30.0 h); 33 events, 1 purchase, dated the day before their file landed | 3 purchases (GHS 4,988) never appear on a live view cut at 30 min; a day closed at midnight misses events that arrive the next day | Medium | All stored; live view counts arrivals within 30 min; daily totals count everything; a day is final 31 h after it ends (ADR-003) |
| 9 | **F-09 The same row twice in one file** | profile `repeat_rows` | 227 rows (9 purchases) | +9 purchases per 20 minutes | Medium | Same key rule as F-01 |
| 10 | **F-10 Event time in four formats, some unreadable** | profile flags, `unparseable_event_time_text` | `YYYY-MM-DD HH:MM:SS` 25,126 (79.7%), ISO with offset 4,085, epoch milliseconds 1,722, `DD/MM/YYYY HH:MM` 516; unreadable 89 (`0000-00-00…` 30, `2026-13-45…` 21, `not_a_date` 19, empty 19) | A single-format parser rejects ~20% of events; `DD/MM` read as `MM/DD` misdates them; epoch numbers read as text sort wrongly | Medium | All four parsed explicitly to UTC; unreadable ones quarantined. Day-first format loses seconds (flag `time_minute_precision`) |
| 11 | **F-11 Category spellings** | profile `spellings.category` | 157 rows (`phones & accessories`, `PHONES AND ACCESSORIES`, `Groceries `…) | The scoreboard would show 9 categories instead of 4, splitting phone-accessory counts during the exact promotion Nana cares about | Medium | Folded to the 4 canonical names; original kept |
| 12 | **F-12 Truncated rows and an extra column** | profile `fields_per_row` | 78 rows with 4–11 fields; 477 rows (6 files) with a 13th `ab_variant` column | Truncated rows would shift or null required fields; the extra column is harmless if read by position | Low | Truncated rows quarantined; `ab_variant` ignored, flagged `extra_column` |
| 13 | **F-13 Product ids outside the catalogue** | profile `products_seen_under_20_times` | 95 ids (50016–59xxx), 97 rows, each seen once; they carry real catalogue prices and valid categories | Category counts unaffected; product-level reports cannot attribute them | Low | Kept and counted (Q4); flag for the web team |
| 14 | **F-14 Missing product or session id** | flags | product missing 137, session missing 127 | Category counts unaffected; funnel-by-session loses 127 events | Low | Kept, flagged |
| 15 | **F-15 A re-sent id whose original was rejected is accepted** | profile `of_which_involving_a_quarantined_id`; `results/diagnosis/same_content_different_ids_e2e_run.txt` | 1 row in 20 minutes (a view) | One view counted twice | Low | Accepted risk: there is no stored original to compare against. Documented in ADR-002 |
| 16 | **F-16 2% of files are written in place, not renamed into place** | generator source (`shutil.copyfile` branch) | not observed: 0 of 598 files read with fewer rows than on disk (`reconcile` per-file check) | A file read while half-written would lose its tail rows, permanently | Low (watch) | Detected by `.\kk.ps1 reconcile` (per-file counts). Not fixable without changing the storefront's writer |

## Operational findings (not in the data, but in how it arrives)

| Finding | Evidence | Consequence | Decision |
|---|---|---|---|
| **O-1 Listing a Windows shared folder grows with the folder** | list+stat of 28,800 files (one day at normal pace): **22.0 s** on the shared folder vs **0.075 s** in a Docker volume (`results/latency/listing_bench.txt`) | The 30-second bar would break within hours of a normal day | Landing and checkpoints moved to Docker volumes (the compose file's documented option); `.\kk.ps1 archive` keeps the folder to about a day |
| **O-2 Same cohort, same event ids on every run** | generator seeds on the cohort name only | Re-running the generator into the same folder is itself a full re-upload; load tests must start empty | `loadtest\run_step.ps1` resets its own database each step |
| **O-3 Feed volume is far above the stated business volume** | 873 purchases in 20 minutes ≈ 62,900 a day if sustained, against ~4,000 orders a day | "Today's volume" must be read from the feed, not the brief | ADR-004 measures both |
| **O-4 The Spark container sees 8 cores but may use 2** | `nproc` = 8 inside, CPU quota 2 (`results/env/hardware.txt`) | `local[*]` would run 8 threads on 2 CPUs | Job runs `local[2]` |

## Looked wrong, isn't

| Pattern | Why it is genuine |
|---|---|
| 42% of events (13,046) have no customer id, including 364 purchases | Guest shoppers. Sessions are tracked; only the login is missing. Excluding them would drop 42% of purchases |
| Lagos appears in ~10% of rows (3,144 events) | A Ghanaian retailer selling across the border to Nigeria is plausible; the rows are otherwise complete and well formed. Kept; worth confirming with Nana that Kloud Kart ships to Nigeria |
| `"Accra, Greater Accra"` with a comma inside the city | Properly quoted CSV, not a broken row. But the `, Greater Accra` suffix is junk: it is also attached to Kumasi, Takoradi and Lagos (72 rows). Trimmed to the city |
| 151 pairs of views with identical content but different ids | Same shopper viewing the same product twice within the same second: real page views (all 151 are views, none are carts or purchases). Only the 1 case in F-15 is a copy |
| Timestamps without a time zone | They are UTC (the ISO ones say `+00:00`). Ghana is UTC+0 all year with no daylight saving, so the UTC date is the Accra business date |
| File numbers start at 2 and skip on restart | The generator increments before writing. No file is missing (`file_sequence_gaps` = []) |
| Hidden `.events_*.csv.partial` files | Files being written; renamed into place when complete. Spark ignores names starting with `.` |
| Events 0–25 s older than their file | The storefront batches events every few seconds; normal |
| 128 events more than 2 hours late, up to 30 hours | Real late deliveries, valid in every other respect; kept and counted in daily totals |
| 3 events in the 30-minute-to-2-hour band in the database (0 in the profile) | 2-hour-late events written in the minute-precision format lose their seconds and land just under 7,200 s. Boundary rounding, not a third population |
| Extra `ab_variant` column | An A/B-test marker; it does not touch any business field |

## What I couldn't verify

* **Finance's figures.** No Finance extract was provided, so "matches Finance
  exactly" is proven against the feed itself, not against Finance's ledger.
  The definitions behind the match (a `checkout` is a purchase; the day is
  the Accra date of the event; revenue = quantity × unit price) are mine,
  agreed with the owner, and must be checked with Finance.
* **Whether the 95 out-of-catalogue product ids are corrupted ids or new
  products.** Their prices match existing products, which suggests corruption,
  but only the web team can confirm.
* **Whether Kloud Kart sells to Lagos.**
* **Partial reads (F-16)** were not observed in 598 files; a longer or busier
  run could still produce one. Reconciliation would show it.
