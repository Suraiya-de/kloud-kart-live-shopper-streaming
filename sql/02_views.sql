-- =====================================================================
-- 02_views.sql  -  the read-only queries the analyst uses
-- =====================================================================
-- WHAT IT IS FOR
--   Defines "views". A view is a saved SELECT query with a name. You query
--   it like a table, but it stores no data of its own: every time you read
--   it, the database runs the saved query on the real tables.
-- WHEN IT RUNS, AND BY WHAT
--   Run by:  .\kk.ps1 db-init  (after 01_schema.sql, before 03_roles.sql).
--   CREATE OR REPLACE VIEW makes it safe to run again: the view is simply
--   redefined.
-- WHAT IT PRODUCES
--   Five views: scoreboard_last_hour, scoreboard_today, daily_category,
--   file_freshness and pipeline_health.
-- How to use one:   SELECT * FROM live.scoreboard_today;
--
-- SQL WORDS USED BELOW
--   SUM / COUNT / MAX  add up, count, or take the biggest value.
--   GROUP BY           makes one output row per group (e.g. per category).
--   FILTER (WHERE ..)  an extra condition that applies to one SUM or COUNT
--                      only, so one query can count several things at once.
--   NULLIF(x, 0)       gives NULL instead of 0, which stops "divide by zero".
--   date_trunc         cuts a time down, e.g. to the start of the minute.
--   AT TIME ZONE       converts a timestamp to or from another time zone.
--   EXTRACT(EPOCH ..)  turns a time gap into a number of seconds.
--   CTE (WITH ... AS)  a named, temporary result used inside one query.
--   percentile_cont    the value below which a given share of rows fall
--                      (0.5 = the median, 0.95 = 95% of rows are at or below).
-- =====================================================================

-- ---------------------------------------------------------------------
-- live.scoreboard_last_hour
-- ---------------------------------------------------------------------
-- Answers: "what has been happening in the last 60 minutes, minute by minute
-- and category by category?" Good for a live chart.
-- It copies the scoreboard rows whose minute is within the last hour.
-- date_trunc('minute', now()) is the current time cut down to the start of
-- this minute; minus 60 minutes gives the cut-off.
-- Illustrative output (shape only, not a measured result): minute 10:42, category Phones, views 30, purchases 2.
CREATE OR REPLACE VIEW live.scoreboard_last_hour AS
SELECT
    minute,
    category,
    views,
    cart_adds,
    purchases,
    purchase_units,
    revenue_ghs,
    updated_at
FROM live.scoreboard_minute
WHERE minute >= date_trunc('minute', now()) - INTERVAL '60 minutes';

-- ---------------------------------------------------------------------
-- live.scoreboard_today
-- ---------------------------------------------------------------------
-- Today's running totals per category, from the scoreboard (live view of the
-- day; excludes the few events that land more than 30 minutes late, ADR-003).
-- Answers: "so far today, how many views, cart adds, purchases and how much
-- revenue per category?"
-- purchases_per_100_cart_adds: purchases divided by cart adds, times 100,
-- rounded to 1 decimal. Example: 12.5 means 12.5 purchases for every 100
-- items added to a cart. NULLIF stops a divide-by-zero when there are no
-- cart adds (the result is then empty rather than an error).
-- The WHERE line keeps only rows from midnight UTC today onwards (Accra is on
-- UTC, so this is the business day).
-- last_updated_at: the newest update time, a quick freshness check.
CREATE OR REPLACE VIEW live.scoreboard_today AS
SELECT
    category,
    SUM(views) AS views,
    SUM(cart_adds) AS cart_adds,
    SUM(purchases) AS purchases,
    SUM(revenue_ghs) AS revenue_ghs,
    ROUND(100.0 * SUM(purchases) / NULLIF(SUM(cart_adds), 0), 1) AS purchases_per_100_cart_adds,
    MAX(updated_at) AS last_updated_at
FROM live.scoreboard_minute
WHERE minute >= date_trunc('day', now() AT TIME ZONE 'UTC') AT TIME ZONE 'UTC'
GROUP BY category;

-- ---------------------------------------------------------------------
-- live.daily_category
-- ---------------------------------------------------------------------
-- The figure to hold against Finance: every stored event, however late it
-- arrived, by Accra business date (ADR-003).
-- Answers: "for each day and category, what is the full count?" Unlike
-- scoreboard_today, this reads live.events directly, so late arrivals are
-- included. That is why it can be slightly higher than the live scoreboard.
-- COUNT(*) FILTER (WHERE ...) counts only the rows that meet the condition,
-- so one pass over the table gives views, cart adds and purchases side by side.
-- purchases_without_price: purchases whose price was unknown (revenue NULL).
-- purchases_arrived_late: purchases not on the live scoreboard
-- (counted_live is false, so they arrived over 30 minutes late).
-- Illustrative output (shape only, not a measured result): 2026-12-19, Phones, views 900, purchases 40,
-- revenue_ghs 60000.00, purchases_arrived_late 1.
CREATE OR REPLACE VIEW live.daily_category AS
SELECT
    event_date_accra,
    category,
    COUNT(*) FILTER (WHERE event_type = 'view') AS views,
    COUNT(*) FILTER (WHERE event_type = 'cart_add') AS cart_adds,
    COUNT(*) FILTER (WHERE event_type = 'purchase') AS purchases,
    SUM(quantity) FILTER (WHERE event_type = 'purchase') AS purchase_units,
    SUM(revenue_ghs) FILTER (WHERE event_type = 'purchase') AS revenue_ghs,
    COUNT(*) FILTER (WHERE event_type = 'purchase' AND revenue_ghs IS NULL) AS purchases_without_price,
    COUNT(*) FILTER (WHERE event_type = 'purchase' AND NOT counted_live) AS purchases_arrived_late
FROM live.events
GROUP BY event_date_accra, category;

-- ---------------------------------------------------------------------
-- live.file_freshness
-- ---------------------------------------------------------------------
-- Landed-to-queryable per file: the freshness measurement (latency_report.md).
-- Answers: "after a file appeared in the landing folder, how many seconds
-- until its data could be queried?" One row per file read.
-- EXTRACT(EPOCH FROM a - b) turns the time gap (committed - landed) into
-- seconds; ::NUMERIC(10, 3) rounds it to 3 decimals.
-- "AS f" is a short nickname for live.ingested_files.
-- Illustrative output (shape only, not a measured result): file events_0001.csv, landed_to_queryable_s 4.215.
CREATE OR REPLACE VIEW live.file_freshness AS
SELECT
    f.file_name,
    f.query_id,
    f.batch_id,
    f.landed_at,
    f.committed_at,
    EXTRACT(EPOCH FROM f.committed_at - f.landed_at)::NUMERIC(10, 3) AS landed_to_queryable_s,
    f.data_rows
FROM live.ingested_files AS f;

-- ---------------------------------------------------------------------
-- live.pipeline_health
-- ---------------------------------------------------------------------
-- Answers: "is the pipeline alive and fast right now?" It always returns
-- exactly ONE row. It is shown by  .\kk.ps1 status  (first query it runs).
-- The WITH part is a CTE: a named temporary list, here "last_15_min", which
-- holds the freshness of files committed in the last 15 minutes. The
-- sub-selects below then reuse it instead of repeating the filter.
-- Columns:
--   last_commit_at            time of the most recent committed batch.
--   seconds_since_last_commit how long ago that was. A large number means the
--                             pipeline has stopped or the feed is silent.
--   files_last_15_min         how many files were loaded in the last 15 min.
--   p50_s / p95_s / max_s     median, 95th percentile and worst
--                             landed-to-queryable time, in seconds.
--                             percentile_cont(0.95) WITHIN GROUP (ORDER BY x)
--                             means: sort by x and give the value that 95% of
--                             files are at or below.
-- Illustrative output (shape only, not a measured result): seconds_since_last_commit 3, files_last_15_min 180,
-- p50_s 4.1, p95_s 7.9, max_s 12.3.
CREATE OR REPLACE VIEW live.pipeline_health AS
WITH last_15_min AS (
    SELECT landed_to_queryable_s
    FROM live.file_freshness
    WHERE committed_at >= now() - INTERVAL '15 minutes'
)
SELECT
    (SELECT MAX(committed_at) FROM live.batches) AS last_commit_at,
    EXTRACT(EPOCH FROM now() - (SELECT MAX(committed_at) FROM live.batches))::INTEGER AS seconds_since_last_commit,
    (SELECT COUNT(*) FROM last_15_min) AS files_last_15_min,
    (SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY landed_to_queryable_s) FROM last_15_min) AS p50_s,
    (SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY landed_to_queryable_s) FROM last_15_min) AS p95_s,
    (SELECT MAX(landed_to_queryable_s) FROM last_15_min) AS max_s;
