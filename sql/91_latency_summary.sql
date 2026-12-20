-- =====================================================================
-- 91_latency_summary.sql  -  how fast did files become queryable?
-- =====================================================================
-- WHAT IT IS FOR
--   Summarises "landed-to-queryable" time: the seconds between a file
--   appearing in the landing folder and its data being readable in the
--   database. This is the freshness number reported in latency_report.md.
-- WHEN IT RUNS, AND BY WHAT
--   Run by hand with a time window, and by run_all.ps1 (whole history):
--       .\kk.ps1 sql-file sql\91_latency_summary.sql -v "from='2026-12-19 21:56:00+00'" -v "to='2026-12-19 22:19:00+00'"
--   -v name=value passes a psql variable. Inside the query, a colon in front
--   of a name (written from or to) is replaced by that value before the query
--   is sent. The quotes inside the value make it a text literal.
--   run_all.ps1 passes '-infinity' and 'infinity' to mean "no limit".
-- WHAT IT PRODUCES
--   One row: file count, median (p50), p95, p99, worst, and how many files
--   took longer than 30 seconds.
-- Illustrative output (shape only, not a measured result): files 240, p50_s 4.10, p95_s 7.90, p99_s 9.50,
--   max_s 12.300, files_over_30_s 0.
-- How to read it: p95_s = 7.90 means 95% of files were queryable within 7.9 s.
--   files_over_30_s should be 0 if the 30-second promise was kept.
--
-- Landed-to-queryable for one run, per file, for latency_report.md.
-- Usage: .\kk.ps1 sql-file sql\91_latency_summary.sql -v "from='2026-12-19 21:56:00+00'" -v "to='2026-12-19 22:19:00+00'"

-- Step 1, the CTE "run_files" (a named temporary result used below):
-- one row per file that landed inside the window. DISTINCT ON (file_name)
-- with ORDER BY file_name, committed_at keeps only the first (earliest) read
-- of each file, so a file read twice is not counted twice.
-- ::TIMESTAMPTZ converts the supplied text into a date-and-time value.
WITH run_files AS (
    SELECT DISTINCT ON (file_name)
        file_name,
        landed_at,
        committed_at,
        landed_to_queryable_s
    FROM live.file_freshness
    WHERE landed_at >= :from::TIMESTAMPTZ
      AND landed_at < :to::TIMESTAMPTZ
    ORDER BY file_name, committed_at
)
-- Step 2: summarise those files.
-- percentile_cont(0.95) WITHIN GROUP (ORDER BY x) sorts the values and gives
-- the one that 95% of files are at or below (0.50 is the median, 0.99 the
-- 99th percentile). ROUND(..., 2) keeps 2 decimals; ::NUMERIC is needed
-- because ROUND does not accept the decimal type percentile_cont returns.
-- COUNT(*) FILTER (WHERE ...) counts only the files slower than 30 seconds.
SELECT
    COUNT(*) AS files,
    ROUND(percentile_cont(0.50) WITHIN GROUP (ORDER BY landed_to_queryable_s)::NUMERIC, 2) AS p50_s,
    ROUND(percentile_cont(0.95) WITHIN GROUP (ORDER BY landed_to_queryable_s)::NUMERIC, 2) AS p95_s,
    ROUND(percentile_cont(0.99) WITHIN GROUP (ORDER BY landed_to_queryable_s)::NUMERIC, 2) AS p99_s,
    MAX(landed_to_queryable_s) AS max_s,
    COUNT(*) FILTER (WHERE landed_to_queryable_s > 30) AS files_over_30_s
FROM run_files;
