-- Landed-to-queryable for one run, per file, for latency_report.md.
-- Usage: .\kk.ps1 sql-file sql\91_latency_summary.sql -v "from='2026-12-19 21:56:00+00'" -v "to='2026-12-19 22:19:00+00'"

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
SELECT
    COUNT(*) AS files,
    ROUND(percentile_cont(0.50) WITHIN GROUP (ORDER BY landed_to_queryable_s)::NUMERIC, 2) AS p50_s,
    ROUND(percentile_cont(0.95) WITHIN GROUP (ORDER BY landed_to_queryable_s)::NUMERIC, 2) AS p95_s,
    ROUND(percentile_cont(0.99) WITHIN GROUP (ORDER BY landed_to_queryable_s)::NUMERIC, 2) AS p99_s,
    MAX(landed_to_queryable_s) AS max_s,
    COUNT(*) FILTER (WHERE landed_to_queryable_s > 30) AS files_over_30_s
FROM run_files;
