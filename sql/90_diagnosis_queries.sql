-- Detection queries behind data_findings.md, run against the live tables after
-- a feed has been loaded:  .\kk.ps1 sql-file sql\90_diagnosis_queries.sql
-- The file-level checks (headers, field counts, repeats) are in
-- jobs/profile_feed.py, which reads the files without the pipeline.

\echo 'F-01/F-02: what happened to every data line (reconciles top to bottom)'
SELECT
    SUM(data_rows) AS data_rows,
    SUM(inserted) AS inserted,
    SUM(duplicates) AS duplicates,
    SUM(conflicts) AS conflicts,
    SUM(quarantined) AS quarantined,
    SUM(data_rows) - SUM(inserted) - SUM(duplicates) - SUM(conflicts) - SUM(quarantined) AS unexplained,
    SUM(header_lines) AS header_lines,
    COUNT(*) FILTER (WHERE header_lines = 0) AS files_without_header,
    COUNT(*) AS files
FROM (
    SELECT DISTINCT ON (file_name)
        file_name, data_rows, inserted, duplicates, conflicts, quarantined, header_lines
    FROM live.ingested_files
    ORDER BY file_name, committed_at
) AS first_read;

\echo 'F-01: files that are pure re-sends (nothing new in them)'
SELECT
    COUNT(*) AS resent_files,
    SUM(duplicates) AS rows_in_them
FROM live.ingested_files
WHERE inserted = 0
  AND data_rows > 0
  AND duplicates >= data_rows - quarantined;

\echo 'F-04: rejected rows by reason'
SELECT
    reason,
    COUNT(*) AS rows,
    COUNT(DISTINCT md5(raw_line)) AS distinct_lines
FROM live.quarantine
GROUP BY reason
ORDER BY rows DESC;

\echo 'F-02: same id, different content (first version kept)'
SELECT
    COUNT(*) AS conflicting_rows,
    COUNT(DISTINCT c.event_id) AS ids,
    COUNT(*) FILTER (WHERE e.event_type = 'purchase') AS where_stored_is_purchase
FROM live.event_conflicts AS c
JOIN live.events AS e
    ON e.event_id = c.event_id;

\echo 'F-05..F-12: repairs and flags on stored events'
SELECT
    flag,
    COUNT(*) AS events,
    COUNT(*) FILTER (WHERE event_type = 'purchase') AS purchases
FROM live.events, unnest(dq_flags) AS flag
GROUP BY flag
ORDER BY events DESC;

\echo 'F-05: event type spellings folded into three'
SELECT
    event_type,
    source_event_type,
    COUNT(*) AS events
FROM live.events
GROUP BY event_type, source_event_type
ORDER BY event_type, events DESC;

\echo 'F-07: purchases whose revenue is unknown'
SELECT
    COALESCE(source_price, '<empty>') AS source_price,
    COUNT(*) AS purchases
FROM live.events
WHERE event_type = 'purchase'
  AND unit_price_ghs IS NULL
GROUP BY source_price;

\echo 'F-10: product ids outside the catalogue (seen fewer than 20 times, all 5xxxx)'
WITH product_use AS (
    SELECT product_id, COUNT(*) AS n
    FROM live.events
    WHERE product_id IS NOT NULL
    GROUP BY product_id
)
SELECT
    COUNT(*) FILTER (WHERE n >= 20) AS catalogue_products,
    COUNT(*) FILTER (WHERE n < 20) AS rare_ids,
    SUM(n) FILTER (WHERE n < 20) AS events_with_rare_ids,
    MIN(product_id) FILTER (WHERE n < 20) AS lowest_rare_id
FROM product_use;

\echo 'F-08: arrival delay (landing minus event time)'
SELECT
    CASE
        WHEN arrival_lag_s < 60 THEN '1: under 1 min'
        WHEN arrival_lag_s <= 1800 THEN '2: 1-30 min'
        WHEN arrival_lag_s <= 7200 THEN '3: 30 min-2 h'
        ELSE '4: over 2 h'
    END AS band,
    COUNT(*) AS events,
    COUNT(*) FILTER (WHERE event_type = 'purchase') AS purchases,
    COUNT(*) FILTER (WHERE event_date_accra < (landed_at AT TIME ZONE 'UTC')::DATE) AS dated_previous_day
FROM live.events
GROUP BY 1
ORDER BY 1;

\echo 'Looked wrong, is not: guests, foreign city, quoted comma'
SELECT
    COUNT(*) AS events,
    COUNT(*) FILTER (WHERE customer_id IS NULL) AS without_customer_id,
    COUNT(*) FILTER (WHERE customer_id IS NULL AND event_type = 'purchase') AS guest_purchases,
    COUNT(*) FILTER (WHERE city = 'Lagos') AS lagos,
    COUNT(*) FILTER (WHERE 'city_trimmed' = ANY (dq_flags)) AS city_with_region
FROM live.events;
