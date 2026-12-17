-- What the analyst queries. Views only: nothing here stores data.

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

-- Today's running totals per category, from the scoreboard (live view of the
-- day; excludes the few events that land more than 30 minutes late, ADR-003).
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

-- The figure to hold against Finance: every stored event, however late it
-- arrived, by Accra business date (ADR-003).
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

-- Landed-to-queryable per file: the freshness measurement (latency_report.md).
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
