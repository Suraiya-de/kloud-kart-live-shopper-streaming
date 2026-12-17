-- Drill 2 rehearsal proof: the new scoreboard equals a fresh aggregation of the
-- stored events at the new grain, in both directions, and totals match.
SELECT 'new table totals' AS what, SUM(views) AS views, SUM(cart_adds) AS cart_adds,
       SUM(purchases) AS purchases, SUM(revenue_ghs) AS revenue_ghs
FROM live.scoreboard_5min_device
UNION ALL
SELECT 'events counted_live', COUNT(*) FILTER (WHERE event_type = 'view'),
       COUNT(*) FILTER (WHERE event_type = 'cart_add'), COUNT(*) FILTER (WHERE event_type = 'purchase'),
       COALESCE(SUM(revenue_ghs) FILTER (WHERE event_type = 'purchase'), 0)
FROM live.events WHERE counted_live;

WITH fresh AS (
    SELECT date_bin('5 minutes', event_time, TIMESTAMPTZ '2000-01-01 00:00:00+00') AS window_start,
           COALESCE(device, 'unknown') AS device, category,
           COUNT(*) FILTER (WHERE event_type = 'view') AS views,
           COUNT(*) FILTER (WHERE event_type = 'cart_add') AS cart_adds,
           COUNT(*) FILTER (WHERE event_type = 'purchase') AS purchases,
           COALESCE(SUM(revenue_ghs) FILTER (WHERE event_type = 'purchase'), 0) AS revenue_ghs
    FROM live.events WHERE counted_live GROUP BY 1, 2, 3
), board AS (
    SELECT window_start, device, category, views, cart_adds, purchases, revenue_ghs
    FROM live.scoreboard_5min_device
)
SELECT (SELECT COUNT(*) FROM (SELECT window_start, device, category, views, cart_adds, purchases, revenue_ghs FROM board EXCEPT SELECT window_start, device, category, views, cart_adds, purchases, revenue_ghs FROM fresh) a) AS board_not_in_events,
       (SELECT COUNT(*) FROM (SELECT window_start, device, category, views, cart_adds, purchases, revenue_ghs FROM fresh EXCEPT SELECT window_start, device, category, views, cart_adds, purchases, revenue_ghs FROM board) b) AS events_not_in_board;

SELECT query_id, MIN(batch_id) AS first_batch, MAX(batch_id) AS last_batch, COUNT(*) AS batches,
       MIN(started_at) AS first_started, MAX(committed_at) AS last_committed, SUM(inserted) AS inserted
FROM live.batches GROUP BY query_id ORDER BY first_started;

SELECT COUNT(*) AS files_inserted_on_two_reads
FROM (SELECT file_name FROM live.ingested_files WHERE inserted > 0 GROUP BY file_name HAVING COUNT(*) > 1) x;
