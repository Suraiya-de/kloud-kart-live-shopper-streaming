-- Drill 2 rehearsal: fill the new scoreboard from every stored event, at the new grain.
-- Run while the job is stopped (runbook section 7, step 5).
BEGIN;
LOCK TABLE live.scoreboard_5min_device IN ACCESS EXCLUSIVE MODE;
LOCK TABLE live.events IN SHARE MODE;
DELETE FROM live.scoreboard_5min_device;
INSERT INTO live.scoreboard_5min_device (
    window_start, device, category, views, cart_adds, purchases, purchase_units, revenue_ghs, updated_at
)
SELECT
    date_bin('5 minutes', event_time, TIMESTAMPTZ '2000-01-01 00:00:00+00'),
    COALESCE(device, 'unknown'),
    category,
    COUNT(*) FILTER (WHERE event_type = 'view'),
    COUNT(*) FILTER (WHERE event_type = 'cart_add'),
    COUNT(*) FILTER (WHERE event_type = 'purchase'),
    COALESCE(SUM(quantity) FILTER (WHERE event_type = 'purchase'), 0),
    COALESCE(SUM(revenue_ghs) FILTER (WHERE event_type = 'purchase'), 0),
    clock_timestamp()
FROM live.events
WHERE counted_live
GROUP BY 1, 2, 3;
COMMIT;
