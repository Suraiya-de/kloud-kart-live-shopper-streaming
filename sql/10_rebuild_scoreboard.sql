-- Rebuilds live.scoreboard_minute from live.events: the scoreboard is a pure
-- function of the stored events (counted_live rows only, ADR-003), so this
-- always restores it exactly. Used after a scoreboard change (runbook, Drill 2)
-- or if the scoreboard is ever suspected. Not part of db-init.
--
-- Safe while the job runs: the lock makes the next batch wait until the
-- rebuilt table is committed, so no batch can increment a half-built table.

BEGIN;

LOCK TABLE live.scoreboard_minute IN ACCESS EXCLUSIVE MODE;
LOCK TABLE live.events IN SHARE MODE;

DELETE FROM live.scoreboard_minute;

INSERT INTO live.scoreboard_minute (
    minute, category, views, cart_adds, purchases, purchase_units, revenue_ghs, updated_at
)
SELECT
    date_trunc('minute', event_time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC',
    category,
    COUNT(*) FILTER (WHERE event_type = 'view'),
    COUNT(*) FILTER (WHERE event_type = 'cart_add'),
    COUNT(*) FILTER (WHERE event_type = 'purchase'),
    COALESCE(SUM(quantity) FILTER (WHERE event_type = 'purchase'), 0),
    COALESCE(SUM(revenue_ghs) FILTER (WHERE event_type = 'purchase'), 0),
    clock_timestamp()
FROM live.events
WHERE counted_live
GROUP BY 1, 2;

COMMIT;
