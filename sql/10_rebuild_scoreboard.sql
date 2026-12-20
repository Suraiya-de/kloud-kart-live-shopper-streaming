-- =====================================================================
-- 10_rebuild_scoreboard.sql  -  recompute the live scoreboard from scratch
-- =====================================================================
-- WHAT IT IS FOR
--   The scoreboard (live.scoreboard_minute) is only a summary of live.events.
--   This script throws the summary away and recalculates it from the stored
--   events, so it is always exactly right.
-- WHEN IT RUNS, AND BY WHAT
--   Run by hand:  .\kk.ps1 rebuild-scoreboard
--   Not run by db-init (that only runs the 0*.sql files).
-- WHAT IT PRODUCES
--   live.scoreboard_minute is emptied and refilled: one row per minute and
--   category, counting only events with counted_live = true.
--
-- Rebuilds live.scoreboard_minute from live.events: the scoreboard is a pure
-- function of the stored events (counted_live rows only, ADR-003), so this
-- always restores it exactly. Used after a scoreboard change (runbook, Drill 2)
-- or if the scoreboard is ever suspected. Not part of db-init.
--
-- Safe while the job runs: the lock makes the next batch wait until the
-- rebuilt table is committed, so no batch can increment a half-built table.

-- BEGIN starts a transaction: everything until COMMIT happens together or
-- not at all. Nobody else ever sees the table half-rebuilt.
BEGIN;

-- Locks. ACCESS EXCLUSIVE on the scoreboard means nobody else can read or
-- write it until we COMMIT. SHARE MODE on live.events lets others read events
-- but blocks anyone adding events, so the source cannot change while we
-- count. A streaming batch that arrives meanwhile simply waits.
LOCK TABLE live.scoreboard_minute IN ACCESS EXCLUSIVE MODE;
LOCK TABLE live.events IN SHARE MODE;

-- Empty the scoreboard (no WHERE, so every row goes).
DELETE FROM live.scoreboard_minute;

-- Refill it. INSERT ... SELECT adds rows produced by a query.
-- Column by column, the SELECT does this:
--   1. minute: the event time cut down to the start of its minute (in UTC).
--      The AT TIME ZONE pair is only there to do the cut in UTC and give
--      back a normal timestamp with time zone.
--   2. category.
--   3-5. views, cart_adds, purchases: COUNT(*) FILTER (WHERE ...) counts
--      only the rows of that event type.
--   6. purchase_units: total quantity bought. SUM over no rows is NULL, so
--      COALESCE(..., 0) swaps NULL for 0 (COALESCE = first non-empty value).
--   7. revenue_ghs: total revenue, with the same COALESCE.
--   8. updated_at: the current time.
-- WHERE counted_live keeps only events that arrived on time, matching what
-- the live pipeline adds. GROUP BY 1, 2 means "one output row per minute
-- and category" (1 and 2 are the positions of the first two SELECT columns).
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

-- COMMIT saves everything and releases the locks.
COMMIT;
