-- =====================================================================
-- 90_diagnosis_queries.sql  -  the evidence behind data_findings.md
-- =====================================================================
-- WHAT IT IS FOR
--   A set of read-only queries. Each one measures one problem found in the
--   feed (F-01, F-02 ... are the finding numbers in data_findings.md), so
--   the numbers quoted in the findings can be reproduced.
-- WHEN IT RUNS, AND BY WHAT
--   Run by hand after a feed has been loaded:
--       .\kk.ps1 sql-file sql\90_diagnosis_queries.sql
--   It changes nothing: every statement is a SELECT.
-- WHAT IT PRODUCES
--   One small result table per query, each preceded by a title line.
-- READING THE OUTPUT
--   \echo 'text' is a psql command (not SQL). It simply prints the text, so
--   each result table has a heading above it.
--
-- Detection queries behind data_findings.md, run against the live tables after
-- a feed has been loaded:  .\kk.ps1 sql-file sql\90_diagnosis_queries.sql
-- The file-level checks (headers, field counts, repeats) are in
-- jobs/profile_feed.py, which reads the files without the pipeline.
-- =====================================================================

-- ---------------------------------------------------------------------
-- Query 1 (F-01/F-02): did every data line get an outcome?
-- ---------------------------------------------------------------------
-- Question: "of all the data lines read, how many were stored, ignored as
-- duplicates, flagged as conflicts or rejected? Is anything unexplained?"
-- How to read it: "unexplained" must be 0. It is data_rows minus the four
-- outcomes. Anything else would mean a row went missing.
-- Illustrative output (shape only, not a measured result): data_rows 31500, inserted 29900, duplicates 1400,
-- conflicts 100, quarantined 100, unexplained 0.
-- Technique: DISTINCT ON (file_name) keeps only ONE row per file, the first
-- one in the ORDER BY. Ordering by committed_at keeps the EARLIEST read of
-- each file, so a file that was read again is not counted twice.
-- The inner query is in brackets with a name (first_read) and is then
-- summed by the outer query. FILTER (WHERE ...) counts only the rows that
-- meet the condition: here, files that had no header line.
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

-- ---------------------------------------------------------------------
-- Query 2 (F-01): files that were pure re-sends
-- ---------------------------------------------------------------------
-- Question: "how many files added nothing new because every row in them was
-- already stored?" This is what the outage re-upload looks like.
-- The WHERE lines: nothing inserted, the file had data, and every row that
-- was not quarantined counted as a duplicate.
-- Illustrative output (shape only, not a measured result): resent_files 199, rows_in_them 15899.
\echo 'F-01: files that are pure re-sends (nothing new in them)'
SELECT
    COUNT(*) AS resent_files,
    SUM(duplicates) AS rows_in_them
FROM live.ingested_files
WHERE inserted = 0
  AND data_rows > 0
  AND duplicates >= data_rows - quarantined;

-- ---------------------------------------------------------------------
-- Query 3 (F-04): why rows were rejected
-- ---------------------------------------------------------------------
-- Question: "for each rejection reason, how many rows, and how many
-- different lines?" (the same bad line can appear in several files).
-- md5(raw_line) is a fingerprint of the text; DISTINCT counts each
-- different fingerprint once. ORDER BY rows DESC puts the biggest first.
-- Illustrative output (shape only, not a measured result): reason 'bad_quantity', rows 175, distinct_lines 170.
\echo 'F-04: rejected rows by reason'
SELECT
    reason,
    COUNT(*) AS rows,
    COUNT(DISTINCT md5(raw_line)) AS distinct_lines
FROM live.quarantine
GROUP BY reason
ORDER BY rows DESC;

-- ---------------------------------------------------------------------
-- Query 4 (F-02): an old id came back with different content
-- ---------------------------------------------------------------------
-- Question: "how many rows reused an event id that was already stored but
-- with different content, and were the stored originals purchases?"
-- JOIN ... ON links each conflict row to the stored event with the same
-- event_id, so we can look at the stored event's type.
-- Illustrative output (shape only, not a measured result): conflicting_rows 100, ids 100, where_stored_is_purchase 1.
\echo 'F-02: same id, different content (first version kept)'
SELECT
    COUNT(*) AS conflicting_rows,
    COUNT(DISTINCT c.event_id) AS ids,
    COUNT(*) FILTER (WHERE e.event_type = 'purchase') AS where_stored_is_purchase
FROM live.event_conflicts AS c
JOIN live.events AS e
    ON e.event_id = c.event_id;

-- ---------------------------------------------------------------------
-- Query 5 (F-05..F-12): which repairs were made, and how often
-- ---------------------------------------------------------------------
-- Question: "how many stored events carry each data-quality flag?"
-- dq_flags is a list (array) per event. unnest(dq_flags) turns each list
-- into one row per flag, so we can group by flag. The comma after
-- live.events joins each event to its own flags.
-- Illustrative output (shape only, not a measured result): flag 'price_in_pesewas', events 364, purchases 12.
\echo 'F-05..F-12: repairs and flags on stored events'
SELECT
    flag,
    COUNT(*) AS events,
    COUNT(*) FILTER (WHERE event_type = 'purchase') AS purchases
FROM live.events, unnest(dq_flags) AS flag
GROUP BY flag
ORDER BY events DESC;

-- ---------------------------------------------------------------------
-- Query 6 (F-05): messy event-type spellings
-- ---------------------------------------------------------------------
-- Question: "which original spellings were folded into each clean type?"
-- Compares the clean event_type with the original source_event_type.
-- Illustrative output (shape only, not a measured result): purchase / PURCHASE / 153, purchase / checkout / 131.
\echo 'F-05: event type spellings folded into three'
SELECT
    event_type,
    source_event_type,
    COUNT(*) AS events
FROM live.events
GROUP BY event_type, source_event_type
ORDER BY event_type, events DESC;

-- ---------------------------------------------------------------------
-- Query 7 (F-07): purchases with unknown revenue
-- ---------------------------------------------------------------------
-- Question: "for purchases with no usable price, what did the price field
-- actually say?"
-- COALESCE(x, '<empty>') shows the text <empty> when the value is NULL.
-- Illustrative output (shape only, not a measured result): source_price 'N/A', purchases 3.
\echo 'F-07: purchases whose revenue is unknown'
SELECT
    COALESCE(source_price, '<empty>') AS source_price,
    COUNT(*) AS purchases
FROM live.events
WHERE event_type = 'purchase'
  AND unit_price_ghs IS NULL
GROUP BY source_price;

-- ---------------------------------------------------------------------
-- Query 8 (F-10): product ids that are not in the catalogue
-- ---------------------------------------------------------------------
-- Question: "how many products are real catalogue items, and how many ids
-- were seen only a handful of times (probably invalid)?"
-- The WITH part is a CTE: a named temporary result (product_use) holding
-- how many times each product_id appears. The main query then splits it:
-- ids seen 20 times or more are the catalogue, fewer than 20 are "rare".
-- Illustrative output (shape only, not a measured result): catalogue_products 50, rare_ids 95,
-- events_with_rare_ids 97, lowest_rare_id 50016.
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

-- ---------------------------------------------------------------------
-- Query 9 (F-08): how late do events arrive?
-- ---------------------------------------------------------------------
-- Question: "how many events fall into each arrival-delay band, and how
-- many were dated the day before their file landed?"
-- CASE ... WHEN ... THEN is an if / else-if list. The band labels start
-- with 1:, 2: ... only so that ORDER BY 1 sorts them in the right order.
-- GROUP BY 1 means "group by the first column (band)".
-- dated_previous_day: the event's business date is earlier than the date
-- its file landed (UTC), for example an event at 23:58 in a file landing
-- at 00:10. ::DATE turns a timestamp into a plain date.
-- Illustrative output (shape only, not a measured result): band '2: 1-30 min', events 1048, purchases 30.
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

-- ---------------------------------------------------------------------
-- Query 10: things that look wrong but are fine
-- ---------------------------------------------------------------------
-- Question: "how common are guest shoppers, Lagos orders and city names
-- with a region attached?" These are expected and are NOT errors.
--   without_customer_id: guests (no customer id). IS NULL tests for empty.
--   guest_purchases: guests who bought something.
--   lagos: orders from a foreign city (a real Nigerian city, kept).
--   city_with_region: events where the city text had a region trimmed off;
--   'city_trimmed' = ANY (dq_flags) means "that flag is in the list".
\echo 'Looked wrong, is not: guests, foreign city, quoted comma'
SELECT
    COUNT(*) AS events,
    COUNT(*) FILTER (WHERE customer_id IS NULL) AS without_customer_id,
    COUNT(*) FILTER (WHERE customer_id IS NULL AND event_type = 'purchase') AS guest_purchases,
    COUNT(*) FILTER (WHERE city = 'Lagos') AS lagos,
    COUNT(*) FILTER (WHERE 'city_trimmed' = ANY (dq_flags)) AS city_with_region
FROM live.events;
