-- =====================================================================
-- 92_impact_if_uncaught.sql  -  what the mistakes would have cost
-- =====================================================================
-- WHAT IT IS FOR
--   For each finding in data_findings.md, shows how wrong the purchases or
--   revenue figures would be if the pipeline had NOT handled it. Each query
--   compares the handled (correct) number with the naive (wrong) one.
-- WHEN IT RUNS, AND BY WHAT
--   Run by hand after a feed has been loaded:
--       .\kk.ps1 sql-file sql\92_impact_if_uncaught.sql
--   It changes nothing: every statement is a SELECT.
-- WHAT IT PRODUCES
--   One small result table per query, each with a heading line.
-- WHERE THE "NAIVE" NUMBERS COME FROM
--   The original text from the file is kept in the source_* columns of
--   live.events, and rejected lines are kept raw in live.quarantine, so we can
--   recompute what a careless reader would have got.
-- \echo 'text' is a psql command that prints the text as a heading.
--
-- What each finding would do to purchases and revenue if the pipeline had not
-- handled it. Every figure compares the handled value with the naive one,
-- computed from the stored source_* columns and quarantined raw lines.
--   .\kk.ps1 sql-file sql\92_impact_if_uncaught.sql
-- =====================================================================

-- ---------------------------------------------------------------------
-- Query 1: the handled figures (the baseline to compare against)
-- ---------------------------------------------------------------------
-- Question: "what are the real purchases, units and revenue we store?"
-- Illustrative output (shape only, not a measured result): purchases 873, units 1100, revenue_ghs 1890000.00,
-- purchases_without_price 7.
\echo 'Stored purchases and revenue (the handled figures)'
SELECT
    COUNT(*) AS purchases,
    SUM(quantity) AS units,
    SUM(revenue_ghs) AS revenue_ghs,
    COUNT(*) FILTER (WHERE revenue_ghs IS NULL) AS purchases_without_price
FROM live.events
WHERE event_type = 'purchase';

-- ---------------------------------------------------------------------
-- Query 2 (F-05): purchases hidden by spelling
-- ---------------------------------------------------------------------
-- Question: "how many purchases would a report see if it matched the word
-- 'purchase' exactly, or ignoring upper/lower case?"
-- source_event_type is the original spelling. lower(x) makes text lower case.
-- exact_share_pct = share found by exact matching, as a percentage
-- (the 100.0 forces decimal arithmetic instead of whole-number division).
-- Illustrative output (shape only, not a measured result): exact_purchase 458, any_case_purchase 747,
-- all_purchase_spellings 873, exact_share_pct 52.5.
\echo 'F-05: purchases a report would see matching the spelling exactly, or ignoring case'
SELECT
    COUNT(*) FILTER (WHERE source_event_type = 'purchase') AS exact_purchase,
    COUNT(*) FILTER (WHERE lower(source_event_type) = 'purchase') AS any_case_purchase,
    COUNT(*) AS all_purchase_spellings,
    ROUND(100.0 * COUNT(*) FILTER (WHERE source_event_type = 'purchase') / COUNT(*), 1) AS exact_share_pct
FROM live.events
WHERE event_type = 'purchase';

-- ---------------------------------------------------------------------
-- Query 3 (F-06): prices in pesewas
-- ---------------------------------------------------------------------
-- Context: some prices are in pesewas (currency code GHp; 100 pesewas = 1
-- cedi) but a careless reader would treat them as cedis, making them 100x
-- too big.
-- Question: "how much revenue would be overstated?"
--   revenue_ghs_converted  our stored revenue (already divided by 100).
--   revenue_if_read_as_cedis  quantity x the original price, taken as cedis.
--   overstatement_ghs  the difference: the error we avoided.
-- source_price is text, so source_price::NUMERIC converts it to a number.
-- The WHERE line "source_price ~ '^[0-9]+(\.[0-9]+)?$'" uses a regular
-- expression (a text pattern; ~ means "matches"): only digits, with an
-- optional decimal part. It stops text such as 'N/A' causing a conversion
-- error.
\echo 'F-06: revenue if pesewas were read as cedis'
SELECT
    COUNT(*) AS purchases_in_pesewas,
    SUM(revenue_ghs) AS revenue_ghs_converted,
    SUM(quantity * source_price::NUMERIC) AS revenue_if_read_as_cedis,
    SUM(quantity * source_price::NUMERIC) - SUM(revenue_ghs) AS overstatement_ghs
FROM live.events
WHERE event_type = 'purchase'
  AND source_currency = 'GHp'
  AND source_price ~ '^[0-9]+(\.[0-9]+)?$';

-- ---------------------------------------------------------------------
-- Query 4 (F-07): invented revenue from placeholder prices
-- ---------------------------------------------------------------------
-- Context: prices like 'GHS 240.00' or '1,240.00' are placeholders, not real
-- prices. A parser that "cleans" the text (removes 'GHS ' and commas) would
-- invent revenue from them. We store NULL (unknown) instead.
-- Question: "how much revenue would a cleaning parser have made up?"
-- regexp_replace(text, pattern, '') deletes the part that matches the
-- pattern; replace(text, ',', '') deletes commas.
-- The first WHERE pattern matches a price with optional 'GHS ' and exactly
-- two decimals; the second (!~ means "does NOT match") excludes plain
-- numbers, which are trusted and not placeholders.
\echo 'F-07: revenue a text-cleaning parser would have invented from placeholder prices'
SELECT
    COUNT(*) AS purchases_with_placeholder_price,
    SUM(quantity * replace(regexp_replace(source_price, '^GHS\s*', ''), ',', '')::NUMERIC) AS invented_revenue_ghs
FROM live.events
WHERE event_type = 'purchase'
  AND source_price ~ '^(GHS\s*)?[0-9,]+\.[0-9]{2}$'
  AND source_price !~ '^[0-9]+(\.[0-9]+)?$';

-- ---------------------------------------------------------------------
-- Query 5 (F-04): purchase lines with zero or negative quantity
-- ---------------------------------------------------------------------
-- Context: these rows were rejected (quarantined with reason 'bad_quantity').
-- A report that kept them would subtract units and revenue from real sales.
-- Question: "how many such purchase lines are there, and what would they
-- have done to units and revenue?"
-- Step 1, the CTE "rejected": split_part(raw_line, ',', n) picks the nth
-- comma-separated field of the raw line, here the 7th (event type),
-- 8th (quantity) and 9th (price). Field positions follow the feed's column
-- order, so this relies on that order staying the same.
-- Step 2: keep lines whose event type, with every non-letter removed
-- ('[^A-Za-z]' with the 'g' flag = all matches), is purchase or checkout,
-- and whose quantity looks like a whole number (optionally negative).
-- The revenue sum only uses lines whose price is a plain number.
-- Illustrative output (shape only, not a measured result): purchase_lines 14, units -19,
-- revenue_effect_ghs -54135.00.
\echo 'F-04: rejected purchase lines with zero or negative quantity, and the revenue they would subtract'
WITH rejected AS (
    SELECT
        split_part(raw_line, ',', 7) AS event_type_text,
        split_part(raw_line, ',', 8) AS quantity_text,
        split_part(raw_line, ',', 9) AS price_text
    FROM live.quarantine
    WHERE reason = 'bad_quantity'
)
SELECT
    COUNT(*) AS purchase_lines,
    SUM(quantity_text::INTEGER) AS units,
    SUM(quantity_text::INTEGER * price_text::NUMERIC) FILTER (WHERE price_text ~ '^[0-9]+(\.[0-9]+)?$') AS revenue_effect_ghs
FROM rejected
WHERE lower(regexp_replace(event_type_text, '[^A-Za-z]', '', 'g')) IN ('purchase', 'checkout')
  AND quantity_text ~ '^-?[0-9]+$';

-- ---------------------------------------------------------------------
-- Query 6 (F-11): extra categories from spelling differences
-- ---------------------------------------------------------------------
-- Question: "how many category spellings are in the files, compared with the
-- real categories?" A report grouping by the raw text would show one row
-- for every spelling instead of one per real category.
-- COUNT(DISTINCT x) counts the different values of x.
-- Illustrative output (shape only, not a measured result): spellings_seen 9, real_categories 4,
-- events_in_wrong_spelling 157.
\echo 'F-11: extra scoreboard categories a case-sensitive group-by would create'
SELECT
    COUNT(DISTINCT source_category) AS spellings_seen,
    COUNT(DISTINCT category) AS real_categories,
    COUNT(*) FILTER (WHERE 'category_respelled' = ANY (dq_flags)) AS events_in_wrong_spelling
FROM live.events;

-- ---------------------------------------------------------------------
-- Query 7 (F-08): purchases missing from the live scoreboard
-- ---------------------------------------------------------------------
-- Question: "how many purchases arrived over 30 minutes late (so are not on
-- the live scoreboard), how many were dated the day before their file
-- landed, and how much revenue is that?"
-- NOT counted_live means "arrived more than 30 minutes late". They ARE in
-- the daily totals (live.daily_category), just not on the live scoreboard.
-- Illustrative output (shape only, not a measured result): purchases_not_on_live_scoreboard 3,
-- purchases_dated_previous_day 1, their_revenue_ghs 4988.00.
\echo 'F-08: purchases the live scoreboard does not show (arrived over 30 minutes late), and those dated the day before they landed'
SELECT
    COUNT(*) FILTER (WHERE NOT counted_live) AS purchases_not_on_live_scoreboard,
    COUNT(*) FILTER (WHERE event_date_accra < (landed_at AT TIME ZONE 'UTC')::DATE) AS purchases_dated_previous_day,
    SUM(revenue_ghs) FILTER (WHERE NOT counted_live) AS their_revenue_ghs
FROM live.events
WHERE event_type = 'purchase';
