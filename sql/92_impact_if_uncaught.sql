-- What each finding would do to purchases and revenue if the pipeline had not
-- handled it. Every figure compares the handled value with the naive one,
-- computed from the stored source_* columns and quarantined raw lines.
--   .\kk.ps1 sql-file sql\92_impact_if_uncaught.sql

\echo 'Stored purchases and revenue (the handled figures)'
SELECT
    COUNT(*) AS purchases,
    SUM(quantity) AS units,
    SUM(revenue_ghs) AS revenue_ghs,
    COUNT(*) FILTER (WHERE revenue_ghs IS NULL) AS purchases_without_price
FROM live.events
WHERE event_type = 'purchase';

\echo 'F-05: purchases a report would see matching the spelling exactly, or ignoring case'
SELECT
    COUNT(*) FILTER (WHERE source_event_type = 'purchase') AS exact_purchase,
    COUNT(*) FILTER (WHERE lower(source_event_type) = 'purchase') AS any_case_purchase,
    COUNT(*) AS all_purchase_spellings,
    ROUND(100.0 * COUNT(*) FILTER (WHERE source_event_type = 'purchase') / COUNT(*), 1) AS exact_share_pct
FROM live.events
WHERE event_type = 'purchase';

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

\echo 'F-07: revenue a text-cleaning parser would have invented from placeholder prices'
SELECT
    COUNT(*) AS purchases_with_placeholder_price,
    SUM(quantity * replace(regexp_replace(source_price, '^GHS\s*', ''), ',', '')::NUMERIC) AS invented_revenue_ghs
FROM live.events
WHERE event_type = 'purchase'
  AND source_price ~ '^(GHS\s*)?[0-9,]+\.[0-9]{2}$'
  AND source_price !~ '^[0-9]+(\.[0-9]+)?$';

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

\echo 'F-11: extra scoreboard categories a case-sensitive group-by would create'
SELECT
    COUNT(DISTINCT source_category) AS spellings_seen,
    COUNT(DISTINCT category) AS real_categories,
    COUNT(*) FILTER (WHERE 'category_respelled' = ANY (dq_flags)) AS events_in_wrong_spelling
FROM live.events;

\echo 'F-08: purchases the live scoreboard does not show (arrived over 30 minutes late), and those dated the day before they landed'
SELECT
    COUNT(*) FILTER (WHERE NOT counted_live) AS purchases_not_on_live_scoreboard,
    COUNT(*) FILTER (WHERE event_date_accra < (landed_at AT TIME ZONE 'UTC')::DATE) AS purchases_dated_previous_day,
    SUM(revenue_ghs) FILTER (WHERE NOT counted_live) AS their_revenue_ghs
FROM live.events
WHERE event_type = 'purchase';
