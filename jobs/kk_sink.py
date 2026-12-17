"""Writes one micro-batch to PostgreSQL in a single transaction (ADR-001, ADR-002).

Connection details come from the standard PG* environment variables, which
docker-compose.yml fills from .env; no credential ever appears in this code.
"""
from __future__ import annotations

import datetime as dt

import psycopg

# Column order of a staged line. Every value is text (or None); PostgreSQL does
# the typing, so Spark and the plain-Python loader hand over exactly the same thing.
STAGE_COLUMNS = (
    "source_file", "landed_at", "raw_line", "line_kind", "reject_reason",
    "event_id", "event_time", "event_type", "category", "session_id",
    "customer_id", "product_id", "quantity", "unit_price_ghs", "device", "city",
    "dq_flags", "source_event_type", "source_event_time", "source_category",
    "source_price", "source_currency",
)

LIVE_LAG_LIMIT_S = 1800  # ADR-003: later than this, the event is not added to the live scoreboard

_CREATE_STAGE = """
CREATE TEMP TABLE stage (
    row_id              BIGINT GENERATED ALWAYS AS IDENTITY,
    source_file         TEXT,
    landed_at           TEXT,
    raw_line            TEXT,
    line_kind           TEXT,
    reject_reason       TEXT,
    event_id            TEXT,
    event_time          TEXT,
    event_type          TEXT,
    category            TEXT,
    session_id          TEXT,
    customer_id         TEXT,
    product_id          TEXT,
    quantity            TEXT,
    unit_price_ghs      TEXT,
    device              TEXT,
    city                TEXT,
    dq_flags            TEXT,
    source_event_type   TEXT,
    source_event_time   TEXT,
    source_category     TEXT,
    source_price        TEXT,
    source_currency     TEXT
) ON COMMIT DROP
"""

# Every staged line gets exactly one outcome. A data line is a duplicate if its
# event_id is already stored (or wins earlier in this batch) with the same
# content, and a conflict if the content differs: the first version stays.
_CLASSIFY = """
CREATE TEMP TABLE outcome ON COMMIT DROP AS
WITH typed AS (
    SELECT
        s.row_id,
        s.source_file,
        s.landed_at::TIMESTAMPTZ AS landed_at,
        s.raw_line,
        md5(s.raw_line) AS line_md5,
        ROW_NUMBER() OVER (PARTITION BY s.source_file, md5(s.raw_line) ORDER BY s.row_id)::INTEGER AS line_occ,
        s.line_kind,
        s.reject_reason,
        s.event_id,
        s.event_time::TIMESTAMPTZ AS event_time,
        s.event_type,
        s.category,
        s.session_id,
        s.customer_id,
        s.product_id::INTEGER AS product_id,
        s.quantity::INTEGER AS quantity,
        s.unit_price_ghs::NUMERIC(12, 2) AS unit_price_ghs,
        s.device,
        s.city,
        COALESCE(string_to_array(NULLIF(s.dq_flags, ''), ','), '{}') AS dq_flags,
        s.source_event_type,
        s.source_event_time,
        s.source_category,
        s.source_price,
        s.source_currency
    FROM stage AS s
),
batch_winner AS (
    SELECT DISTINCT ON (event_id)
        event_id,
        row_id
    FROM typed
    WHERE line_kind = 'data'
      AND reject_reason IS NULL
    ORDER BY event_id, landed_at, source_file, row_id
)
SELECT
    t.*,
    CASE
        WHEN t.line_kind <> 'data' THEN t.line_kind
        WHEN t.reject_reason IS NOT NULL THEN 'quarantined'
        WHEN e.event_id IS NOT NULL THEN
            CASE WHEN (t.event_time, t.event_type, t.category, t.session_id, t.customer_id, t.product_id,
                       t.quantity, t.unit_price_ghs, t.device, t.city)
                      IS NOT DISTINCT FROM
                      (e.event_time, e.event_type, e.category, e.session_id, e.customer_id, e.product_id,
                       e.quantity, e.unit_price_ghs, e.device, e.city)
                 THEN 'duplicate' ELSE 'conflict' END
        WHEN w.row_id = t.row_id THEN 'inserted'
        ELSE
            CASE WHEN (t.event_time, t.event_type, t.category, t.session_id, t.customer_id, t.product_id,
                       t.quantity, t.unit_price_ghs, t.device, t.city)
                      IS NOT DISTINCT FROM
                      (wt.event_time, wt.event_type, wt.category, wt.session_id, wt.customer_id, wt.product_id,
                       wt.quantity, wt.unit_price_ghs, wt.device, wt.city)
                 THEN 'duplicate' ELSE 'conflict' END
    END AS outcome,
    EXTRACT(EPOCH FROM t.landed_at - t.event_time)::INTEGER AS arrival_lag_s
FROM typed AS t
LEFT JOIN live.events AS e
    ON e.event_id = t.event_id
   AND t.line_kind = 'data'
   AND t.reject_reason IS NULL
LEFT JOIN batch_winner AS w
    ON w.event_id = t.event_id
LEFT JOIN typed AS wt
    ON wt.row_id = w.row_id
"""

_INSERT_EVENTS = """
INSERT INTO live.events (
    event_id, event_time, event_date_accra, event_type, category, session_id,
    customer_id, product_id, quantity, unit_price_ghs, revenue_ghs, device, city,
    arrival_lag_s, counted_live, dq_flags, source_event_type, source_event_time,
    source_category, source_price, source_currency, source_file, landed_at,
    query_id, batch_id
)
SELECT
    event_id,
    event_time,
    (event_time AT TIME ZONE 'UTC')::DATE,
    event_type,
    category,
    session_id,
    customer_id,
    product_id,
    quantity,
    unit_price_ghs,
    CASE WHEN event_type = 'purchase' THEN quantity * unit_price_ghs END,
    device,
    city,
    arrival_lag_s,
    arrival_lag_s <= %(lag_limit)s,
    dq_flags,
    source_event_type,
    source_event_time,
    source_category,
    source_price,
    source_currency,
    source_file,
    landed_at,
    %(query_id)s,
    %(batch_id)s
FROM outcome
WHERE outcome = 'inserted'
ON CONFLICT (event_id) DO NOTHING
"""

# Increments come only from rows this transaction inserted, so a row the
# events table rejected can never reach the scoreboard (ADR-002).
_BUMP_SCOREBOARD = """
INSERT INTO live.scoreboard_minute (
    minute, category, views, cart_adds, purchases, purchase_units, revenue_ghs, updated_at
)
SELECT
    date_trunc('minute', event_time),
    category,
    COUNT(*) FILTER (WHERE event_type = 'view'),
    COUNT(*) FILTER (WHERE event_type = 'cart_add'),
    COUNT(*) FILTER (WHERE event_type = 'purchase'),
    COALESCE(SUM(quantity) FILTER (WHERE event_type = 'purchase'), 0),
    COALESCE(SUM(quantity * unit_price_ghs) FILTER (WHERE event_type = 'purchase'), 0),
    %(now)s
FROM outcome
WHERE outcome = 'inserted'
  AND arrival_lag_s <= %(lag_limit)s
GROUP BY date_trunc('minute', event_time), category
ON CONFLICT (minute, category) DO UPDATE SET
    views = live.scoreboard_minute.views + EXCLUDED.views,
    cart_adds = live.scoreboard_minute.cart_adds + EXCLUDED.cart_adds,
    purchases = live.scoreboard_minute.purchases + EXCLUDED.purchases,
    purchase_units = live.scoreboard_minute.purchase_units + EXCLUDED.purchase_units,
    revenue_ghs = live.scoreboard_minute.revenue_ghs + EXCLUDED.revenue_ghs,
    updated_at = EXCLUDED.updated_at
"""

_INSERT_QUARANTINE = """
INSERT INTO live.quarantine (
    source_file, line_md5, line_occ, reason, event_id, raw_line, landed_at, query_id, batch_id
)
SELECT
    source_file, line_md5, line_occ, reject_reason, event_id, raw_line, landed_at,
    %(query_id)s, %(batch_id)s
FROM outcome
WHERE outcome = 'quarantined'
ON CONFLICT (source_file, line_md5, line_occ) DO NOTHING
"""

_INSERT_CONFLICTS = """
INSERT INTO live.event_conflicts (
    source_file, line_md5, line_occ, event_id, raw_line, landed_at, query_id, batch_id
)
SELECT
    source_file, line_md5, line_occ, event_id, raw_line, landed_at, %(query_id)s, %(batch_id)s
FROM outcome
WHERE outcome = 'conflict'
ON CONFLICT (source_file, line_md5, line_occ) DO NOTHING
"""

_INSERT_FILES = """
INSERT INTO live.ingested_files (
    file_name, query_id, batch_id, landed_at, committed_at, header_lines, blank_lines,
    data_rows, inserted, duplicates, conflicts, quarantined
)
SELECT
    source_file,
    %(query_id)s,
    %(batch_id)s,
    MIN(landed_at),
    %(now)s,
    COUNT(*) FILTER (WHERE outcome = 'header'),
    COUNT(*) FILTER (WHERE outcome = 'blank'),
    COUNT(*) FILTER (WHERE line_kind = 'data'),
    COUNT(*) FILTER (WHERE outcome = 'inserted'),
    COUNT(*) FILTER (WHERE outcome = 'duplicate'),
    COUNT(*) FILTER (WHERE outcome = 'conflict'),
    COUNT(*) FILTER (WHERE outcome = 'quarantined')
FROM outcome
GROUP BY source_file
ON CONFLICT (file_name, query_id) DO NOTHING
"""

_BATCH_TOTALS = """
SELECT
    COUNT(DISTINCT source_file),
    COUNT(*) FILTER (WHERE line_kind = 'data'),
    COUNT(*) FILTER (WHERE outcome = 'inserted'),
    COUNT(*) FILTER (WHERE outcome = 'duplicate'),
    COUNT(*) FILTER (WHERE outcome = 'conflict'),
    COUNT(*) FILTER (WHERE outcome = 'quarantined')
FROM outcome
"""


def connect() -> psycopg.Connection:
    # autocommit: each conn.transaction() block below is then a real top-level
    # transaction, not a savepoint inside one left open by an earlier statement
    return psycopg.connect(application_name="kloudkart-live", autocommit=True)


def write_batch(conn: psycopg.Connection, loader: str, query_id: str, batch_id: int,
                started_at: dt.datetime, rows) -> dict:
    """Applies one batch exactly once. Returns its counts, or {"skipped": True}
    when the ledger shows this (query_id, batch_id) already committed."""
    params = {"query_id": query_id, "batch_id": batch_id, "lag_limit": LIVE_LAG_LIMIT_S}
    with conn.transaction():
        cur = conn.cursor()
        cur.execute("SET LOCAL TimeZone = 'UTC'")
        cur.execute(
            "INSERT INTO live.batches (query_id, batch_id, loader, started_at) "
            "VALUES (%(query_id)s, %(batch_id)s, %(loader)s, %(started_at)s) "
            "ON CONFLICT (query_id, batch_id) DO NOTHING",
            {**params, "loader": loader, "started_at": started_at})
        if cur.rowcount == 0:
            return {"skipped": True}

        cur.execute(_CREATE_STAGE)
        with cur.copy(f"COPY stage ({', '.join(STAGE_COLUMNS)}) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
        cur.execute(_CLASSIFY)

        cur.execute(_BATCH_TOTALS)
        files, data_rows, inserted, duplicates, conflicts, quarantined = cur.fetchone()

        cur.execute(_INSERT_EVENTS, params)
        if cur.rowcount != inserted:
            # Only possible if a second writer inserted the same ids concurrently;
            # rolling back keeps the scoreboard and events in step.
            raise RuntimeError(f"expected {inserted} new events, stored {cur.rowcount}")

        cur.execute("SELECT clock_timestamp()")
        params["now"] = cur.fetchone()[0]
        cur.execute(_BUMP_SCOREBOARD, params)
        cur.execute(_INSERT_QUARANTINE, params)
        cur.execute(_INSERT_CONFLICTS, params)
        cur.execute(_INSERT_FILES, params)
        cur.execute(
            "UPDATE live.batches SET committed_at = %(now)s, files = %(files)s, "
            "data_rows = %(data_rows)s, inserted = %(inserted)s, duplicates = %(duplicates)s, "
            "conflicts = %(conflicts)s, quarantined = %(quarantined)s "
            "WHERE query_id = %(query_id)s AND batch_id = %(batch_id)s",
            {**params, "files": files, "data_rows": data_rows, "inserted": inserted,
             "duplicates": duplicates, "conflicts": conflicts, "quarantined": quarantined})
    return {"skipped": False, "files": files, "data_rows": data_rows, "inserted": inserted,
            "duplicates": duplicates, "conflicts": conflicts, "quarantined": quarantined,
            "committed_at": params["now"].isoformat()}
