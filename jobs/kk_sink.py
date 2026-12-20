"""Writes one micro-batch to PostgreSQL in a single transaction (ADR-001, ADR-002).

Where it sits in the pipeline:
    parsed rows (kk_parse.py or kk_rules.py) -> THIS FILE -> PostgreSQL tables
    in the "live" schema (events, scoreboard_minute, quarantine, ...).

Who calls it: stream_events.py (the Spark job) and poll_loader.py (the plain
Python loader). Both call connect() once and then write_batch() for each batch.

The big idea: a batch is applied exactly once, all or nothing. Everything runs
inside one database transaction. A transaction is a group of changes that
PostgreSQL either keeps together (commit) or throws away together (rollback).
A ledger table (live.batches) remembers which (query_id, batch_id) pairs have
been committed, so Spark replaying a batch after a crash does no harm.

Connection details come from the standard PG* environment variables, which
docker-compose.yml fills from .env; no credential ever appears in this code.

SQL notes for the reader (the SQL itself lives in the strings below; the
comments above each string explain it in plain words):
  - Temp table: a table that exists only for this connection and, here, only
    until the transaction ends (ON COMMIT DROP). It is scratch space.
  - ON CONFLICT ... DO NOTHING: "if a row with this key already exists, skip
    this row quietly instead of failing". This is what makes retries safe.
  - ON CONFLICT ... DO UPDATE: "if the key exists, update that row instead".
  - %(name)s: a named placeholder. psycopg fills it in safely from a dict, so
    values are never glued into the SQL text by hand.
"""
from __future__ import annotations

import datetime as dt

import psycopg

# Column order of a staged line. Every value is text (or None); PostgreSQL does
# the typing, so Spark and the plain-Python loader hand over exactly the same thing.
# (A tuple is a fixed list. The 22 names match the output of kk_parse.parse().)
STAGE_COLUMNS = (
    "source_file", "landed_at", "raw_line", "line_kind", "reject_reason",
    "event_id", "event_time", "event_type", "category", "session_id",
    "customer_id", "product_id", "quantity", "unit_price_ghs", "device", "city",
    "dq_flags", "source_event_type", "source_event_time", "source_category",
    "source_price", "source_currency",
)

LIVE_LAG_LIMIT_S = 1800  # ADR-003: later than this, the event is not added to the live scoreboard

# SQL step 1: make an empty scratch table called "stage" with one text column
# for each staged value, plus row_id, a number PostgreSQL assigns in arrival
# order (GENERATED ALWAYS AS IDENTITY). ON COMMIT DROP deletes it when the
# transaction ends. write_batch() then fills it with the batch's rows.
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
#
# SQL step 2: build a scratch table "outcome" from "stage" in three parts.
#   typed        - turns the text columns into real types (timestamps, numbers),
#                  works out md5 of each raw line, and line_occ, which counts
#                  how many times the identical line has appeared in the same
#                  file (ROW_NUMBER ... PARTITION BY gives 1, 2, 3 ...). md5 +
#                  line_occ identify a line even when it has no usable event_id.
#   batch_winner - if one event_id appears several times in this batch, pick
#                  one row to be the "winner" (earliest landed, then file, then
#                  row). DISTINCT ON (event_id) keeps one row per event_id.
#   final SELECT - gives each line one outcome, tested top to bottom:
#       header/blank lines   -> keep their kind
#       has a reject_reason  -> 'quarantined'
#       already in live.events (joined as e) -> 'duplicate' if the ten content
#           fields are identical, else 'conflict'. IS NOT DISTINCT FROM is
#           like =, but treats two NULLs as equal.
#       is the batch winner  -> 'inserted'
#       otherwise            -> compare with the winner (joined as wt):
#           'duplicate' if identical, else 'conflict'
#     arrival_lag_s is how many seconds passed between the event happening and
#     its file landing. The LEFT JOINs keep every line, matched or not.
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

# SQL step 3: store the new events. Only lines whose outcome is 'inserted' are
# copied from "outcome" into the permanent table live.events. Computed columns:
#   event_date_accra - the event's calendar date (Accra is on UTC, so this is
#                      the UTC date)
#   revenue_ghs      - quantity x price, but only for purchases
#   counted_live     - true when the file landed within lag_limit seconds of
#                      the event (ADR-003); late events are stored but not
#                      added to the live scoreboard
# ON CONFLICT (event_id) DO NOTHING is a safety net: if another writer stored
# the same id first, this row is skipped (write_batch then detects the count
# mismatch and rolls back).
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
#
# SQL step 4: add this batch's new events to the per-minute scoreboard. The
# SELECT groups the inserted, not-too-late events by minute and category and
# counts views, cart adds and purchases (COUNT(*) FILTER (WHERE ...) counts
# only the rows that match), plus purchased units and revenue. COALESCE(x, 0)
# swaps a null total for 0. Then ON CONFLICT (minute, category) DO UPDATE:
# if that minute and category already has a row, ADD this batch's numbers to
# it (EXCLUDED means "the row we tried to insert"); otherwise a new row is made.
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

# SQL step 5: keep every rejected line in live.quarantine, with the reason, so
# nothing is silently lost. (source_file, line_md5, line_occ) identifies a line
# uniquely, so a replayed batch skips lines already stored (DO NOTHING).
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

# SQL step 6: keep every 'conflict' line (same event_id as one already stored
# but with different content) in live.event_conflicts for a human to review.
# The first version stays in live.events; the later one is never applied.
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

# SQL step 7: write one row per file into live.ingested_files, counting its
# header lines, blank lines, data rows and each outcome. GROUP BY source_file
# makes one summary row per file; MIN(landed_at) is when it landed. The
# poll loader also reads this table to know which files it has already done.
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

# SQL step 8 (read only): count how many files, data lines and each outcome
# are in this batch. The numbers go into the ledger row and the log line.
# COUNT(DISTINCT source_file) counts each file name once.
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
    """Opens a connection to PostgreSQL.

    Goes in: nothing. The host, port, database, user and password are read
    from the PG* environment variables (PGHOST, PGPASSWORD and so on).
    Comes out: a psycopg connection, to pass to write_batch().
    Side effects: opens a network connection. Raises an error if the database
    cannot be reached. The name "kloudkart-live" shows up in pg_stat_activity.
    """
    # autocommit: each conn.transaction() block below is then a real top-level
    # transaction, not a savepoint inside one left open by an earlier statement
    return psycopg.connect(application_name="kloudkart-live", autocommit=True)


def write_batch(conn: psycopg.Connection, loader: str, query_id: str, batch_id: int,
                started_at: dt.datetime, rows) -> dict:
    """Applies one batch exactly once. Returns its counts, or {"skipped": True}
    when the ledger shows this (query_id, batch_id) already committed.

    Goes in:
      conn       - the connection from connect()
      loader     - a label for who is writing, e.g. "spark" or "python-poll"
      query_id   - identifies the streaming query (Spark keeps it in its
                   checkpoint, the folder where Spark saves its progress)
      batch_id   - the batch number within that query (0, 1, 2 ...)
      started_at - when the batch began (a datetime), for the ledger
      rows       - the staged lines, one tuple of 22 text values each, in the
                   order of STAGE_COLUMNS
    Comes out: a dict. Skipped batch: {"skipped": True}. Otherwise
    {"skipped": False, "files", "data_rows", "inserted", "duplicates",
    "conflicts", "quarantined", "committed_at"}.
    Side effects: writes to PostgreSQL (events, scoreboard_minute, quarantine,
    event_conflicts, ingested_files and the batches ledger). It raises
    RuntimeError, and everything is rolled back, if the stored event count
    differs from the count expected.

    Why it is safe to call twice with the same (query_id, batch_id): the first
    statement claims the batch in the ledger. The second call finds the claim
    and returns "skipped" without touching anything else.
    """
    # A dict of named values that the SQL strings above refer to as %(name)s.
    params = {"query_id": query_id, "batch_id": batch_id, "lag_limit": LIVE_LAG_LIMIT_S}
    # "with conn.transaction():" starts a transaction. If the block finishes
    # normally it commits; if an error escapes it, everything inside is rolled back.
    with conn.transaction():
        cur = conn.cursor()
        # SET LOCAL: use UTC for this transaction only.
        cur.execute("SET LOCAL TimeZone = 'UTC'")
        # Claim the batch in the ledger. If (query_id, batch_id) already exists,
        # DO NOTHING inserts no row, so rowcount is 0 and we stop. {**a, **b}
        # merges two dicts into a new one.
        cur.execute(
            "INSERT INTO live.batches (query_id, batch_id, loader, started_at) "
            "VALUES (%(query_id)s, %(batch_id)s, %(loader)s, %(started_at)s) "
            "ON CONFLICT (query_id, batch_id) DO NOTHING",
            {**params, "loader": loader, "started_at": started_at})
        if cur.rowcount == 0:
            return {"skipped": True}

        cur.execute(_CREATE_STAGE)
        # COPY is PostgreSQL's fast bulk-load command. The f-string builds
        # "COPY stage (source_file, landed_at, ...) FROM STDIN", and we then
        # stream the rows in one at a time.
        with cur.copy(f"COPY stage ({', '.join(STAGE_COLUMNS)}) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
        cur.execute(_CLASSIFY)

        cur.execute(_BATCH_TOTALS)
        # fetchone() returns the single result row as a tuple; the six values
        # are unpacked into six named variables in one go.
        files, data_rows, inserted, duplicates, conflicts, quarantined = cur.fetchone()

        cur.execute(_INSERT_EVENTS, params)
        if cur.rowcount != inserted:
            # Only possible if a second writer inserted the same ids concurrently;
            # rolling back keeps the scoreboard and events in step.
            raise RuntimeError(f"expected {inserted} new events, stored {cur.rowcount}")

        # Ask the database for the current time and keep it as "now", so every
        # table written below gets the same commit time.
        cur.execute("SELECT clock_timestamp()")
        params["now"] = cur.fetchone()[0]
        cur.execute(_BUMP_SCOREBOARD, params)
        cur.execute(_INSERT_QUARANTINE, params)
        cur.execute(_INSERT_CONFLICTS, params)
        cur.execute(_INSERT_FILES, params)
        # Last step: fill in the ledger row claimed at the start with the
        # final time and counts. After the "with" block ends, the whole batch
        # commits at once.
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
