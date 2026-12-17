-- Tables written by the streaming job (jobs/stream_events.py) and the plain-Python
-- comparison loader (simple/poll_loader.py). Both write through jobs/kk_sink.py.
-- Idempotent: safe to run on an existing database.

CREATE SCHEMA IF NOT EXISTS live;

-- One row per distinct shopper event. event_id is the duplicate guard for raw
-- events (ADR-002): a re-sent row can never be stored twice.
CREATE TABLE IF NOT EXISTS live.events (
    event_id            TEXT PRIMARY KEY,
    event_time          TIMESTAMPTZ NOT NULL,
    -- Accra is UTC+0 all year with no daylight saving, so the UTC date is the
    -- business date Finance closes on (data_findings.md, "looked wrong, isn't").
    event_date_accra    DATE NOT NULL,
    event_type          TEXT NOT NULL CHECK (event_type IN ('view', 'cart_add', 'purchase')),
    category            TEXT NOT NULL,
    session_id          TEXT,
    customer_id         TEXT,
    product_id          INTEGER,
    quantity            INTEGER NOT NULL CHECK (quantity > 0),
    unit_price_ghs      NUMERIC(12, 2),
    revenue_ghs         NUMERIC(14, 2),
    device              TEXT,
    city                TEXT,
    -- seconds between the event and its file landing; drives counted_live (ADR-003)
    arrival_lag_s       INTEGER NOT NULL,
    counted_live        BOOLEAN NOT NULL,
    dq_flags            TEXT[] NOT NULL DEFAULT '{}',
    source_event_type   TEXT,
    source_event_time   TEXT,
    source_category     TEXT,
    source_price        TEXT,
    source_currency     TEXT,
    source_file         TEXT NOT NULL,
    landed_at           TIMESTAMPTZ NOT NULL,
    query_id            TEXT NOT NULL,
    batch_id            BIGINT NOT NULL,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS events_date_type_idx ON live.events (event_date_accra, event_type);
CREATE INDEX IF NOT EXISTS events_source_file_idx ON live.events (source_file);

-- Rows that could not be trusted, kept with the raw line and the reason.
-- Keyed by position-independent line identity so re-reading a file never
-- duplicates them: (file, md5 of the line, occurrence of that line in the file).
CREATE TABLE IF NOT EXISTS live.quarantine (
    source_file     TEXT NOT NULL,
    line_md5        TEXT NOT NULL,
    line_occ        INTEGER NOT NULL,
    reason          TEXT NOT NULL,
    event_id        TEXT,
    raw_line        TEXT NOT NULL,
    landed_at       TIMESTAMPTZ NOT NULL,
    query_id        TEXT NOT NULL,
    batch_id        BIGINT NOT NULL,
    quarantined_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_file, line_md5, line_occ)
);

-- Rows whose event_id was already stored with different content. The first
-- version wins (ADR-002); these are kept for the diagnosis, never counted.
CREATE TABLE IF NOT EXISTS live.event_conflicts (
    source_file         TEXT NOT NULL,
    line_md5            TEXT NOT NULL,
    line_occ            INTEGER NOT NULL,
    event_id            TEXT NOT NULL,
    raw_line            TEXT NOT NULL,
    landed_at           TIMESTAMPTZ NOT NULL,
    query_id            TEXT NOT NULL,
    batch_id            BIGINT NOT NULL,
    seen_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_file, line_md5, line_occ)
);

-- The ledger. A micro-batch takes effect only if its row is inserted in the
-- same transaction as its data, so a batch Spark replays after a crash is
-- recognised and skipped (ADR-001). query_id comes from the checkpoint, so a
-- new checkpoint starts a new sequence instead of colliding with the old one.
CREATE TABLE IF NOT EXISTS live.batches (
    query_id        TEXT NOT NULL,
    batch_id        BIGINT NOT NULL,
    loader          TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    committed_at    TIMESTAMPTZ,
    files           INTEGER,
    data_rows       INTEGER,
    inserted        INTEGER,
    duplicates      INTEGER,
    conflicts       INTEGER,
    quarantined     INTEGER,
    PRIMARY KEY (query_id, batch_id)
);

-- One row per file per read: the freshness measurement and the per-file
-- reconciliation (data_rows = inserted + duplicates + conflicts + quarantined).
CREATE TABLE IF NOT EXISTS live.ingested_files (
    file_name       TEXT NOT NULL,
    query_id        TEXT NOT NULL,
    batch_id        BIGINT NOT NULL,
    landed_at       TIMESTAMPTZ NOT NULL,
    committed_at    TIMESTAMPTZ NOT NULL,
    header_lines    INTEGER NOT NULL,
    blank_lines     INTEGER NOT NULL,
    data_rows       INTEGER NOT NULL,
    inserted        INTEGER NOT NULL,
    duplicates      INTEGER NOT NULL,
    conflicts       INTEGER NOT NULL,
    quarantined     INTEGER NOT NULL,
    PRIMARY KEY (file_name, query_id),
    CHECK (data_rows = inserted + duplicates + conflicts + quarantined)
);

CREATE INDEX IF NOT EXISTS ingested_files_committed_idx ON live.ingested_files (committed_at);

-- The scoreboard: per minute of event time and category. Only ever incremented
-- by rows inserted into live.events in the same transaction, so it cannot
-- count a row live.events rejected (ADR-002). Events landing more than 30
-- minutes after they happened are not added here (counted_live = false) but
-- are in every daily total (ADR-003).
CREATE TABLE IF NOT EXISTS live.scoreboard_minute (
    minute          TIMESTAMPTZ NOT NULL,
    category        TEXT NOT NULL,
    views           INTEGER NOT NULL DEFAULT 0,
    cart_adds       INTEGER NOT NULL DEFAULT 0,
    purchases       INTEGER NOT NULL DEFAULT 0,
    purchase_units  INTEGER NOT NULL DEFAULT 0,
    revenue_ghs     NUMERIC(16, 2) NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (minute, category)
);

-- Alert state (freshness, feed_silent, cart_stall:<category>): one row per alert, so repeats are decided from the
-- database, not from the memory of whichever process happens to be checking.
CREATE TABLE IF NOT EXISTS live.alert_state (
    alert_name      TEXT PRIMARY KEY,
    firing          BOOLEAN NOT NULL DEFAULT FALSE,
    since           TIMESTAMPTZ,
    last_sent_at    TIMESTAMPTZ,
    last_value_s    NUMERIC(10, 1),
    healthy_since   TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS live.alert_log (
    alert_name      TEXT NOT NULL,
    at              TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    action          TEXT NOT NULL CHECK (action IN ('fire', 'repeat', 'clear')),
    value_s         NUMERIC(10, 1),
    detail          TEXT
);

-- Cart-stall alert: start of the window that made it fire, so its "normal"
-- can leave out the stalled minutes (ADR-007). Added after first release,
-- hence ALTER, so db-init upgrades an existing database in place.
ALTER TABLE live.alert_log ADD COLUMN IF NOT EXISTS window_start TIMESTAMPTZ;
