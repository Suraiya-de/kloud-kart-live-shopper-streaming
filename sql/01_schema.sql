-- =====================================================================
-- 01_schema.sql  -  the tables the pipeline writes to
-- =====================================================================
-- WHAT IT IS FOR
--   Creates every table in the "live" schema. These are the places where the
--   shopper events, the rejected rows, the batch ledger, the per-file
--   measurements, the scoreboard and the alert memory are kept.
-- WHEN IT RUNS, AND BY WHAT
--   Run by:  .\kk.ps1 db-init   (also run by run_all.ps1). db-init applies
--   every sql\0*.sql file in name order: 01 (tables), 02 (views), 03 (roles).
--   It is safe to run again: every statement says IF NOT EXISTS, so an
--   existing database is left as it is (this is called "idempotent").
-- WHO WRITES TO THESE TABLES
--   jobs/stream_events.py (the Spark streaming job) and jobs/poll_loader.py
--   (the plain-Python comparison loader). Both write through jobs/kk_sink.py.
-- WHAT IT PRODUCES
--   Eight empty tables (events, quarantine, event_conflicts, batches,
--   ingested_files, scoreboard_minute, alert_state, alert_log) and 3 indexes.
--
-- SQL WORDS USED BELOW (first time explained here)
--   PRIMARY KEY  the column(s) that identify a row. Two rows can never share
--                the same key, so a second insert with the same key is refused.
--   NOT NULL     the column must always have a value.
--   CHECK        a rule every row must obey, or the insert fails.
--   DEFAULT      the value used when the insert does not give one.
--   INDEX        a lookup shortcut (like a book index) that makes searches on
--                those columns faster. It does not change the data.
--   TIMESTAMPTZ  a date and time with a time zone.
--   TEXT[]       a list of text values in one column (an array).
-- =====================================================================

-- A schema is a folder inside the database. Everything for this project
-- lives in "live", so it is easy to find and to grant access to.
CREATE SCHEMA IF NOT EXISTS live;

-- ---------------------------------------------------------------------
-- live.events  -  the main table
-- ---------------------------------------------------------------------
-- One row per distinct shopper event (a view, a cart_add or a purchase).
-- event_id is the duplicate guard for raw events (ADR-002): a re-sent row
-- can never be stored twice.
-- Example row: event_id 'e-123', event_type 'purchase', category 'Phones',
-- revenue_ghs 1500.00, counted_live true.
CREATE TABLE IF NOT EXISTS live.events (
    -- PRIMARY KEY: the unique id of the event. The database itself refuses a
    -- second row with the same id, so duplicates cannot get in.
    event_id            TEXT PRIMARY KEY,
    -- When the shopper did it (with time zone).
    event_time          TIMESTAMPTZ NOT NULL,
    -- The business date (a DATE with no time). Accra is UTC+0 all year with
    -- no daylight saving, so the UTC date is the business date Finance
    -- closes on (data_findings.md, "looked wrong, isn't").
    event_date_accra    DATE NOT NULL,
    -- CHECK: only these three clean spellings are allowed in. Messy
    -- spellings in the files are repaired before they get here (see
    -- source_event_type below for the original).
    event_type          TEXT NOT NULL CHECK (event_type IN ('view', 'cart_add', 'purchase')),
    -- Product category, for example 'Phones'.
    category            TEXT NOT NULL,
    -- Who and what: these may be empty (NULL). A guest has no customer_id.
    session_id          TEXT,
    customer_id         TEXT,
    product_id          INTEGER,
    -- CHECK: a row must have a quantity above zero. Zero or negative
    -- quantities are sent to live.quarantine instead.
    quantity            INTEGER NOT NULL CHECK (quantity > 0),
    -- Money, in Ghana cedis (GHS). NUMERIC(12, 2) means up to 12 digits,
    -- 2 of them after the point. NULL when the price is unknown.
    unit_price_ghs      NUMERIC(12, 2),
    -- Revenue of the row (price x quantity). NULL when the price is unknown,
    -- so unknown revenue is never counted as zero.
    revenue_ghs         NUMERIC(14, 2),
    device              TEXT,
    city                TEXT,
    -- Seconds between the event and its file landing; drives counted_live
    -- (ADR-003). Example: 45 means the file landed 45 seconds after the event.
    arrival_lag_s       INTEGER NOT NULL,
    -- true = the event arrived on time, so it is shown on the live scoreboard.
    -- false = it arrived more than 30 minutes late: it is still stored and
    -- still in the daily totals, just not on the live scoreboard.
    counted_live        BOOLEAN NOT NULL,
    -- Data-quality flags: a list of the repairs made to this row, for
    -- example {category_respelled}. '{}' is an empty list (no repairs).
    dq_flags            TEXT[] NOT NULL DEFAULT '{}',
    -- The source_* columns keep the ORIGINAL text from the file, before any
    -- clean-up, so every repair can be audited later.
    source_event_type   TEXT,
    source_event_time   TEXT,
    source_category     TEXT,
    source_price        TEXT,
    source_currency     TEXT,
    -- Lineage: which file the row came from and when that file landed.
    source_file         TEXT NOT NULL,
    landed_at           TIMESTAMPTZ NOT NULL,
    -- Which streaming query and micro-batch loaded it (see live.batches).
    query_id            TEXT NOT NULL,
    batch_id            BIGINT NOT NULL,
    -- When the database stored the row. clock_timestamp() is the real
    -- current time at the moment of the insert.
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- INDEXES on live.events. They speed up the daily-total views and the
-- per-file lookups. They hold no extra information.
-- Used by live.daily_category (groups by date and type).
CREATE INDEX IF NOT EXISTS events_date_type_idx ON live.events (event_date_accra, event_type);
-- Used when finding every row that came from one file.
CREATE INDEX IF NOT EXISTS events_source_file_idx ON live.events (source_file);

-- ---------------------------------------------------------------------
-- live.quarantine  -  rows we refused to trust
-- ---------------------------------------------------------------------
-- Rows that could not be trusted, kept with the raw line and the reason.
-- Keyed by position-independent line identity so re-reading a file never
-- duplicates them: (file, md5 of the line, occurrence of that line in the file).
-- md5 is a short fingerprint of the text. "Occurrence" counts how many times
-- the same line has appeared so far in the same file (1, 2, 3 ...).
-- Example row: reason 'bad_quantity', raw_line 'e-9,...,-1,...'.
CREATE TABLE IF NOT EXISTS live.quarantine (
    source_file     TEXT NOT NULL,
    line_md5        TEXT NOT NULL,
    line_occ        INTEGER NOT NULL,
    -- Why the row was rejected (a short code).
    reason          TEXT NOT NULL,
    event_id        TEXT,
    -- The exact original line, so nothing is lost.
    raw_line        TEXT NOT NULL,
    landed_at       TIMESTAMPTZ NOT NULL,
    query_id        TEXT NOT NULL,
    batch_id        BIGINT NOT NULL,
    quarantined_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    -- PRIMARY KEY made of three columns together: re-reading the same file
    -- gives the same key, so the same bad line is never stored twice.
    PRIMARY KEY (source_file, line_md5, line_occ)
);

-- ---------------------------------------------------------------------
-- live.event_conflicts  -  same id, different content
-- ---------------------------------------------------------------------
-- Rows whose event_id was already stored with different content. The first
-- version wins (ADR-002); these are kept for the diagnosis, never counted.
CREATE TABLE IF NOT EXISTS live.event_conflicts (
    source_file         TEXT NOT NULL,
    line_md5            TEXT NOT NULL,
    line_occ            INTEGER NOT NULL,
    -- The id that clashed with a row already in live.events.
    event_id            TEXT NOT NULL,
    raw_line            TEXT NOT NULL,
    landed_at           TIMESTAMPTZ NOT NULL,
    query_id            TEXT NOT NULL,
    batch_id            BIGINT NOT NULL,
    seen_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    -- Same three-part key as live.quarantine, for the same reason.
    PRIMARY KEY (source_file, line_md5, line_occ)
);

-- ---------------------------------------------------------------------
-- live.batches  -  the ledger of micro-batches
-- ---------------------------------------------------------------------
-- The ledger. A micro-batch (one small chunk of new files that Spark
-- processes together) takes effect only if its row is inserted in the
-- same transaction as its data, so a batch Spark replays after a crash is
-- recognised and skipped (ADR-001). query_id comes from the checkpoint, so a
-- new checkpoint starts a new sequence instead of colliding with the old one.
-- A transaction is "all or nothing": either everything in it is saved, or
-- none of it is.
-- Example row: query_id 'abc', batch_id 7, files 3, data_rows 120,
-- inserted 118, duplicates 2.
CREATE TABLE IF NOT EXISTS live.batches (
    query_id        TEXT NOT NULL,
    batch_id        BIGINT NOT NULL,
    -- Which loader did it: the Spark job or the plain-Python loader.
    loader          TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL,
    -- NULL until the batch is finished. The latest value of this column is
    -- "the last time the pipeline committed", used by live.pipeline_health.
    committed_at    TIMESTAMPTZ,
    -- Counts for the batch: files read, data lines seen, and what happened
    -- to each line (new, duplicate, conflict, quarantined).
    files           INTEGER,
    data_rows       INTEGER,
    inserted        INTEGER,
    duplicates      INTEGER,
    conflicts       INTEGER,
    quarantined     INTEGER,
    -- PRIMARY KEY: a batch number can be recorded once per query. If Spark
    -- replays a batch, this key is what makes the second attempt fail safely.
    PRIMARY KEY (query_id, batch_id)
);

-- ---------------------------------------------------------------------
-- live.ingested_files  -  one row per file per read
-- ---------------------------------------------------------------------
-- One row per file per read: the freshness measurement and the per-file
-- reconciliation (data_rows = inserted + duplicates + conflicts + quarantined).
-- Example row: file_name 'events_0001.csv', data_rows 100, inserted 98,
-- duplicates 2, conflicts 0, quarantined 0.
CREATE TABLE IF NOT EXISTS live.ingested_files (
    file_name       TEXT NOT NULL,
    query_id        TEXT NOT NULL,
    batch_id        BIGINT NOT NULL,
    -- When the file appeared in the landing folder, and when its data became
    -- queryable. The gap between the two is the freshness (see
    -- live.file_freshness).
    landed_at       TIMESTAMPTZ NOT NULL,
    committed_at    TIMESTAMPTZ NOT NULL,
    -- What the file contained: header lines, blank lines, and data lines.
    header_lines    INTEGER NOT NULL,
    blank_lines     INTEGER NOT NULL,
    data_rows       INTEGER NOT NULL,
    -- What happened to the data lines. They must add up, see the CHECK below.
    inserted        INTEGER NOT NULL,
    duplicates      INTEGER NOT NULL,
    conflicts       INTEGER NOT NULL,
    quarantined     INTEGER NOT NULL,
    -- PRIMARY KEY: one row per file per streaming query. A file read again
    -- under a new query_id (after a new checkpoint) gets its own row.
    PRIMARY KEY (file_name, query_id),
    -- CHECK: every data line must be accounted for. If the four outcome
    -- counts do not add up to data_rows, the insert is refused. This is the
    -- database proving that no row went missing.
    CHECK (data_rows = inserted + duplicates + conflicts + quarantined)
);

-- INDEX: makes "files committed in the last 15 minutes" fast
-- (used by live.pipeline_health).
CREATE INDEX IF NOT EXISTS ingested_files_committed_idx ON live.ingested_files (committed_at);

-- ---------------------------------------------------------------------
-- live.scoreboard_minute  -  the live scoreboard
-- ---------------------------------------------------------------------
-- The scoreboard: per minute of event time and category. Only ever incremented
-- by rows inserted into live.events in the same transaction, so it cannot
-- count a row live.events rejected (ADR-002). Events landing more than 30
-- minutes after they happened are not added here (counted_live = false) but
-- are in every daily total (ADR-003).
-- Example row: minute 10:42, category 'Phones', views 30, cart_adds 5,
-- purchases 2, revenue_ghs 3000.00.
CREATE TABLE IF NOT EXISTS live.scoreboard_minute (
    -- The start of the minute (event time) this row counts.
    minute          TIMESTAMPTZ NOT NULL,
    category        TEXT NOT NULL,
    -- Counters. They start at 0 and the pipeline adds to them.
    views           INTEGER NOT NULL DEFAULT 0,
    cart_adds       INTEGER NOT NULL DEFAULT 0,
    purchases       INTEGER NOT NULL DEFAULT 0,
    -- Total items bought (a purchase of 3 items adds 1 to purchases and 3
    -- to purchase_units).
    purchase_units  INTEGER NOT NULL DEFAULT 0,
    revenue_ghs     NUMERIC(16, 2) NOT NULL DEFAULT 0,
    -- When this row was last changed; used to show how fresh the board is.
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    -- PRIMARY KEY: exactly one row for each minute and category pair.
    PRIMARY KEY (minute, category)
);

-- ---------------------------------------------------------------------
-- live.alert_state  -  what each alert is doing right now
-- ---------------------------------------------------------------------
-- Alert state (freshness, feed_silent, cart_stall:<category>): one row per alert, so repeats are decided from the
-- database, not from the memory of whichever process happens to be checking.
-- Example row: alert_name 'freshness', firing true, since 10:00,
-- last_value_s 42.5 (the measured delay in seconds).
CREATE TABLE IF NOT EXISTS live.alert_state (
    -- PRIMARY KEY: the alert's name, so there is one row per alert.
    alert_name      TEXT PRIMARY KEY,
    -- true while the alert is active (a problem is being reported).
    firing          BOOLEAN NOT NULL DEFAULT FALSE,
    -- When the current problem started.
    since           TIMESTAMPTZ,
    -- When the last email or message was sent (used to avoid spamming).
    last_sent_at    TIMESTAMPTZ,
    -- The measured value in seconds when last checked.
    last_value_s    NUMERIC(10, 1),
    -- When things last went back to normal.
    healthy_since   TIMESTAMPTZ
);

-- ---------------------------------------------------------------------
-- live.alert_log  -  history of alert actions
-- ---------------------------------------------------------------------
-- An append-only diary: one row each time an alert fires, repeats or clears.
-- It has no primary key because it is only ever added to.
CREATE TABLE IF NOT EXISTS live.alert_log (
    alert_name      TEXT NOT NULL,
    -- "at" is the time of the action.
    at              TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    -- CHECK: only these three actions are allowed.
    --   fire = the problem started, repeat = still a problem, clear = fixed.
    action          TEXT NOT NULL CHECK (action IN ('fire', 'repeat', 'clear')),
    value_s         NUMERIC(10, 1),
    -- Free text explaining the action.
    detail          TEXT
);

-- Cart-stall alert: start of the window that made it fire, so its "normal"
-- can leave out the stalled minutes (docs/improvement-cart-stall-alert.md). Added after first release,
-- hence ALTER, so db-init upgrades an existing database in place.
-- ALTER TABLE changes a table that already exists. IF NOT EXISTS means it
-- does nothing if the column is already there.
ALTER TABLE live.alert_log ADD COLUMN IF NOT EXISTS window_start TIMESTAMPTZ;
