-- Drill 2 rehearsal: the scoreboard Nana asked for, by 5 minutes and device.
-- New table beside the old one; the old table is never altered in place.
CREATE TABLE IF NOT EXISTS live.scoreboard_5min_device (
    window_start    TIMESTAMPTZ NOT NULL,
    device          TEXT NOT NULL,
    category        TEXT NOT NULL,
    views           BIGINT NOT NULL DEFAULT 0,
    cart_adds       BIGINT NOT NULL DEFAULT 0,
    purchases       BIGINT NOT NULL DEFAULT 0,
    purchase_units  BIGINT NOT NULL DEFAULT 0,
    revenue_ghs     NUMERIC(14, 2) NOT NULL DEFAULT 0,
    updated_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (window_start, device, category)
);
GRANT SELECT ON live.scoreboard_5min_device TO analyst_read;
