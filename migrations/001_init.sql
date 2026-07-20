-- Per-notification header and per-channel delivery results.
-- One notification may have many channel_results rows.

CREATE TABLE IF NOT EXISTS notifications (
    id                  UUID PRIMARY KEY,
    overall_status      TEXT NOT NULL,
    recipient           TEXT NOT NULL,
    message             TEXT NOT NULL,
    mode                TEXT NOT NULL DEFAULT 'sequential',
    requested_channels  TEXT[] NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS channel_results (
    id               UUID PRIMARY KEY,
    notification_id  UUID NOT NULL REFERENCES notifications(id) ON DELETE CASCADE,
    channel          TEXT NOT NULL,
    status           TEXT NOT NULL,
    vendor           TEXT,
    attempts         JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (notification_id, channel)
);

CREATE INDEX IF NOT EXISTS idx_channel_results_notification_id
    ON channel_results (notification_id);
