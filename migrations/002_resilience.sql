-- Resilience: retry tracking on channel_results + dead-letter queue.

ALTER TABLE channel_results
    ADD COLUMN IF NOT EXISTS retry_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS in_retry_queue BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS in_dlq BOOLEAN NOT NULL DEFAULT FALSE;

CREATE TABLE IF NOT EXISTS dlq_entries (
    id               UUID PRIMARY KEY,
    notification_id  UUID NOT NULL REFERENCES notifications(id) ON DELETE CASCADE,
    channel          TEXT NOT NULL,
    recipient        TEXT NOT NULL,
    message          TEXT NOT NULL,
    mode             TEXT NOT NULL DEFAULT 'sequential',
    attempts         JSONB NOT NULL DEFAULT '[]'::jsonb,
    failure_reason   TEXT NOT NULL,
    replayed         BOOLEAN NOT NULL DEFAULT FALSE,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dlq_entries_created_at ON dlq_entries (created_at DESC);
CREATE INDEX IF NOT EXISTS idx_dlq_notification_channel ON dlq_entries (notification_id, channel);
