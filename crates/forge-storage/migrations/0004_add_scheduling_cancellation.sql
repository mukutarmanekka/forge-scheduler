ALTER TABLE jobs
    ADD COLUMN scheduled_at TIMESTAMPTZ,
    ADD COLUMN cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX idx_jobs_scheduled_at
    ON jobs (available_at)
    WHERE state = 'pending';
