ALTER TABLE jobs
    ADD COLUMN available_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ADD COLUMN lease_token UUID,
    ADD COLUMN lease_expires_at TIMESTAMPTZ;

CREATE INDEX idx_jobs_pending_available
    ON jobs (priority DESC, available_at ASC, created_at ASC)
    WHERE state = 'pending';

CREATE INDEX idx_jobs_expired_leases
    ON jobs (lease_expires_at)
    WHERE state = 'running';
