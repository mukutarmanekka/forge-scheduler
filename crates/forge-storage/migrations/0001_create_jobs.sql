CREATE TABLE jobs (
    id UUID PRIMARY KEY,
    job_type TEXT NOT NULL CHECK (length(trim(job_type)) > 0),
    payload JSONB NOT NULL,
    priority SMALLINT NOT NULL DEFAULT 0,
    state TEXT NOT NULL CHECK (state IN ('pending', 'running', 'succeeded', 'failed', 'cancelled')),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
    result JSONB,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ
);

CREATE INDEX idx_jobs_pending_priority
    ON jobs (priority DESC, created_at ASC)
    WHERE state = 'pending';

CREATE INDEX idx_jobs_state_created
    ON jobs (state, created_at DESC);
