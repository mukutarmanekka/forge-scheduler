CREATE TABLE worker_instances (
    id UUID PRIMARY KEY,
    hostname TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    active_job_id UUID REFERENCES jobs(id) ON DELETE SET NULL
);

CREATE INDEX worker_instances_last_seen_idx ON worker_instances (last_seen_at DESC);
