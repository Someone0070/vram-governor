SET lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS node_calibrations (
    node_id TEXT NOT NULL REFERENCES controller_nodes(id) ON DELETE CASCADE,
    run_id TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    outcome TEXT NOT NULL DEFAULT 'running',
    body JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (node_id, run_id)
);

CREATE INDEX IF NOT EXISTS node_calibrations_recent
    ON node_calibrations(node_id, started_at DESC);
