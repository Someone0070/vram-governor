CREATE TABLE IF NOT EXISTS client_pauses (
    principal_id text PRIMARY KEY,
    paused_until timestamptz NULL, -- NULL = indefinitely
    set_by text NOT NULL,
    set_at timestamptz NOT NULL,
    reason text NOT NULL DEFAULT ''
);
CREATE TABLE IF NOT EXISTS client_pause_idempotency (
    idempotency_key text PRIMARY KEY,
    request_hash text NOT NULL
);
