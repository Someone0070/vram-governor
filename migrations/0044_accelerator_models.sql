SET lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS accelerator_models (
    accelerator_id TEXT PRIMARY KEY,
    models JSONB NOT NULL DEFAULT '[]',
    set_by TEXT NOT NULL DEFAULT '',
    set_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    idempotency_key TEXT
);

CREATE TABLE IF NOT EXISTS accelerator_model_idempotency (
    idempotency_key TEXT PRIMARY KEY,
    accelerator_id TEXT NOT NULL,
    models JSONB NOT NULL,
    set_by TEXT NOT NULL,
    set_at TIMESTAMPTZ NOT NULL
);
