SET lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS cloud_providers (
    id TEXT PRIMARY KEY,
    body JSONB NOT NULL,
    key_ciphertext BYTEA,
    key_nonce BYTEA,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- No provider foreign key: historical spend survives provider removal.
CREATE TABLE IF NOT EXISTS cloud_spend (
    day DATE NOT NULL,
    provider_id TEXT NOT NULL,
    spent_micros BIGINT NOT NULL DEFAULT 0,
    granted_micros BIGINT NOT NULL DEFAULT 0,
    requests BIGINT NOT NULL DEFAULT 0,
    prompt_tokens BIGINT NOT NULL DEFAULT 0,
    cached_tokens BIGINT NOT NULL DEFAULT 0,
    completion_tokens BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (day, provider_id)
);
