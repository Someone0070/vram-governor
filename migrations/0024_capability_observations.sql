CREATE TABLE IF NOT EXISTS capability_observations (
 sequence BIGSERIAL PRIMARY KEY,
 id TEXT NOT NULL UNIQUE,
 observed_at TIMESTAMPTZ NOT NULL,
 kind TEXT NOT NULL CHECK (kind IN ('load','speed')),
 model_identity TEXT NOT NULL DEFAULT '',
 card_set TEXT NOT NULL DEFAULT '',
 body JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS capability_observations_identity_cards ON capability_observations(model_identity, card_set, sequence);
CREATE INDEX IF NOT EXISTS capability_observations_since ON capability_observations(observed_at, sequence);
