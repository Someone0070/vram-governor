CREATE TABLE IF NOT EXISTS node_join_codes (
  code_hash CHAR(64) PRIMARY KEY,
  cert_sha256 CHAR(64) NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  used_at TIMESTAMPTZ,
  revoked_at TIMESTAMPTZ,
  failure_count INTEGER NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
SET lock_timeout = '120s';
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_join_codes_expiry_idx ON node_join_codes(expires_at);
CREATE TABLE IF NOT EXISTS node_join_failures (
  failure_key TEXT PRIMARY KEY,
  failure_count INTEGER NOT NULL DEFAULT 0,
  locked_until TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS node_runtime_tunnel_ranges (
  node_id TEXT PRIMARY KEY,
  port_start INTEGER NOT NULL UNIQUE CHECK (port_start BETWEEN 1024 AND 65535),
  port_end INTEGER NOT NULL UNIQUE CHECK (port_end BETWEEN port_start AND 65535),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS node_setup_plans (
  node_id TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_digest CHAR(64) NOT NULL,
  issuer TEXT NOT NULL,
  body JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY(node_id, idempotency_key)
);
