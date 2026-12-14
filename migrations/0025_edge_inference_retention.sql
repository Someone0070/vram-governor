-- Replay identity is scoped to the authenticated principal.
CREATE UNIQUE INDEX IF NOT EXISTS workloads_edge_request_idx
 ON workloads ((body->'request'->>'principal_id'), (body->'request'->>'edge_request_id'))
 WHERE body->'request'->>'edge_request_id' IS NOT NULL;
CREATE INDEX IF NOT EXISTS workloads_held_fingerprint_idx
 ON workloads ((body->'request'->>'principal_id'), (body->'request'->>'request_fingerprint'), created_at DESC)
 WHERE body->>'held_until' IS NOT NULL;

CREATE INDEX IF NOT EXISTS workloads_edge_alias_idx
 ON workloads USING gin ((body->'request'->'edge_request_ids'));
CREATE INDEX IF NOT EXISTS workloads_held_expiry_idx
 ON workloads ((body->>'held_until')) WHERE body->>'held_until' IS NOT NULL;

CREATE INDEX IF NOT EXISTS workloads_edge_unattached_idx
 ON workloads (created_at) WHERE status IN ('queued','waiting','running')
 AND body->'request'->>'edge_request_id' IS NOT NULL;
