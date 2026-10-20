BEGIN;

-- Bound periodic controller scans to active rows and durable repair intents.
CREATE INDEX IF NOT EXISTS workloads_controller_scan_idx ON workloads (created_at) WHERE (status IN ('queued', 'waiting', 'pending_approval', 'running') OR (COALESCE(body->>'budget_cleanup_token', '') <> '' OR body->>'budget_settlement_pending' = 'true'));
CREATE INDEX IF NOT EXISTS workloads_budget_intent_idx ON workloads (created_at) WHERE (COALESCE(body->>'budget_cleanup_token', '') <> '' OR body->>'budget_settlement_pending' = 'true');
CREATE INDEX IF NOT EXISTS residency_recovery_scan_idx ON residency_transitions (target_id, created_at DESC) WHERE (status IN ('planned', 'running') OR (status = 'succeeded' AND body->>'projection_repair_pending' = 'true'));
CREATE INDEX IF NOT EXISTS residency_target_history_idx ON residency_transitions (target_id, model, created_at DESC);
CREATE INDEX IF NOT EXISTS workloads_recent_scan_idx ON workloads (updated_at);

CREATE INDEX IF NOT EXISTS workloads_duration_history_idx ON workloads ((COALESCE(body->'request'->>'workload_type', '')), created_at) WHERE status = 'succeeded';
CREATE INDEX IF NOT EXISTS workloads_placement_history_idx ON workloads (owner_id, (body->'request'->>'adapter'), (body->'request'->>'placement_key'), created_at DESC);
CREATE INDEX IF NOT EXISTS workloads_affinity_history_idx ON workloads (owner_id, (body->'request'->>'affinity_key'), (body->'plan'->>'target_id'), created_at DESC) WHERE status = 'succeeded';

COMMIT;
