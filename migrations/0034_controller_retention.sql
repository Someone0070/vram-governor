-- Retention pass key discovery and bounded top-N / age lookups.
-- Apply after 0033; all builds are online and replay-safe.
SET lock_timeout = '250ms';
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_retention_order_idx ON node_commands(created_at,id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_node_history_idx ON node_commands(node_id,created_at DESC,id DESC);
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_expiry_idx ON node_commands(expires_at);
-- Legacy rows remain readable while the bounded scalar backfill catches up.
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_legacy_duration_idx ON node_commands(node_id,(body->>'command'),status) WHERE command IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_profile_retention_idx ON node_commands(node_id,(COALESCE(body->'args'->>'target_id','')),created_at DESC,id DESC)
 WHERE body->>'command'='switch_runtime_profile' AND status='succeeded' AND COALESCE(body->>'uncertain','false') <> 'true';
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_retention_order_idx ON residency_transitions(created_at,id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_retention_recent_idx ON residency_transitions(target_id,model,created_at DESC,id DESC);
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_retention_finished_idx ON residency_transitions(finished_at) WHERE finished_at IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_retention_key_idx ON residency_transitions(idempotency_key);
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_retention_fence_idx ON residency_transitions(target_id,model,(NULLIF(body->>'fencing_token','')::bigint) DESC NULLS LAST);
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_retention_lease_idx ON residency_transitions((body->>'lease_origin_accelerator_id'),(body->>'lease_origin_workload_id'),(COALESCE((body->>'lease_origin_fencing_token')::bigint,0)));
-- Direct reference discovery must visit live owner sets, not owner history.
CREATE INDEX CONCURRENTLY IF NOT EXISTS checkpoint_retention_active_idx ON llm_checkpoint_operations((body->>'phase'))
 WHERE COALESCE(body->>'phase','') NOT IN ('completed','failed','cancelled','restore_failed') OR COALESCE(body->>'cleanup_state','') NOT IN ('','confirmed') OR COALESCE(body->>'recovery_state','') NOT IN ('','adopted','requeued','terminalized');
CREATE INDEX CONCURRENTLY IF NOT EXISTS displacement_retention_active_idx ON llm_displacement_operations((body->>'phase')) WHERE COALESCE(body->>'phase','') <> 'completed';
CREATE INDEX CONCURRENTLY IF NOT EXISTS planner_retention_active_idx ON planner_actions(finished_at) WHERE finished_at IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS workload_retention_active_idx ON workloads(status)
 WHERE status IN('queued','waiting','pending_approval','running') OR COALESCE(body->>'budget_cleanup_token','')<>'' OR body->>'budget_settlement_pending'='true';
ANALYZE node_commands;
ANALYZE residency_transitions;
RESET lock_timeout;
