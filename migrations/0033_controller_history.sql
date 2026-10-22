-- Nullable metadata needs no rewrite. Fail fast on busy DDL.
-- The controller backfills at most 250 rows per pass with SKIP LOCKED.
SET lock_timeout = '250ms';
ALTER TABLE node_commands ADD COLUMN IF NOT EXISTS command text;
ALTER TABLE node_commands ADD COLUMN IF NOT EXISTS completed_at timestamptz;
CREATE OR REPLACE FUNCTION node_commands_history_metadata() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.command := NEW.body->>'command';
    NEW.completed_at := (NEW.body->>'completed_at')::timestamptz;
    RETURN NEW;
END;
$$;
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgname='node_commands_history_metadata' AND tgrelid='node_commands'::regclass) THEN
        CREATE TRIGGER node_commands_history_metadata BEFORE INSERT OR UPDATE OF body ON node_commands
        FOR EACH ROW EXECUTE FUNCTION node_commands_history_metadata();
    END IF;
END;
$$;

CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_duration_idx ON node_commands(node_id,command,status,completed_at DESC,id DESC);
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_recovery_idx ON node_commands(status,node_id,created_at)
WHERE status NOT IN ('succeeded','failed','expired') OR (body->>'command'='switch_runtime_profile' AND status='expired' AND COALESCE((body->>'attempts')::int,0)>0) OR body->>'uncertain'='true' OR
 (status <> 'succeeded' AND (body->>'completed_at' IS NULL OR body->>'error' LIKE 'unresolved%' OR body->>'error' LIKE 'runtime profile observation rejected%'));
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_history_key_idx ON node_commands(idempotency_key);
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_reconciles_idx ON node_commands((body->>'reconciles_command_id'));
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_metadata_backfill_idx ON node_commands(id) WHERE command IS NULL;
-- Production 0032 node_commands_node_command supplies node/type history.
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_profile_idx ON node_commands(node_id,(body->'args'->>'target_id'),created_at DESC) WHERE body->>'command'='switch_runtime_profile';
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_status_history_idx ON residency_transitions(target_id,model,status,created_at DESC);
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_unsettled_status_idx ON residency_transitions(status,created_at)
WHERE status NOT IN ('succeeded','failed') OR body->>'projection_repair_pending'='true' OR
 (status='failed' AND (finished_at IS NULL OR body->>'error' LIKE 'unresolved%'));
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_completion_idx ON residency_transitions(target_id,model,finished_at DESC,created_at DESC,id DESC) WHERE finished_at IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_duration_idx ON residency_transitions(target_id,model,status,(body->>'from_tier'),(body->>'to_tier'),created_at DESC,id DESC) WHERE body->>'started_at' IS NOT NULL AND finished_at IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_generation_idx ON residency_transitions(target_id,(COALESCE(body->>'execution_fingerprint','')),(COALESCE((body->>'target_generation')::bigint,0)) DESC);
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_generation_any_idx ON residency_transitions(target_id,(COALESCE((body->>'target_generation')::bigint,0)) DESC);
CREATE INDEX CONCURRENTLY IF NOT EXISTS residency_fence_idx ON residency_transitions(target_id,model,(NULLIF(body->>'fencing_token','')::bigint) DESC);
-- Expression statistics let the planner estimate JSON recovery flags/links.
CREATE STATISTICS IF NOT EXISTS node_commands_history_stats ON (body->>'uncertain'),(body->>'reconciles_command_id'),(body->>'error') FROM node_commands;
CREATE STATISTICS IF NOT EXISTS residency_history_stats ON (body->>'projection_repair_pending'),(body->>'execution_fingerprint'),(body->>'error') FROM residency_transitions;
ANALYZE node_commands;
ANALYZE residency_transitions;

RESET lock_timeout;
