-- Keep the bounded history-retention passes on ordered completion indexes
-- while live writes continue. workloads_finished_trace_idx and
-- residency_retention_finished_idx already cover the other two journals.
SET lock_timeout = 0;

CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_retention_finished_idx
    ON node_commands (completed_at, id) WHERE completed_at IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS planner_actions_retention_finished_idx
    ON planner_actions (finished_at, id) WHERE finished_at IS NOT NULL;
-- FK cleanup and guard probes must stay proportional to each small workload
-- batch. These child-side indexes also bound ON DELETE CASCADE / SET NULL.
CREATE INDEX CONCURRENTLY IF NOT EXISTS accelerator_leases_workload_idx
    ON accelerator_leases (workload_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS prompt_mappings_workload_idx
    ON prompt_mappings (workload_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS notification_outbox_workload_idx
    ON notification_outbox (workload_id) WHERE workload_id IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS artifacts_workload_idx
    ON artifacts (workload_id) WHERE workload_id IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS audit_events_workload_idx
    ON audit_events (workload_id) WHERE workload_id IS NOT NULL;

ANALYZE node_commands;
ANALYZE planner_actions;
ANALYZE accelerator_leases;
ANALYZE prompt_mappings;
ANALYZE notification_outbox;
ANALYZE artifacts;
ANALYZE audit_events;
