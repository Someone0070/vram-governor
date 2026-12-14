-- Controller scans filter workloads by status and two JSON budget fields.
-- Without these the filter decoded every body (~0.7 s per scan at 5.7k rows),
-- which backed up the node socket. Applied live on 2026-10-21.
CREATE INDEX IF NOT EXISTS workloads_controller_scan ON workloads (created_at)
    WHERE (status IN ('queued', 'waiting', 'pending_approval', 'running') OR (COALESCE(body->>'budget_cleanup_token', '') <> '' OR body->>'budget_settlement_pending' = 'true'));
CREATE INDEX IF NOT EXISTS workloads_budget_intent_scan ON workloads (created_at)
    WHERE (COALESCE(body->>'budget_cleanup_token', '') <> '' OR body->>'budget_settlement_pending' = 'true');
CREATE INDEX IF NOT EXISTS workloads_status_created ON workloads (status, created_at);
-- Lets the planner see how rare the budget fields are, so it uses the indexes.
CREATE STATISTICS IF NOT EXISTS workloads_budget_exprs ON (COALESCE(body->>'budget_cleanup_token', '')), (body->>'budget_settlement_pending') FROM workloads;
ANALYZE workloads;
