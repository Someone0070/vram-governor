-- Build without blocking the live controller's workload reads and writes.
SET lock_timeout = 0;

-- Keep the startup recovery JSONB clause as one NULL-safe boolean expression,
-- matching the query's IS TRUE form so PostgreSQL can use this expression
-- index instead of estimating the OR across every retained workload body.
CREATE INDEX CONCURRENTLY IF NOT EXISTS workloads_startup_flag_idx ON workloads
    (((COALESCE(body->>'budget_cleanup_token', '') <> '' OR COALESCE(body->>'budget_settlement_pending', '') = 'true' OR COALESCE(body->>'cancellation_owner', '') <> '') IS TRUE));
ANALYZE workloads;
