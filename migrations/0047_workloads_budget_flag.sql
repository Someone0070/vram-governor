SET lock_timeout = '60s';

-- The admission scan's budget clause as ONE indexed boolean expression, written
-- exactly as ListControllerWorkloads / ListBudgetIntentWorkloads query it. The
-- index's statistics let the planner see that almost no row matches; without it
-- the clause was estimated at every row and each admission pass scanned the whole
-- table after a cold restart (25 s+, GPUs idle; 2026-11-21). CONCURRENTLY: the
-- live controller keeps writing while it builds.
DROP INDEX CONCURRENTLY IF EXISTS workloads_budget_flag_idx;
CREATE INDEX CONCURRENTLY workloads_budget_flag_idx ON workloads
    (((COALESCE(body->>'budget_cleanup_token', '') <> '' OR COALESCE(body->>'budget_settlement_pending', '') = 'true') IS TRUE));
ANALYZE workloads;
