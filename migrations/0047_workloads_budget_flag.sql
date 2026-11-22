-- No lock timeout: CONCURRENTLY and ANALYZE take only SHARE UPDATE EXCLUSIVE,
-- which never blocks reads or writes, but can wait behind another ANALYZE (the
-- first deploy failed on a 60 s timeout exactly there, 2026-11-22).
SET lock_timeout = 0;

-- The admission scan's budget clause as ONE indexed boolean expression, written
-- exactly as ListControllerWorkloads / ListBudgetIntentWorkloads query it. The
-- index's statistics let the planner see that almost no row matches; without it
-- the clause was estimated at every row and each admission pass scanned the whole
-- table after a cold restart (25 s+, GPUs idle; 2026-11-21). CONCURRENTLY: the
-- live controller keeps writing while it builds.
CREATE INDEX CONCURRENTLY IF NOT EXISTS workloads_budget_flag_idx ON workloads
    (((COALESCE(body->>'budget_cleanup_token', '') <> '' OR COALESCE(body->>'budget_settlement_pending', '') = 'true') IS TRUE));
ANALYZE workloads;
