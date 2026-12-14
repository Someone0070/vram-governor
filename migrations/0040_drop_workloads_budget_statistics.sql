-- workloads_budget_exprs (0030) made every ANALYZE of workloads evaluate two
-- body->> expressions over the sample, detoasting and retaining each full
-- request body (base64 images, ~85 kB avg, up to 2.3 MB). Auto-ANALYZE grew to
-- 6-7 GB and froze the 8 GB controller host twice on 2026-10-24; without it a
-- full ANALYZE peaks at ~160 MB. The partial indexes from 0030 are chosen
-- without it (controller scan 0.1 ms, budget intent scan 0.01 ms, EXPLAIN on
-- production). Never put extended statistics on expressions over large jsonb.
SET lock_timeout = '120s';
DROP STATISTICS IF EXISTS workloads_budget_exprs;
