-- Runtime pack actions use node_commands as their durable idempotency and
-- progress ledger. This index supports the per-node latest-state projection.
-- CONCURRENTLY: node_commands is written constantly; a plain build would
-- block those writes. It waits for running transactions, so allow minutes.
SET lock_timeout = '120s';
DROP INDEX CONCURRENTLY IF EXISTS node_commands_runtime_packs_idx;
CREATE INDEX CONCURRENTLY IF NOT EXISTS node_commands_runtime_packs_idx
    ON node_commands(node_id, created_at DESC)
    WHERE body->>'command' IN ('install_pack', 'remove_pack');
