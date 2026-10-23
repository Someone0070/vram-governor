-- Runtime pack actions use node_commands as their durable idempotency and
-- progress ledger. This index supports the per-node latest-state projection.
CREATE INDEX IF NOT EXISTS node_commands_runtime_packs_idx
    ON node_commands(node_id, created_at DESC)
    WHERE body->>'command' IN ('install_pack', 'remove_pack');
