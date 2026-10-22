-- Capability advertisements reduce one node's switch_runtime_profile history per
-- target; without this the filter decoded every command body of the node.
CREATE INDEX IF NOT EXISTS node_commands_node_command ON node_commands (node_id, (body->>'command'), created_at);
ANALYZE node_commands;
