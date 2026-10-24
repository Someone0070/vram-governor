-- Join code details for the admin list: a short readable prefix and the node
-- that consumed the code. Metadata-only ALTERs on a tiny table.
SET lock_timeout = '120s';
ALTER TABLE node_join_codes ADD COLUMN IF NOT EXISTS code_prefix TEXT;
ALTER TABLE node_join_codes ADD COLUMN IF NOT EXISTS used_node_id TEXT;
