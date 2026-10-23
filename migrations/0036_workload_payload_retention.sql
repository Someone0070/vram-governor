-- Bounded terminal payload retention scans. Finished timestamps stay in the
-- authoritative JSON body (RFC 3339 UTC text, which sorts as text; a
-- timestamptz cast is not immutable and cannot be indexed) and active rows
-- never enter this index.
-- CREATE INDEX CONCURRENTLY does not block writers but waits for running
-- transactions; a short lock_timeout cancelled it on a busy controller.
SET lock_timeout = '120s';
DROP INDEX CONCURRENTLY IF EXISTS workloads_payload_retention_order_idx;
DROP INDEX CONCURRENTLY IF EXISTS planner_decisions_mode_latest_idx;
CREATE OR REPLACE FUNCTION workload_payload_content_bytes(value jsonb)
RETURNS bigint
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    WITH RECURSIVE nodes(item) AS (
        SELECT value
        UNION ALL
        SELECT child.item
        FROM nodes parent
        CROSS JOIN LATERAL (
            SELECT parent.item->'text' AS item
             WHERE jsonb_typeof(parent.item) = 'object' AND parent.item ? 'text'
            UNION ALL
            SELECT parent.item->'content' AS item
             WHERE jsonb_typeof(parent.item) = 'object' AND parent.item ? 'content'
            UNION ALL
            SELECT element.item
            FROM jsonb_array_elements(CASE WHEN jsonb_typeof(parent.item) = 'array' THEN parent.item ELSE '[]'::jsonb END) element(item)
        ) child
    )
    SELECT COALESCE(sum(octet_length(item #>> '{}')), 0)
    FROM nodes
    WHERE jsonb_typeof(item) = 'string'
$$;

CREATE INDEX CONCURRENTLY IF NOT EXISTS workloads_payload_retention_order_idx
    ON workloads ((body->>'finished_at'), id)
    WHERE status IN ('succeeded','failed','cancelled','rejected')
      AND body->>'held_until' IS NULL
      AND body->'payload_retention' IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS planner_decisions_mode_latest_idx
    ON planner_decisions ((COALESCE(body->>'mode','')), at DESC, id DESC);
