CREATE SEQUENCE model_instance_generation;
CREATE TABLE model_instances (
 id text PRIMARY KEY,
 node_id text NOT NULL,
 spec jsonb NOT NULL,
 state text NOT NULL,
 created_at timestamptz NOT NULL,
 updated_at timestamptz NOT NULL,
 last_error text NOT NULL DEFAULT '',
 revision bigint NOT NULL,
 body jsonb NOT NULL
);
CREATE INDEX model_instances_node_state ON model_instances(node_id,state);
