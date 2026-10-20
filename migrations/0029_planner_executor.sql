CREATE TABLE IF NOT EXISTS planner_runtime (id integer PRIMARY KEY CHECK (id = 1), body jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS planner_actions (id text PRIMARY KEY, plan_id text NOT NULL REFERENCES planner_decisions(id), action jsonb NOT NULL, state text NOT NULL, started_at timestamptz NOT NULL, finished_at timestamptz, error text NOT NULL DEFAULT '', body jsonb NOT NULL);
CREATE INDEX IF NOT EXISTS planner_actions_recent ON planner_actions(started_at DESC, id);
CREATE INDEX IF NOT EXISTS planner_actions_pending ON planner_actions(state) WHERE finished_at IS NULL;
