CREATE TABLE planner_decisions (
 id text PRIMARY KEY,
 at timestamptz NOT NULL,
 snapshot_digest text NOT NULL,
 plan jsonb NOT NULL,
 keep_makespan double precision NOT NULL,
 predicted_makespan double precision NOT NULL,
 actions jsonb NOT NULL,
 reasons jsonb NOT NULL,
 actual_finished_at timestamptz,
 body jsonb NOT NULL
);
CREATE INDEX planner_decisions_at ON planner_decisions(at DESC,id DESC);
CREATE INDEX planner_decisions_pending ON planner_decisions(at) WHERE actual_finished_at IS NULL;
