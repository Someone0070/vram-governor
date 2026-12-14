-- History keysets need id as a deterministic timestamp tie breaker.
CREATE INDEX IF NOT EXISTS workloads_finished_history ON workloads (created_at DESC, id DESC)
 WHERE status IN ('succeeded','failed','cancelled','rejected');
CREATE INDEX IF NOT EXISTS workloads_owner_finished_history ON workloads (owner_id, created_at DESC, id DESC)
 WHERE status IN ('succeeded','failed','cancelled','rejected');
CREATE INDEX IF NOT EXISTS workloads_plane_owner_history ON workloads ((body->'request'->>'plane'), owner_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS workloads_target_active_summary ON workloads ((body->'request'->>'pinned_target_id'), owner_id, status)
 WHERE status IN ('queued','waiting','running');
CREATE INDEX IF NOT EXISTS workloads_creator_batch_summary ON workloads ((body->'request'->>'batch_id'), (body->'request'->>'plane'), owner_id);
CREATE INDEX IF NOT EXISTS workloads_active_summary ON workloads (created_at DESC, id DESC)
 WHERE status NOT IN ('succeeded','failed','cancelled','rejected');
CREATE INDEX IF NOT EXISTS workloads_plan_assignment_summary ON workloads ((body->'plan'->>'accelerator_id'))
 WHERE status IN ('queued','waiting','running','pending_approval');
CREATE INDEX IF NOT EXISTS workloads_decision_assignment_summary ON workloads ((body->'decision'->>'accelerator_id'))
 WHERE status IN ('queued','waiting','running','pending_approval');
CREATE INDEX IF NOT EXISTS workloads_plane_owner_active_summary ON workloads ((body->'request'->>'plane'), owner_id, status)
 WHERE status IN ('queued','waiting','running');
