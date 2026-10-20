package store

import (
	"context"
	"encoding/json"
	"sort"
)

func (m *MemoryStore) CompletePlannerAction(ctx context.Context, a PlannerAction, v PlannerRuntime) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.plannerActions == nil {
		m.plannerActions = map[string]PlannerAction{}
	}
	if old, ok := m.plannerActions[a.ID]; ok && old.FinishedAt != nil {
		return nil
	}
	m.plannerActions[a.ID] = plannerCopy(a)
	v = plannerCopy(v)
	m.plannerRuntime = &v
	return nil
}
func (p *PostgresWorkloadStore) CompletePlannerAction(ctx context.Context, a PlannerAction, v PlannerRuntime) error {
	action, err := json.Marshal(a)
	if err != nil {
		return err
	}
	runtime, err := json.Marshal(v)
	if err != nil {
		return err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, "UPDATE planner_actions SET state=$2,finished_at=$3,error=$4,body=$5 WHERE id=$1 AND finished_at IS NULL", a.ID, a.State, a.FinishedAt, a.Error, action)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	if _, err = tx.ExecContext(ctx, "INSERT INTO planner_runtime(id,body) VALUES(1,$1) ON CONFLICT(id) DO UPDATE SET body=EXCLUDED.body", runtime); err != nil {
		return err
	}
	return tx.Commit()
}
func (m *MemoryStore) ListScoredPlannerDecisions(ctx context.Context) ([]PlannerDecision, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []PlannerDecision{}
	for _, d := range m.plannerDecisions {
		if d.Mode != "live" && d.ActualSeconds != nil && *d.ActualSeconds > 0 && d.FailedJobs == 0 {
			out = append(out, copyPlanner(d))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].At.Equal(out[j].At) {
			return out[i].ID > out[j].ID
		}
		return out[i].At.After(out[j].At)
	})
	if len(out) > 50 {
		out = out[:50]
	}
	return out, ctx.Err()
}
func (p *PostgresWorkloadStore) ListScoredPlannerDecisions(ctx context.Context) ([]PlannerDecision, error) {
	return p.plannerRows(ctx, `SELECT body FROM planner_decisions WHERE actual_finished_at IS NOT NULL AND COALESCE(body->>'mode','shadow') <> 'live' AND (body->>'actual_seconds')::double precision > 0 AND COALESCE((body->>'failed_jobs')::integer,0)=0 ORDER BY at DESC,id DESC LIMIT 50`)
}
