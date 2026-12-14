package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"
	"vram-governor/internal/planner"
)

type PlannerDecision struct {
	Mode                   string           `json:"mode,omitempty"`
	ID                     string           `json:"id"`
	At                     time.Time        `json:"at"`
	SnapshotDigest         string           `json:"snapshot_digest"`
	Plan                   planner.Plan     `json:"plan"`
	KeepMakespan           float64          `json:"keep_makespan"`
	PredictedMakespan      float64          `json:"predicted_makespan"`
	Actions                []planner.Action `json:"actions"`
	Reasons                []string         `json:"reasons"`
	JobIDs                 []string         `json:"job_ids"`
	ActualFinishedAt       *time.Time       `json:"actual_finished_at,omitempty"`
	ActualSeconds          *float64         `json:"actual_seconds,omitempty"`
	PredictionErrorSeconds *float64         `json:"prediction_error_seconds,omitempty"`
	FailedJobs             int              `json:"failed_jobs"`
}
type PlannerStore interface {
	SavePlannerDecision(context.Context, PlannerDecision) error
	ListPlannerDecisions(context.Context, time.Time, int) ([]PlannerDecision, error)
	ListPendingPlannerDecisions(context.Context) ([]PlannerDecision, error)
	ScorePlannerDecision(context.Context, string, time.Time, float64, int) error
}

func copyPlanner(v PlannerDecision) PlannerDecision {
	b, _ := json.Marshal(v)
	var c PlannerDecision
	_ = json.Unmarshal(b, &c)
	return c
}
func (m *MemoryStore) SavePlannerDecision(ctx context.Context, v PlannerDecision) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if v.ID == "" || v.At.IsZero() {
		return fmt.Errorf("planner id and time required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.plannerDecisions == nil {
		m.plannerDecisions = map[string]PlannerDecision{}
	}
	if _, ok := m.plannerDecisions[v.ID]; !ok {
		m.plannerDecisions[v.ID] = copyPlanner(v)
	}
	return nil
}
func plannerLimit(n int) int {
	if n <= 0 || n > 1000 {
		return 1000
	}
	return n
}
func (m *MemoryStore) ListPlannerDecisions(ctx context.Context, since time.Time, limit int) ([]PlannerDecision, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []PlannerDecision{}
	for _, v := range m.plannerDecisions {
		if !v.At.Before(since) {
			out = append(out, copyPlanner(v))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].At.Equal(out[j].At) {
			return out[i].ID > out[j].ID
		}
		return out[i].At.After(out[j].At)
	})
	if limit >= 0 && len(out) > plannerLimit(limit) {
		out = out[:plannerLimit(limit)]
	}
	return out, ctx.Err()
}
func (m *MemoryStore) ListPendingPlannerDecisions(ctx context.Context) ([]PlannerDecision, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []PlannerDecision{}
	for _, v := range m.plannerDecisions {
		if v.ActualFinishedAt == nil {
			out = append(out, copyPlanner(v))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, ctx.Err()
}
func (m *MemoryStore) ScorePlannerDecision(ctx context.Context, id string, at time.Time, seconds float64, failed int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.plannerDecisions[id]
	if !ok {
		return ErrNotFound
	}
	if v.ActualFinishedAt != nil {
		return nil
	}
	v.ActualFinishedAt = &at
	v.ActualSeconds = &seconds
	delta := seconds - v.PredictedMakespan
	v.PredictionErrorSeconds = &delta
	v.FailedJobs = failed
	m.plannerDecisions[id] = copyPlanner(v)
	return nil
}
func (p *PostgresWorkloadStore) SavePlannerDecision(ctx context.Context, v PlannerDecision) error {
	if v.ID == "" || v.At.IsZero() {
		return fmt.Errorf("planner id and time required")
	}
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	plan, err := json.Marshal(v.Plan)
	if err != nil {
		return err
	}
	actions, _ := json.Marshal(v.Actions)
	reasons, _ := json.Marshal(v.Reasons)
	_, err = p.db.ExecContext(ctx, `INSERT INTO planner_decisions(id,at,snapshot_digest,plan,keep_makespan,predicted_makespan,actions,reasons,body) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT(id) DO NOTHING`, v.ID, v.At, v.SnapshotDigest, plan, v.KeepMakespan, v.PredictedMakespan, actions, reasons, body)
	return err
}
func (p *PostgresWorkloadStore) plannerRows(ctx context.Context, query string, args ...any) ([]PlannerDecision, error) {
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []PlannerDecision{}
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var v PlannerDecision
		if err := json.Unmarshal(b, &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
func (p *PostgresWorkloadStore) ListPlannerDecisions(ctx context.Context, since time.Time, limit int) ([]PlannerDecision, error) {
	if limit < 0 {
		return p.plannerRows(ctx, `SELECT body FROM planner_decisions WHERE at >= $1 ORDER BY at DESC,id DESC`, since)
	}
	return p.plannerRows(ctx, `SELECT body FROM planner_decisions WHERE at >= $1 ORDER BY at DESC,id DESC LIMIT $2`, since, plannerLimit(limit))
}
func (p *PostgresWorkloadStore) ListPendingPlannerDecisions(ctx context.Context) ([]PlannerDecision, error) {
	return p.plannerRows(ctx, `SELECT body FROM planner_decisions WHERE actual_finished_at IS NULL ORDER BY at,id`)
}
func (p *PostgresWorkloadStore) ScorePlannerDecision(ctx context.Context, id string, at time.Time, seconds float64, failed int) error {
	_, err := p.db.ExecContext(ctx, `UPDATE planner_decisions SET actual_finished_at=$2,body=body || jsonb_build_object('actual_finished_at',$2::timestamptz,'actual_seconds',$3::double precision,'prediction_error_seconds',$3::double precision-predicted_makespan,'failed_jobs',$4::integer) WHERE id=$1 AND actual_finished_at IS NULL`, id, at, seconds, failed)
	return err
}
