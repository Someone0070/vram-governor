package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"sort"
	"time"
	"vram-governor/internal/planner"
)

type RuntimePlacementState struct {
	Paused       bool    `json:"paused"`
	StartSeconds float64 `json:"start_seconds"`
	StopSeconds  float64 `json:"stop_seconds"`
}

type PlannerRuntime struct {
	DiskMode     string                           `json:"disk_mode"`
	Objective    planner.Objective                `json:"objective"`
	Runtimes     map[string]RuntimePlacementState `json:"runtimes,omitempty"`
	Preferred    map[string]string                `json:"preferred,omitempty"`
	Mode         string                           `json:"mode"`
	LiveModels   []string                         `json:"live_models"`
	ShadowModels map[string]string                `json:"shadow_models"`
	Failures     map[string]int                   `json:"failures"`
}
type PlannerStep struct {
	Mechanism string            `json:"mechanism,omitempty"`
	Kind      string            `json:"kind"`
	Placement planner.Placement `json:"placement"`
}
type PlannerAction struct {
	FailureModel    string            `json:"failure_model,omitempty"`
	FailedPlacement string            `json:"failed_placement,omitempty"`
	Instances       map[string]string `json:"instances,omitempty"`
	ID              string            `json:"id"`
	PlanID          string            `json:"plan_id"`
	Action          planner.Action    `json:"action"`
	Steps           []PlannerStep     `json:"steps"`
	Next            int               `json:"next"`
	State           string            `json:"state"`
	StartedAt       time.Time         `json:"started_at"`
	FinishedAt      *time.Time        `json:"finished_at,omitempty"`
	Error           string            `json:"error,omitempty"`
	Parked          []string          `json:"parked"`
	Rollback        bool              `json:"rollback"`
}
type PlannerExecutorStore interface {
	CompletePlannerAction(context.Context, PlannerAction, PlannerRuntime) error
	ListScoredPlannerDecisions(context.Context) ([]PlannerDecision, error)
	GetPlannerRuntime(context.Context) (PlannerRuntime, error)
	SavePlannerRuntime(context.Context, PlannerRuntime) error
	SavePlannerAction(context.Context, PlannerAction) error
	ListPlannerActions(context.Context, bool, int) ([]PlannerAction, error)
}

func plannerCopy[T any](v T) T {
	b, _ := json.Marshal(v)
	var out T
	_ = json.Unmarshal(b, &out)
	return out
}
func (m *MemoryStore) GetPlannerRuntime(ctx context.Context) (PlannerRuntime, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.plannerRuntime == nil {
		return PlannerRuntime{}, ErrNotFound
	}
	return plannerCopy(*m.plannerRuntime), ctx.Err()
}
func (m *MemoryStore) SavePlannerRuntime(ctx context.Context, v PlannerRuntime) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	v = plannerCopy(v)
	m.plannerRuntime = &v
	return nil
}
func (m *MemoryStore) SavePlannerAction(ctx context.Context, v PlannerAction) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.plannerActions == nil {
		m.plannerActions = map[string]PlannerAction{}
	}
	if old, ok := m.plannerActions[v.ID]; ok && old.FinishedAt != nil {
		return nil
	}
	m.plannerActions[v.ID] = plannerCopy(v)
	return nil
}
func (m *MemoryStore) ListPlannerActions(ctx context.Context, pending bool, limit int) ([]PlannerAction, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []PlannerAction{}
	for _, v := range m.plannerActions {
		if !pending || v.FinishedAt == nil {
			out = append(out, plannerCopy(v))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].StartedAt.Equal(out[j].StartedAt) {
			return out[i].ID > out[j].ID
		}
		return out[i].StartedAt.After(out[j].StartedAt)
	})
	if !pending && len(out) > plannerLimit(limit) {
		out = out[:plannerLimit(limit)]
	}
	return out, ctx.Err()
}
func (p *PostgresWorkloadStore) GetPlannerRuntime(ctx context.Context) (PlannerRuntime, error) {
	var v PlannerRuntime
	var b []byte
	err := p.db.QueryRowContext(ctx, "SELECT body FROM planner_runtime WHERE id=1").Scan(&b)
	if err == sql.ErrNoRows {
		return v, ErrNotFound
	}
	if err != nil {
		return v, err
	}
	err = json.Unmarshal(b, &v)
	return v, err
}
func (p *PostgresWorkloadStore) SavePlannerRuntime(ctx context.Context, v PlannerRuntime) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = p.db.ExecContext(ctx, "INSERT INTO planner_runtime(id,body) VALUES(1,$1) ON CONFLICT(id) DO UPDATE SET body=EXCLUDED.body", b)
	return err
}
func (p *PostgresWorkloadStore) SavePlannerAction(ctx context.Context, v PlannerAction) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	a, err := json.Marshal(v.Action)
	if err != nil {
		return err
	}
	_, err = p.db.ExecContext(ctx, `INSERT INTO planner_actions(id,plan_id,action,state,started_at,finished_at,error,body) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(id) DO UPDATE SET state=EXCLUDED.state,finished_at=EXCLUDED.finished_at,error=EXCLUDED.error,body=EXCLUDED.body WHERE planner_actions.finished_at IS NULL`, v.ID, v.PlanID, a, v.State, v.StartedAt, v.FinishedAt, v.Error, b)
	return err
}
func (p *PostgresWorkloadStore) ListPlannerActions(ctx context.Context, pending bool, limit int) ([]PlannerAction, error) {
	query := "SELECT body FROM planner_actions"
	if pending {
		query += " WHERE finished_at IS NULL"
	}
	query += " ORDER BY started_at DESC,id DESC"
	if !pending {
		query += " LIMIT $1"
	}
	var args []any
	if !pending {
		args = append(args, plannerLimit(limit))
	}
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []PlannerAction{}
	for rows.Next() {
		var b []byte
		var v PlannerAction
		if err = rows.Scan(&b); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(b, &v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
