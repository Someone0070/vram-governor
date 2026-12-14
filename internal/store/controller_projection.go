package store

import (
	"context"
	"encoding/json"
	"sort"
	"time"
	"vram-governor/internal/domain"
)

// WorkloadRevision has no JSON body. Polling must not deserialize unchanged metadata.
type WorkloadRevision struct {
	ID       string
	Revision uint64
}

type WorkloadOutcome struct {
	ID                    string
	Revision              uint64
	Status                domain.WorkloadStatus
	StartedAt, FinishedAt *time.Time
	Performance           *domain.ExecutionPerformance
}

// ControllerProjectionStore separates cheap invalidation from hydration.
// A nil ID list means queued, waiting or running admission work; an empty
// non-nil list is empty. Pending approvals cannot be scheduled or watched yet.
type ControllerProjectionStore interface {
	ListWorkloadRevisions(context.Context, []string) ([]WorkloadRevision, error)
	ListWorkloadOutcomes(context.Context, []string) ([]WorkloadOutcome, error)
	ListProgressWorkloadSamples(context.Context, time.Time, int) ([]*domain.Workload, error)
	ListPlannerWorkloadSamples(context.Context, time.Time, int) ([]*domain.Workload, error)
}

func (p *PostgresWorkloadStore) ListWorkloadRevisions(ctx context.Context, ids []string) ([]WorkloadRevision, error) {
	query := "SELECT id, COALESCE((body->>'revision')::bigint,0) FROM workloads WHERE status IN ('queued','waiting','running')"
	var args []any
	if ids != nil {
		query = "SELECT id, COALESCE((body->>'revision')::bigint,0) FROM workloads WHERE id = ANY($1)"
		args = append(args, ids)
	}
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WorkloadRevision
	for rows.Next() {
		var r WorkloadRevision
		if err := rows.Scan(&r.ID, &r.Revision); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *PostgresWorkloadStore) ListWorkloadOutcomes(ctx context.Context, ids []string) ([]WorkloadOutcome, error) {
	rows, err := p.db.QueryContext(ctx, "SELECT id, COALESCE((body->>'revision')::bigint,0), status, body->'started_at', body->'finished_at', body->'execution'->'performance' FROM workloads WHERE id = ANY($1)", ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WorkloadOutcome
	for rows.Next() {
		var r WorkloadOutcome
		var start, finish, performance []byte
		if err := rows.Scan(&r.ID, &r.Revision, &r.Status, &start, &finish, &performance); err != nil {
			return nil, err
		}
		for _, field := range []struct {
			raw   []byte
			value any
		}{{start, &r.StartedAt}, {finish, &r.FinishedAt}, {performance, &r.Performance}} {
			if len(field.raw) > 0 {
				if err := json.Unmarshal(field.raw, field.value); err != nil {
					return nil, err
				}
			}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Watchdog history needs only model, timing and first-token measurements.
// Evidence capacity bounds decode work even during a completion burst.
func (p *PostgresWorkloadStore) ListProgressWorkloadSamples(ctx context.Context, since time.Time, limit int) ([]*domain.Workload, error) {
	return p.listFilteredWorkloads(ctx, "SELECT jsonb_build_object('status',status,'created_at',created_at,'updated_at',updated_at,'started_at',body->'started_at','finished_at',body->'finished_at','request',jsonb_build_object('id',id,'adapter',body->'request'->'adapter','payload',jsonb_build_object('model',body->'request'->'payload'->'model')),'execution',jsonb_build_object('started_at',body->'execution'->'started_at','performance',body->'execution'->'performance')) FROM workloads WHERE (updated_at >= $1 OR created_at >= $1 OR finished_at >= $1) AND status IN ('succeeded','failed','cancelled','rejected') ORDER BY updated_at DESC, id DESC LIMIT $2", since, limit)
}

func (m *MemoryStore) ListWorkloadRevisions(ctx context.Context, ids []string) ([]WorkloadRevision, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []WorkloadRevision
	if ids != nil {
		for _, id := range ids {
			if w := m.workloads[id]; w != nil {
				out = append(out, WorkloadRevision{id, w.Revision})
			}
		}
	} else {
		for id, w := range m.workloads {
			if w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting || w.Status == domain.WorkloadRunning {
				out = append(out, WorkloadRevision{id, w.Revision})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
func (m *MemoryStore) ListWorkloadOutcomes(ctx context.Context, ids []string) ([]WorkloadOutcome, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []WorkloadOutcome
	for _, id := range ids {
		if w := m.workloads[id]; w != nil {
			r := WorkloadOutcome{ID: id, Revision: w.Revision, Status: w.Status, StartedAt: w.StartedAt, FinishedAt: w.FinishedAt}
			if w.StartedAt != nil {
				at := *w.StartedAt
				r.StartedAt = &at
			}
			if w.FinishedAt != nil {
				at := *w.FinishedAt
				r.FinishedAt = &at
			}
			if w.Execution != nil && w.Execution.Performance != nil {
				performance := *w.Execution.Performance
				r.Performance = &performance
			}
			out = append(out, r)
		}
	}
	return out, nil
}
func (m *MemoryStore) ListProgressWorkloadSamples(ctx context.Context, since time.Time, limit int) ([]*domain.Workload, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var candidates []*domain.Workload
	for _, w := range m.workloads {
		observed := w.UpdatedAt
		if w.CreatedAt.After(observed) {
			observed = w.CreatedAt
		}
		if w.FinishedAt != nil && w.FinishedAt.After(observed) {
			observed = *w.FinishedAt
		}
		terminal := w.Status == domain.WorkloadSucceeded || w.Status == domain.WorkloadFailed || w.Status == domain.WorkloadCancelled || w.Status == domain.WorkloadRejected
		if !observed.Before(since) && terminal {
			candidates = append(candidates, w)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].UpdatedAt.Equal(candidates[j].UpdatedAt) {
			return candidates[i].Request.ID > candidates[j].Request.ID
		}
		return candidates[i].UpdatedAt.After(candidates[j].UpdatedAt)
	})
	var out []*domain.Workload
	for _, w := range candidates[:min(max(0, limit), len(candidates))] {
		var payload struct{ Model string }
		_ = json.Unmarshal(w.Request.Payload, &payload)
		model, _ := json.Marshal(map[string]string{"model": payload.Model})
		row := &domain.Workload{Request: domain.WorkloadRequest{ID: w.Request.ID, Adapter: w.Request.Adapter, Payload: model}, Status: w.Status, CreatedAt: w.CreatedAt, UpdatedAt: w.UpdatedAt, StartedAt: w.StartedAt, FinishedAt: w.FinishedAt}
		if w.Execution != nil {
			row.Execution = &domain.ExecutionHandle{StartedAt: w.Execution.StartedAt, Performance: w.Execution.Performance}
		}
		out = append(out, cloneWorkload(row))
	}
	return out, nil
}

// Planner calibration retains an evidence-sized sample, not a replay of the
// finished workload journal. Strict finish cursors avoid decoding the last
// sample again when only live token progress wakes the controller.
func (p *PostgresWorkloadStore) ListPlannerWorkloadSamples(ctx context.Context, since time.Time, limit int) ([]*domain.Workload, error) {
	return p.listFilteredWorkloads(ctx, "SELECT body FROM workloads WHERE finished_at > $1 AND status IN ('succeeded','failed','cancelled','rejected') ORDER BY finished_at DESC, id DESC LIMIT $2", since, limit)
}
func (m *MemoryStore) ListPlannerWorkloadSamples(ctx context.Context, since time.Time, limit int) ([]*domain.Workload, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var rows []*domain.Workload
	for _, w := range m.workloads {
		if w.FinishedAt != nil && w.FinishedAt.After(since) {
			rows = append(rows, w)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].FinishedAt.Equal(*rows[j].FinishedAt) {
			return rows[i].Request.ID > rows[j].Request.ID
		}
		return rows[i].FinishedAt.After(*rows[j].FinishedAt)
	})
	var out []*domain.Workload
	for _, w := range rows[:min(max(0, limit), len(rows))] {
		out = append(out, cloneWorkload(w))
	}
	return out, nil
}
