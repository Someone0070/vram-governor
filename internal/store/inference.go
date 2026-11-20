package store

import (
	"context"
	"encoding/json"
	"time"
	"vram-governor/internal/domain"
)

// InferenceLookup uses the persisted request indexes without scanning history.
type InferenceLookup interface {
	FindInferenceWorkload(context.Context, string, string, string, time.Time) (*domain.Workload, error)
}

func (m *MemoryStore) FindInferenceWorkload(ctx context.Context, principal, edgeID, fingerprint string, now time.Time) (*domain.Workload, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var found *domain.Workload
	for _, w := range m.workloads {
		if w.Request.PrincipalID != principal {
			continue
		}
		match := edgeID != "" && inferenceEdgeMatch(w.Request, edgeID)
		if !match {
			match = fingerprint != "" && w.Request.RequestFingerprint == fingerprint && w.HeldUntil != nil && w.HeldUntil.After(now) && !w.HeldConsumed && (w.Status == domain.WorkloadRunning || w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting || w.Status == domain.WorkloadSucceeded)
		}
		if match && (found == nil || w.CreatedAt.After(found.CreatedAt)) {
			found = w
		}
	}
	if found == nil {
		return nil, ErrNotFound
	}
	return cloneWorkload(found), nil
}

func (p *PostgresWorkloadStore) FindInferenceWorkload(ctx context.Context, principal, edgeID, fingerprint string, now time.Time) (*domain.Workload, error) {
	var body []byte
	var err error
	if edgeID != "" {
		err = p.db.QueryRowContext(ctx, `SELECT body FROM workloads WHERE body->'request'->>'principal_id'=$1 AND (body->'request'->>'edge_request_id'=$2 OR body->'request'->'edge_request_ids' ? $2)`, principal, edgeID).Scan(&body)
		if err == nil {
			var w domain.Workload
			err = json.Unmarshal(body, &w)
			return &w, err
		}
		if translateSQLError(err) != ErrNotFound {
			return nil, err
		}
	}
	if fingerprint == "" {
		return nil, ErrNotFound
	}
	err = p.db.QueryRowContext(ctx, `SELECT body FROM workloads WHERE body->'request'->>'principal_id'=$1 AND body->'request'->>'request_fingerprint'=$2 AND (body->>'held_until')::timestamptz > $3 AND COALESCE((body->>'held_consumed')::boolean,false)=false AND status IN ('queued','waiting','running','succeeded') ORDER BY created_at DESC LIMIT 1`, principal, fingerprint, now).Scan(&body)
	if err != nil {
		return nil, translateSQLError(err)
	}
	var w domain.Workload
	if err = json.Unmarshal(body, &w); err != nil {
		return nil, err
	}
	if w.HeldUntil == nil || !w.HeldUntil.After(now) {
		return nil, ErrNotFound
	}
	return &w, nil
}

func inferenceEdgeMatch(req domain.WorkloadRequest, id string) bool {
	if req.EdgeRequestID == id {
		return true
	}
	for _, alias := range req.EdgeRequestIDs {
		if alias == id {
			return true
		}
	}
	return false
}

type InferenceRetention interface {
	ListInferenceRetention(context.Context) ([]*domain.Workload, error)
	CountHeldInference(context.Context, time.Time) (int, error)
}

func (m *MemoryStore) ListInferenceRetention(ctx context.Context) ([]*domain.Workload, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*domain.Workload
	for _, w := range m.workloads {
		if w.HeldUntil != nil || w.Request.EdgeRequestID != "" && (w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting || w.Status == domain.WorkloadRunning) {
			// The sweep only reads identity, status, creation and retention metadata.
			out = append(out, inferenceRetentionSummary(w))
		}
	}
	return out, nil
}
func (m *MemoryStore) CountHeldInference(ctx context.Context, now time.Time) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, w := range m.workloads {
		if w.HeldUntil != nil && w.HeldUntil.After(now) && !w.HeldConsumed {
			count++
		}
	}
	return count, nil
}

// ListInferenceRetention reads held and edge-attached rows. Each half of the
// UNION matches one partial index (held_until, active status); one OR across
// both made the planner scan the whole 7.5 GB table: 45 s per call on the
// scheduler loop, so admission ran only every ~42 s (2026-11-20). 10 ms now.
func (p *PostgresWorkloadStore) ListInferenceRetention(ctx context.Context) ([]*domain.Workload, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT jsonb_build_object('request', jsonb_build_object('id', id, 'edge_request_id', body->'request'->>'edge_request_id'), 'status', status, 'created_at', created_at, 'held_until', body->'held_until', 'held_consumed', body->'held_consumed') FROM workloads WHERE body->>'held_until' IS NOT NULL UNION SELECT jsonb_build_object('request', jsonb_build_object('id', id, 'edge_request_id', body->'request'->>'edge_request_id'), 'status', status, 'created_at', created_at, 'held_until', body->'held_until', 'held_consumed', body->'held_consumed') FROM workloads WHERE status IN ('queued','waiting','running') AND body->'request'->>'edge_request_id' IS NOT NULL AND COALESCE(body->'request'->>'edge_request_id','') <> ''`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*domain.Workload
	for rows.Next() {
		var b []byte
		if err = rows.Scan(&b); err != nil {
			return nil, err
		}
		var w domain.Workload
		if err = json.Unmarshal(b, &w); err != nil {
			return nil, err
		}
		out = append(out, &w)
	}
	return out, rows.Err()
}
func (p *PostgresWorkloadStore) CountHeldInference(ctx context.Context, now time.Time) (int, error) {
	var count int
	err := p.db.QueryRowContext(ctx, `SELECT count(*) FROM workloads WHERE body->>'held_until' IS NOT NULL AND (body->>'held_until')::timestamptz > $1 AND COALESCE((body->>'held_consumed')::boolean,false)=false`, now).Scan(&count)
	return count, err
}

// Keep outputs, prompts and replay events out of the retention inventory. A
// mutation fetches the authoritative full row only when a retention change is due.
func inferenceRetentionSummary(w *domain.Workload) *domain.Workload {
	out := &domain.Workload{Request: domain.WorkloadRequest{ID: w.Request.ID, EdgeRequestID: w.Request.EdgeRequestID}, Status: w.Status, CreatedAt: w.CreatedAt, HeldConsumed: w.HeldConsumed}
	if w.HeldUntil != nil {
		until := *w.HeldUntil
		out.HeldUntil = &until
	}
	return out
}
