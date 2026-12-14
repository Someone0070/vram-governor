package store

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	"vram-governor/internal/domain"
)

// TraceReservation contains only scheduling facts, never backend material.
// It is stored alongside the workload body and survives projection updates.
type TraceReservation struct {
	SharedObserved bool       `json:"shared_observed,omitempty"`
	AdmittedAt     time.Time  `json:"admitted_at"`
	ReleasedAt     *time.Time `json:"released_at,omitempty"`
	Model          string     `json:"model"`
	TargetID       string     `json:"target_id"`
	AcceleratorIDs []string   `json:"accelerator_ids"`
	Concurrency    int        `json:"concurrency"`
}

type TraceRow struct {
	Workload     *domain.Workload
	Reservations []TraceReservation
}

type TraceCursor struct {
	FinishedAt time.Time
	ID         string
}

// TraceStore bounds history reads by a time range and a keyset cursor.
// Active inventory is separate so old queued work is included.
type TraceStore interface {
	ListTracePage(context.Context, time.Time, time.Time, TraceCursor, int) ([]TraceRow, error)
	ListFleetActive(context.Context) ([]TraceRow, error)
	ListFleetAnchors(context.Context, time.Time, []string) ([]TraceRow, error)
	ListFleetLoads(context.Context, time.Time, time.Time) ([]*domain.ResidencyTransition, error)
	RecordTraceAdmission(context.Context, string, TraceReservation) error
	RecordTraceRelease(context.Context, string, time.Time) error
	RecordTraceShared(context.Context, string) error
}

func traceLimit(n int) int {
	if n <= 0 || n > 500 {
		return 500
	}
	return n
}

// traceBodySQL is a finished workload as trace history needs it: no payload,
// outputs or opaque material, with the trace card computed in SQL. Full bodies
// of a day of bulk jobs (36k-token prompts) took the controller past its 2.5 GB
// limit 16 times in 12 minutes (2026-11-17).
const traceBodySQL = `CASE WHEN body ? 'payload_retention' THEN body #- '{request,payload}' ELSE ((body - ARRAY['output_refs','outputs','output','results','result','transcripts','transcript','artifacts','artifact_data','inline_output','stream_output','resume_delivered']) #- '{request,payload}' #- '{plan,material}' #- '{execution,opaque}') || jsonb_build_object('payload_retention', jsonb_build_object('trace_card', ` + workloadTraceCardSQL + `)) END`

func (p *PostgresWorkloadStore) ListTracePage(ctx context.Context, since, until time.Time, cursor TraceCursor, limit int) ([]TraceRow, error) {
	return p.traceRows(ctx, `SELECT `+traceBodySQL+`, trace_facts FROM workloads WHERE finished_at >= $1 AND finished_at < $2 AND (finished_at, id) > ($3, $4) AND status IN ('succeeded','failed','cancelled','rejected') ORDER BY finished_at, id LIMIT $5`, since, until, cursor.FinishedAt, cursor.ID, traceLimit(limit))
}
func (p *PostgresWorkloadStore) ListFleetActive(ctx context.Context) ([]TraceRow, error) {
	return p.traceRows(ctx, `SELECT body, trace_facts FROM workloads WHERE status IN ('queued','waiting','pending_approval','running') AND COALESCE(body->>'cancellation_owner', '') = '' ORDER BY created_at, id`)
}
func (p *PostgresWorkloadStore) traceRows(ctx context.Context, query string, args ...any) ([]TraceRow, error) {
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []TraceRow{}
	for rows.Next() {
		var body, facts []byte
		if err := rows.Scan(&body, &facts); err != nil {
			return nil, err
		}
		var w domain.Workload
		var reservations []TraceReservation
		if err := json.Unmarshal(body, &w); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(facts, &reservations); err != nil {
			return nil, err
		}
		out = append(out, TraceRow{&w, reservations})
	}
	return out, rows.Err()
}
func (p *PostgresWorkloadStore) RecordTraceAdmission(ctx context.Context, id string, fact TraceReservation) error {
	body, err := json.Marshal([]TraceReservation{fact})
	if err != nil {
		return err
	}
	// Retry-safe for the same admission, including controller recovery.
	_, err = p.db.ExecContext(ctx, `UPDATE workloads SET trace_facts = trace_facts || $2::jsonb WHERE id = $1 AND NOT trace_facts @> $2::jsonb`, id, body)
	return err
}
func (p *PostgresWorkloadStore) RecordTraceRelease(ctx context.Context, id string, at time.Time) error {
	_, err := p.db.ExecContext(ctx, `UPDATE workloads SET trace_facts = (SELECT COALESCE(jsonb_agg(CASE WHEN value->>'released_at' IS NULL THEN value || jsonb_build_object('released_at', $2::timestamptz) ELSE value END ORDER BY ord), '[]'::jsonb) FROM jsonb_array_elements(trace_facts) WITH ORDINALITY AS facts(value, ord)) WHERE id = $1`, id, at)
	return err
}
func (p *PostgresWorkloadStore) ListFleetLoads(ctx context.Context, since, until time.Time) ([]*domain.ResidencyTransition, error) {
	return p.listFilteredTransitions(ctx, `SELECT body FROM residency_transitions WHERE finished_at >= $1 AND finished_at < $2 ORDER BY finished_at, id`, since, until)
}

func (m *MemoryStore) RecordTraceAdmission(ctx context.Context, id string, fact TraceReservation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.workloads[id]; !ok {
		return ErrNotFound
	}
	if m.traceFacts == nil {
		m.traceFacts = map[string][]TraceReservation{}
	}
	for _, existing := range m.traceFacts[id] {
		if existing.AdmittedAt.Equal(fact.AdmittedAt) {
			return nil
		}
	}
	fact.AcceleratorIDs = append([]string(nil), fact.AcceleratorIDs...)
	if fact.ReleasedAt != nil {
		at := *fact.ReleasedAt
		fact.ReleasedAt = &at
	}
	m.traceFacts[id] = append(m.traceFacts[id], fact)
	m.indexTraceWorkloadLocked(m.workloads[id], m.workloads[id])
	return nil
}
func (m *MemoryStore) RecordTraceRelease(ctx context.Context, id string, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.traceFacts[id] {
		if m.traceFacts[id][i].ReleasedAt == nil {
			end := at
			m.traceFacts[id][i].ReleasedAt = &end
		}
	}
	return nil
}
func (m *MemoryStore) traceRowLocked(w *domain.Workload) TraceRow {
	body, _ := json.Marshal(m.traceFacts[w.Request.ID])
	var facts []TraceReservation
	_ = json.Unmarshal(body, &facts)
	return TraceRow{cloneWorkload(w), facts}
}
func (m *MemoryStore) ListTracePage(ctx context.Context, since, until time.Time, cursor TraceCursor, limit int) ([]TraceRow, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []TraceRow{}
	for _, key := range reportWindow(m.reporting.terminal, since, until, cursor, traceLimit(limit)) {
		out = append(out, m.traceRowLocked(m.workloads[key.ID]))
	}
	return out, ctx.Err()
}
func (m *MemoryStore) ListFleetActive(ctx context.Context) ([]TraceRow, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []TraceRow{}
	for id := range m.reporting.active {
		out = append(out, m.traceRowLocked(m.workloads[id]))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Workload.Request.ID < out[j].Workload.Request.ID })
	return out, ctx.Err()
}
func (m *MemoryStore) ListFleetLoads(ctx context.Context, since, until time.Time) ([]*domain.ResidencyTransition, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []*domain.ResidencyTransition{}
	for _, key := range reportWindow(m.reporting.loads, since, until, TraceCursor{}, 0) {
		out = append(out, cloneTransition(m.transitions[key.ID]))
	}
	return out, ctx.Err()
}
func terminalWorkloadStatus(s domain.WorkloadStatus) bool {
	return s == domain.WorkloadSucceeded || s == domain.WorkloadFailed || s == domain.WorkloadCancelled || s == domain.WorkloadRejected
}

// Each card lookup is a bounded index seek, including predecessor jobs outside
// the selected window. This avoids losing a switch across the window boundary.
func (p *PostgresWorkloadStore) ListFleetAnchors(ctx context.Context, since time.Time, cards []string) ([]TraceRow, error) {
	out := []TraceRow{}
	seen := map[string]bool{}
	for _, card := range cards {
		rows, err := p.traceRows(ctx, `SELECT w.body, w.trace_facts FROM (SELECT workload_id FROM workload_trace_cards WHERE card_id = $1 AND finished_at < $2 ORDER BY finished_at DESC, workload_id LIMIT 1) AS anchor JOIN workloads w ON w.id = anchor.workload_id`, card, since)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if !seen[row.Workload.Request.ID] {
				out = append(out, row)
				seen[row.Workload.Request.ID] = true
			}
		}
	}
	return out, nil
}
func (m *MemoryStore) ListFleetAnchors(ctx context.Context, since time.Time, cards []string) ([]TraceRow, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []TraceRow{}
	seen := map[string]bool{}
	for _, card := range cards {
		index := m.reporting.cards[card]
		pos := sort.Search(len(index), func(i int) bool { return !index[i].FinishedAt.Before(since) }) - 1
		if pos < 0 {
			continue
		}
		// Equal completion times use ascending workload ID, matching the SQL seek.
		at := index[pos].FinishedAt
		pos = sort.Search(pos+1, func(i int) bool { return !index[i].FinishedAt.Before(at) })
		id := index[pos].ID
		if !seen[id] {
			out = append(out, m.traceRowLocked(m.workloads[id]))
			seen[id] = true
		}
	}
	return out, ctx.Err()
}

// Sharing can begin after a request's admission. Keep that observation separate
// from concurrency at start, which must remain the original measured count.
func (p *PostgresWorkloadStore) RecordTraceShared(ctx context.Context, id string) error {
	_, err := p.db.ExecContext(ctx, `UPDATE workloads SET trace_facts = (SELECT COALESCE(jsonb_agg(CASE WHEN value->>'released_at' IS NULL THEN value || jsonb_build_object('shared_observed', true) ELSE value END ORDER BY ord), '[]'::jsonb) FROM jsonb_array_elements(trace_facts) WITH ORDINALITY AS facts(value, ord)) WHERE id = $1`, id)
	return err
}
func (m *MemoryStore) RecordTraceShared(ctx context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.traceFacts[id] {
		if m.traceFacts[id][i].ReleasedAt == nil {
			m.traceFacts[id][i].SharedObserved = true
		}
	}
	return ctx.Err()
}
