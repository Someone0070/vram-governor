package workloads

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/trace"
)

type plannerCachedHistoryKey struct{}

type runtimeSample struct {
	key, target string
	seconds     float64
}

// plannerHistory reads terminal trace pages only. Open rows are supplied by the
// revision cache, so inclusive history cursors never fetch queued image bodies.
func (m *Manager) plannerHistory(ctx context.Context, active map[string]trace.Record) ([]trace.Record, error) {
	m.planner.historyMu.Lock()
	defer m.planner.historyMu.Unlock()
	m.planner.mu.Lock()
	since := m.planner.historyAfter
	m.planner.mu.Unlock()
	capacity := m.plannerEvidenceCapacity()
	var recent []*domain.Workload
	if cachedOnly, _ := ctx.Value(plannerCachedHistoryKey{}).(bool); cachedOnly {
		// RAMHints owns a separate bounded history walk for this operation.
	} else if projected, ok := m.store.(store.ControllerProjectionStore); ok {
		var err error
		recent, err = projected.ListPlannerWorkloadSamples(ctx, since, capacity)
		if err != nil {
			return nil, err
		}
	} else if backing, ok := m.store.(store.TraceStore); ok {
		err := trace.Walk(ctx, backing, since, time.Now(), func(row store.TraceRow) error {
			recent = append(recent, row.Workload)
			// Bound full bodies to a trace page's worth of observations.
			if len(recent) >= trace.PageSize {
				m.rememberPlannerHistory(recent, capacity)
				recent = nil
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	} else {
		var err error
		recent, err = m.store.ListRecentWorkloads(ctx, since)
		if err != nil {
			return nil, err
		}
	}
	m.rememberPlannerHistory(recent, capacity)
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	out := make([]trace.Record, 0, len(m.planner.historyRows)+len(active))
	for id, r := range m.planner.historyRows {
		if _, open := active[id]; !open {
			out = append(out, r)
		}
	}
	for _, r := range active {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Arrival.Equal(out[j].Arrival) {
			return out[i].ID < out[j].ID
		}
		return out[i].Arrival.Before(out[j].Arrival)
	})
	return out, nil
}

func (m *Manager) rememberPlannerHistory(rows []*domain.Workload, capacity int) {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	if m.planner.historyRows == nil {
		m.planner.historyRows = map[string]trace.Record{}
		m.planner.jobMeasurements = map[string]domain.ExecutionPerformance{}
		m.planner.runtimeFacts = map[string]runtimeSample{}
		m.planner.historyRevisions = map[string]uint64{}
	}
	for _, w := range rows {
		// Trace history is ordered by finish time, not mutable update time.
		if w.FinishedAt == nil {
			continue
		}
		if w.FinishedAt.After(m.planner.historyAfter) {
			m.planner.historyAfter = *w.FinishedAt
		}
		id := w.Request.ID
		if revision, ok := m.planner.historyRevisions[id]; ok && revision == w.Revision {
			continue
		}
		r := trace.FromRow(store.TraceRow{Workload: w})
		if w.Status == domain.WorkloadSucceeded && w.Execution != nil && w.Execution.Performance != nil {
			p := *w.Execution.Performance
			normalizeWallClockPerformance(&p)
			if m.planner.jobMeasurements == nil {
				m.planner.jobMeasurements = map[string]domain.ExecutionPerformance{}
			}
			m.planner.jobMeasurements[id] = p
			m.planner.capViews = nil
		}
		m.planner.historyRows[id] = r
		m.planner.historyRevisions[id] = w.Revision
		if runtimeClass(w.Request.Adapter) != "" && w.Status == domain.WorkloadSucceeded && w.StartedAt != nil {
			m.planner.runtimeFacts[id] = runtimeSample{runtimeHistoryKey(w), r.TargetID, w.FinishedAt.Sub(*w.StartedAt).Seconds()}
		}
	}
	ordered := make([]trace.Record, 0, len(m.planner.historyRows))
	for _, r := range m.planner.historyRows {
		ordered = append(ordered, r)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Arrival.Equal(ordered[j].Arrival) {
			return ordered[i].ID < ordered[j].ID
		}
		return ordered[i].Arrival.Before(ordered[j].Arrival)
	})
	for _, r := range ordered[:max(0, len(ordered)-capacity)] {
		delete(m.planner.historyRows, r.ID)
		delete(m.planner.jobMeasurements, r.ID)
		delete(m.planner.historyRevisions, r.ID)
		delete(m.planner.runtimeFacts, r.ID)
	}
}

func plannerFactDigest(v any) string {
	b, _ := json.Marshal(v)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

type plannerRatio struct {
	at    time.Time
	ratio float64
}

// Decision age, rather than completion/arrival order, controls eviction. Late
// scores cannot pin old evidence forever. Caller holds planner.mu.
func (m *Manager) rememberPlannerRatioLocked(id string, at time.Time, ratio float64, capacity int) {
	if m.planner.scatterEvidence == nil {
		m.planner.scatterEvidence = map[string]plannerRatio{}
	}
	if id != "" {
		m.planner.scatterEvidence[id] = plannerRatio{at, ratio}
	}
	ids := make([]string, 0, len(m.planner.scatterEvidence))
	for id := range m.planner.scatterEvidence {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		a, b := m.planner.scatterEvidence[ids[i]], m.planner.scatterEvidence[ids[j]]
		if a.at.Equal(b.at) {
			return ids[i] < ids[j]
		}
		return a.at.Before(b.at)
	})
	if len(ids) > capacity {
		for _, id := range ids[:len(ids)-capacity] {
			delete(m.planner.scatterEvidence, id)
		}
		ids = ids[len(ids)-capacity:]
	}
	m.planner.scatterRatios = make([]float64, 0, len(ids))
	for _, id := range ids {
		m.planner.scatterRatios = append(m.planner.scatterRatios, m.planner.scatterEvidence[id].ratio)
	}
}
