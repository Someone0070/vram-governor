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

type runtimeSample struct {
	key, target string
	seconds     float64
}

// Keep only content-free facts, read updated rows inclusively, and evict older
// facts when the current fleet/queue working set shrinks. No plan is retained.
func (m *Manager) plannerHistory(ctx context.Context, open int) ([]trace.Record, error) {
	m.planner.historyMu.Lock()
	defer m.planner.historyMu.Unlock()
	m.planner.mu.Lock()
	since := m.planner.historyAfter
	m.planner.mu.Unlock()
	recent, err := m.store.ListRecentWorkloads(ctx, since)
	if err != nil {
		return nil, err
	}
	capacity := m.plannerEvidenceCapacity()
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	if m.planner.historyRows == nil {
		m.planner.historyRows = map[string]trace.Record{}
		m.planner.runtimeFacts = map[string]runtimeSample{}
	}
	for _, w := range recent {
		if w.UpdatedAt.After(m.planner.historyAfter) {
			m.planner.historyAfter = w.UpdatedAt
		}
		r := trace.FromRow(store.TraceRow{Workload: w})
		m.planner.historyRows[r.ID] = r
		if runtimeClass(w.Request.Adapter) != "" && w.Status == domain.WorkloadSucceeded && w.StartedAt != nil && w.FinishedAt != nil {
			m.planner.runtimeFacts[r.ID] = runtimeSample{runtimeHistoryKey(w), r.TargetID, w.FinishedAt.Sub(*w.StartedAt).Seconds()}
		}
	}
	out := make([]trace.Record, 0, len(m.planner.historyRows))
	for _, r := range m.planner.historyRows {
		out = append(out, r)
	}

	sort.Slice(out, func(i, j int) bool {
		if out[i].Arrival.Equal(out[j].Arrival) {
			return out[i].ID < out[j].ID
		}
		return out[i].Arrival.Before(out[j].Arrival)
	})
	if len(out) > capacity {
		for _, r := range out[:len(out)-capacity] {
			delete(m.planner.historyRows, r.ID)
			delete(m.planner.runtimeFacts, r.ID)
		}
		out = out[len(out)-capacity:]
	}
	return out, nil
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
