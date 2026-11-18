package workloads

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/trace"
)

// Summary scans exclude request bodies at the database boundary. Stores without
// this optional projection retain the controller listing contract.
type controllerSummaryStore interface {
	ListLatestWorkloadSummaries(context.Context, int) ([]*domain.Workload, error)
}

// controllerWorkloadSummaries is for scans that inspect metadata only.
// Callers needing request material must hydrate the selected workload by ID.
func (m *Manager) controllerWorkloadSummaries(ctx context.Context) ([]*domain.Workload, error) {
	if summaries, ok := m.store.(controllerSummaryStore); ok {
		return summaries.ListLatestWorkloadSummaries(ctx, 0)
	}
	return m.store.ListControllerWorkloads(ctx)
}

type workloadDerived struct {
	models            []string
	summary           *domain.Workload
	revision          uint64
	record            trace.Record
	prefix            prefixSample
	runtimeKey        string
	requirements      Requirements
	requirementsKnown bool
}
type workloadDerivedCache struct {
	sync.Mutex
	rows     map[string]workloadDerived
	snapshot *controllerWorkloadSnapshot
	at       time.Time
}

// Snapshots are immutable and shared by planner, instance reconciliation and
// watchdog for the existing admission cadence. Only changed revisions hydrate.
type controllerWorkloadSnapshot struct {
	rows    []*domain.Workload
	records map[string]trace.Record
}

func (m *Manager) controllerFacts(ctx context.Context) ([]*domain.Workload, map[string]trace.Record, error) {
	s, err := m.controllerSnapshot(ctx)
	if err != nil {
		return nil, nil, err
	}
	return s.rows, s.records, nil
}

func (m *Manager) controllerSnapshot(ctx context.Context) (*controllerWorkloadSnapshot, error) {
	return m.controllerSnapshotAt(ctx, time.Now())
}

func (m *Manager) controllerSnapshotAt(ctx context.Context, now time.Time) (*controllerWorkloadSnapshot, error) {
	c := &m.planner.derived
	c.Lock()
	defer c.Unlock()
	if c.snapshot != nil && !now.Before(c.at) && now.Sub(c.at) < runtimeFailureProbeCadence {
		return c.snapshot, nil
	}
	var revisions []store.WorkloadRevision
	var summaries map[string]*domain.Workload
	projection, projected := m.store.(store.ControllerProjectionStore)
	if projected {
		var err error
		revisions, err = projection.ListWorkloadRevisions(ctx, nil)
		if err != nil {
			return nil, err
		}
	} else {
		rows, err := m.controllerWorkloadSummaries(ctx)
		if err != nil {
			return nil, err
		}
		summaries = map[string]*domain.Workload{}
		for _, w := range rows {
			id := w.Request.ID
			revisions = append(revisions, store.WorkloadRevision{ID: id, Revision: w.Revision})
			summaries[id] = w
		}
	}
	if c.rows == nil {
		c.rows = map[string]workloadDerived{}
	}
	active := map[string]bool{}
	s := &controllerWorkloadSnapshot{records: map[string]trace.Record{}}
	sort.Slice(revisions, func(i, j int) bool { return revisions[i].ID < revisions[j].ID })
	for _, revision := range revisions {
		id := revision.ID
		cached, hit := c.rows[id]
		if !hit || cached.revision != revision.Revision {
			w := summaries[id]
			var err error
			// Full material is used only to derive bounded request facts on a miss.
			// Its own revision fences the result if a write races invalidation.
			if projected || w == nil || w.Request.Payload == nil {
				w, err = m.store.GetWorkload(ctx, id)
			}
			if err == store.ErrNotFound {
				continue
			}
			if err != nil {
				return nil, err
			}
			if w.Status != domain.WorkloadQueued && w.Status != domain.WorkloadWaiting && w.Status != domain.WorkloadRunning {
				continue
			}
			cached = workloadDerived{revision: w.Revision, record: trace.FromRow(store.TraceRow{Workload: w})}
			model, scope, parts, text := cacheRequest(w.Request)
			// Samples themselves are bounded by prefixSampleMaxBytes. A longer new
			// prefix cannot match any additional bytes in a retained sample.
			size := 0
			for i, part := range parts {
				if size+len(part) > prefixSampleMaxBytes {
					parts = append([]string(nil), parts[:i]...)
					break
				}
				size += len(part)
			}
			if len(text) > prefixSampleMaxBytes {
				text = strings.Clone(text[:prefixSampleMaxBytes])
			}
			cached.prefix = prefixSample{model: model, scope: scope, parts: parts, text: text}
			if runtimeClass(w.Request.Adapter) != "" {
				cached.runtimeKey = runtimeHistoryKey(w)
				m.mu.RLock()
				adapter := m.adapters[w.Request.Adapter]
				m.mu.RUnlock()
				if adapter != nil {
					var requirementErr error
					cached.requirements, requirementErr = adapter.Requirements(ctx, w.Request)
					cached.requirementsKnown = requirementErr == nil
				}
			}
			cached.models = progressModels(w)
			cached.summary = controllerCompactWorkload(w, workloadModel(w))
			c.rows[id] = cached
		}
		if cached.summary == nil {
			continue
		}
		active[id] = true
		s.rows = append(s.rows, cached.summary)
		s.records[id] = cached.record
	}
	for id := range c.rows {
		if !active[id] {
			delete(c.rows, id)
		}
	}
	c.snapshot, c.at = s, now
	return s, nil
}

// Compact metadata survives; request bodies, inline output and opaque adapter
// state do not. Model names remain available to the watchdog on a warm pass.
func controllerCompactWorkload(w *domain.Workload, model string) *domain.Workload {
	row := *w
	row.Request = w.Request
	row.Request.Payload, _ = json.Marshal(map[string]string{"model": model})
	row.Request.TransformationParameters = nil
	row.InlineOutput = nil
	if w.Plan != nil {
		p := *w.Plan
		p.Material = nil
		row.Plan = &p
	}
	if w.Execution != nil {
		e := *w.Execution
		e.Opaque = nil
		row.Execution = &e
	}
	return &row
}

func (m *Manager) plannerPrefix(id string) (prefixSample, bool) {
	c := &m.planner.derived
	c.Lock()
	defer c.Unlock()
	v, ok := c.rows[id]
	return v.prefix, ok
}

func (c *promptCacheState) bestPrefixLocked(p prefixSample, now time.Time) (prefixSample, int, string, bool) {
	// Hash only the winner: every sample shares the system message, so keying
	// each improving candidate marshalled and hashed whole prompts per sample
	// per waiting job (9% of all controller allocation, 2026-11-18).
	best, size := -1, 0
	var bestParts []string
	var bestText string
	for i := range c.recent {
		s := &c.recent[i]
		if s.model != p.model || s.scope != p.scope || now.Sub(s.at) >= time.Hour {
			continue
		}
		parts, text, n := sharedPrefix(p.parts, p.text, s)
		if n >= size && n > 0 {
			best, size, bestParts, bestText = i, n, parts, text
		}
	}
	if best < 0 {
		return prefixSample{}, 0, "", false
	}
	return c.recent[best], size, prefixKey(p.model, p.scope, bestParts, bestText), true
}

func (m *Manager) controllerProgressModels(w *domain.Workload) []string {
	c := &m.planner.derived
	c.Lock()
	v, ok := c.rows[w.Request.ID]
	c.Unlock()
	if ok && v.revision == w.Revision {
		return v.models
	}
	return progressModels(w)
}
