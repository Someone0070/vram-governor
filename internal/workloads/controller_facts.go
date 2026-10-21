package workloads

import (
	"context"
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
	revision          uint64
	record            trace.Record
	prefix            prefixSample
	runtimeKey        string
	requirements      Requirements
	requirementsKnown bool
}
type workloadDerivedCache struct {
	sync.Mutex
	rows map[string]workloadDerived
}

// controllerFacts caches only derived data, never payloads. A revision is read
// with its body on a miss, so a concurrent update cannot poison another revision.
// The returned records are read-only and belong to this scan.
func (m *Manager) controllerFacts(ctx context.Context) ([]*domain.Workload, map[string]trace.Record, error) {
	var rows []*domain.Workload
	var err error
	summaries, projected := m.store.(controllerSummaryStore)
	if projected {
		rows, err = summaries.ListLatestWorkloadSummaries(ctx, 0)
	} else {
		rows, err = m.store.ListControllerWorkloads(ctx)
	}
	if err != nil {
		return nil, nil, err
	}
	c := &m.planner.derived
	c.Lock()
	defer c.Unlock()
	if c.rows == nil {
		c.rows = map[string]workloadDerived{}
	}
	active := make(map[string]bool, len(rows))
	records := make(map[string]trace.Record, len(rows))
	out := make([]*domain.Workload, 0, len(rows))
	for _, summary := range rows {
		if summary.Status != domain.WorkloadQueued && summary.Status != domain.WorkloadWaiting && summary.Status != domain.WorkloadRunning {
			continue
		}
		id := summary.Request.ID
		w := summary
		cached, hit := c.rows[id]
		if !hit || cached.revision != w.Revision {
			if projected {
				w, err = m.store.GetWorkload(ctx, id)
				if err == store.ErrNotFound {
					continue
				}
				if err != nil {
					return nil, nil, err
				}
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
			c.rows[id] = cached
		}
		active[id] = true
		records[id] = cached.record
		out = append(out, w)
	}
	for id := range c.rows {
		if !active[id] {
			delete(c.rows, id)
		}
	}
	return out, records, nil
}

func (m *Manager) plannerPrefix(id string) (prefixSample, bool) {
	c := &m.planner.derived
	c.Lock()
	defer c.Unlock()
	v, ok := c.rows[id]
	return v.prefix, ok
}

func (c *promptCacheState) bestPrefixLocked(p prefixSample, now time.Time) (prefixSample, int, string, bool) {
	candidates := map[string]prefixSample{}
	size, key := 0, ""
	for _, s := range c.recent {
		if s.model != p.model || s.scope != p.scope || now.Sub(s.at) >= time.Hour {
			continue
		}
		parts, text, n := sharedPrefix(p.parts, p.text, s)
		if n >= size && n > 0 {
			size, key = n, prefixKey(p.model, p.scope, parts, text)
			candidates[key] = s
		}
	}
	return candidates[key], size, key, size > 0
}
