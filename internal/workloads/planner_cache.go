package workloads

import (
	"math"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
)

// Cache affinity reduces predicted prompt work only on the matching runtime.
// Replica assignment then compares finish times including this saved work.
func (m *Manager) addPlannerCacheAffinity(s *planner.Snapshot, rows []*domain.Workload, now time.Time) {
	m.promptCache.mu.Lock()
	defer m.promptCache.mu.Unlock()
	targets := m.Targets()
	byID := make(map[string]*domain.Workload, len(rows))
	for _, w := range rows {
		byID[w.Request.ID] = w
	}
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if j.Running {
			continue
		}
		if w := byID[j.ID]; w != nil {
			prefix, cached := m.plannerPrefix(j.ID)
			if !cached {
				prefix.model, prefix.scope, prefix.parts, prefix.text = cacheRequest(w.Request)
			}
			sample, shared, _, ok := m.promptCache.bestPrefixLocked(prefix, now)
			if !ok {
				continue
			}
			total := len(sample.text)
			for _, part := range sample.parts {
				total += len(part)
			}
			if total <= 0 {
				continue
			}
			for _, t := range targets {
				if t.ID == sample.target && prefixRuntime(t) == sample.runtime {
					j.PromptByPlacement = map[string]float64{t.ID: math.Max(0, j.PromptTokens-float64(sample.tokens)*float64(shared)/float64(total))}
					continue
				}
			}
		}
	}
}
