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
	for i := range s.Jobs {
		j := &s.Jobs[i]
		if j.Running {
			continue
		}
		for _, w := range rows {
			if w.Request.ID != j.ID {
				continue
			}
			sample, shared, _, ok := m.promptCache.bestLocked(w.Request, now)
			if !ok {
				break
			}
			total := len(sample.text)
			for _, part := range sample.parts {
				total += len(part)
			}
			if total <= 0 {
				break
			}
			for _, t := range targets {
				if t.ID == sample.target && prefixRuntime(t) == sample.runtime {
					j.PromptByPlacement = map[string]float64{t.ID: math.Max(0, j.PromptTokens-float64(sample.tokens)*float64(shared)/float64(total))}
					break
				}
			}
			break
		}
	}
}
