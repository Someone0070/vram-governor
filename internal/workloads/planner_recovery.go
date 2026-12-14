package workloads

import (
	"context"
	"vram-governor/internal/store"
)

// Restore policy and unfinished operations before a target can admit work.
func (m *Manager) loadPlannerState(ctx context.Context) {
	if backing, ok := m.store.(store.PlannerExecutorStore); ok {
		v, err := backing.GetPlannerRuntime(ctx)
		if err == nil {
			m.applyPlannerRuntime(v)
		} else if err != store.ErrNotFound {
			m.log.Warn("load planner runtime", "error", err)
		}
		m.restorePlannerActions(ctx)
	}
}
