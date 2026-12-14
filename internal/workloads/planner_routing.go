package workloads

import (
	"context"
	"vram-governor/internal/planner"
)

// A model can have several preferred replicas. Use the assignment for this
// request, not the last model-wide preference written by the executor.
func (m *Manager) plannerAssignedTarget(ctx context.Context, id, model string) string {
	if !m.planner.mu.TryLock() {
		return ""
	}
	live := m.plannerLiveLocked(model)
	var chosen planner.Placement
	if live {
		for _, a := range m.planner.ramPlan.Assignments {
			if a.JobID != id {
				continue
			}
			for _, h := range m.planner.ramPlan.Holds {
				if h.Placement.ID == a.PlacementID {
					chosen = h.Placement
					break
				}
			}
			break
		}
	}
	m.planner.mu.Unlock()
	if chosen.ID != "" {
		return m.plannerPlacementTarget(ctx, chosen)
	}
	return m.plannerPreferred(model)
}
