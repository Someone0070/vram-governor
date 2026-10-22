package workloads

import "vram-governor/internal/planner"

func (m *Manager) plannerNoSearch(reason string) {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	m.planner.passNoSearchReason = reason
}

// Only a completed search may suppress another pass over the same snapshot.
func plannerSearchComplete(p planner.Plan) bool {
	return p.Evaluations > 0 && p.FloorComplete && p.BudgetStop == "" && !p.PredictionUnknown
}
