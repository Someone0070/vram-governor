package workloads

import (
	"context"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func cardsEqual(a, b []string) bool { return capability.CardKey(a) == capability.CardKey(b) }
func (m *Manager) plannerPlacementTarget(ctx context.Context, p planner.Placement) string {
	if m.targetByID(p.ID).ID != "" {
		return p.ID
	}
	if backing, ok := m.store.(store.InstanceStore); ok {
		rows, err := backing.ListInstances(ctx)
		if err != nil {
			return p.ID
		}
		for _, v := range rows {
			if v.NodeID == p.NodeID && v.Spec.ModelID == p.Model && cardsEqual(v.Spec.Cards, p.Cards) && v.Spec.Context == p.Context && v.Spec.Slots == p.Slots && v.State == "ready" {
				return v.TargetID
			}
		}
	}
	return p.ID
}

func (m *Manager) bindPlannerSteps(ctx context.Context, a *store.PlannerAction) error {
	instances := map[string]bool{}
	if backing, ok := m.store.(store.InstanceStore); ok {
		rows, err := backing.ListInstances(ctx)
		if err != nil {
			return err
		}
		for _, v := range rows {
			instances[v.TargetID] = true
		}
	}
	for i := range a.Steps {
		step := &a.Steps[i]
		if step.Mechanism != "" {
			continue
		}
		if step.Placement.RuntimeClass != "" {
			step.Mechanism = "runtime"
			continue
		}
		step.Mechanism = "residency"
		if instances[step.Placement.ID] || m.targetByID(step.Placement.ID).ID == "" {
			step.Mechanism = "instance"
		}
	}
	return nil
}

// Complete the disjoint replacement for a displaced LLM in the same journal
// operation. Otherwise the intermediate OCR-only state can cause replanning
// to abandon the two-card replacement that justified reclaiming the old copy.
func (m *Manager) plannerDisplacedLoads(s planner.Snapshot, plan planner.Plan, steps []store.PlannerStep, p planner.Placement) []store.PlannerStep {
	out := []store.PlannerStep{}
	selected := []planner.Placement{p}
	for _, step := range steps {
		if step.Kind == "load" {
			selected = append(selected, step.Placement)
		}
	}
	for _, oldStep := range steps {
		old := oldStep.Placement
		if oldStep.Kind != "unload" || old.RuntimeClass != "" || old.Model == p.Model {
			continue
		}
		demand := false
		for _, j := range s.Jobs {
			demand = demand || j.Model == old.Model
		}
		if !demand {
			continue
		}
		for _, h := range plan.Holds {
			q := h.Placement
			if q.Model != old.Model || q.RuntimeClass != "" || !m.plannerPlacementLive(q) {
				continue
			}
			ready := true
			for _, chosen := range selected {
				if chosen.NodeID == q.NodeID && cardsOverlap(chosen.Cards, q.Cards) {
					ready = false
				}
			}
			for _, resident := range s.Placements {
				if resident.NodeID != q.NodeID || !cardsOverlap(resident.Cards, q.Cards) {
					continue
				}
				released := false
				for _, st := range steps {
					released = released || st.Kind == "unload" && planner.Same(st.Placement, resident)
				}
				if !released {
					ready = false
				}
			}
			if !ready {
				continue
			}
			out = append(out, store.PlannerStep{Kind: "load", Placement: q}, store.PlannerStep{Kind: "resume", Placement: q})
			selected = append(selected, q)
		}
	}
	return out
}
