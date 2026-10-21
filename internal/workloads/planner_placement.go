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
