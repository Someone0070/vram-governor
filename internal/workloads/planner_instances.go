package workloads

import (
	"context"
	"fmt"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func (m *Manager) plannerInstanceStep(ctx context.Context, a *store.PlannerAction, p planner.Placement, hot bool) (bool, error) {
	backing, err := m.instanceStore()
	if err != nil {
		return false, err
	}
	rows, err := backing.ListInstances(ctx)
	if err != nil {
		return false, err
	}
	for _, v := range rows {
		if v.Spec.ModelID != p.Model || v.NodeID != p.NodeID || capability.CardKey(v.Spec.Cards) != capability.CardKey(p.Cards) || v.Spec.Context != p.Context || v.Spec.Slots != p.Slots {
			continue
		}
		if owned := a.Instances[p.ID]; owned != "" && owned != v.ID {
			continue
		}
		if hot && (v.State == "failed" || v.State == "stopped") && a.Instances[p.ID] == "" && v.UpdatedAt.Before(a.StartedAt) {
			continue
		}
		if a.Instances == nil {
			a.Instances = map[string]string{}
		}
		a.Instances[p.ID] = v.ID
		if err = m.savePlannerAction(ctx, *a); err != nil {
			return false, err
		}
		if hot {
			if v.State == "failed" {
				return false, fmt.Errorf("instance %s: %s", v.ID, v.LastError)
			}
			if v.State == "stopped" {
				return false, fmt.Errorf("instance %s stopped during planner load", v.ID)
			}
			m.planner.mu.Lock()
			if m.planner.preferred == nil {
				m.planner.preferred = map[string]string{}
			}
			m.planner.preferred[p.Model] = v.TargetID
			m.planner.mu.Unlock()
			return v.State == "ready", nil
		}
		if v.State == "stopped" || v.State == "failed" {
			return true, nil
		}
		if v.DesiredState != "stopped" {
			_, err = m.StopInstance(ctx, v.ID)
			return false, err
		}
		return false, nil
	}
	if !hot {
		return true, nil
	}
	// Candidate IDs are predictions, not durable instance IDs. The Phase 2 API
	// resolves the exact node spec; an existing spec above closes the crash gap
	// between CreateInstance and the next journal update.
	spec := domain.InstanceSpec{NodeID: p.NodeID, ModelID: p.Model, Cards: p.Cards, Context: p.Context, Slots: p.Slots, MaxRequestTokens: p.MaxContext}
	resolved, err := m.ResolveInstance(ctx, spec, a.ID+":resolve")
	if err != nil {
		return false, err
	}
	v, err := m.CreateInstance(ctx, resolved, false)
	if err != nil {
		return false, err
	}
	if a.Instances == nil {
		a.Instances = map[string]string{}
	}
	a.Instances[p.ID] = v.ID
	if err = m.savePlannerAction(ctx, *a); err != nil {
		return false, err
	}
	m.planner.mu.Lock()
	if m.planner.preferred == nil {
		m.planner.preferred = map[string]string{}
	}
	m.planner.preferred[p.Model] = v.TargetID
	m.planner.mu.Unlock()
	return v.State == "ready", nil
}
