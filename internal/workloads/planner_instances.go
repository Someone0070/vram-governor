package workloads

import (
	"context"
	"fmt"
	"strconv"
	"strings"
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
			if v.State != "ready" && v.State != "failed" && v.State != "stopped" {
				// Drive the command here as well as in the background reconciler;
				// a concrete preflight/agent failure belongs to this action.
				if v.State != "starting" {
					if err := m.plannerInstanceStartReady(v.Spec); err != nil {
						return false, err
					}
				}
				if _, busy := m.instances.workers.LoadOrStore(v.ID, true); !busy {
					err := m.advanceInstance(ctx, v.ID)
					m.instances.workers.Delete(v.ID)
					if err != nil {
						return false, fmt.Errorf("start_instance %s: %w", v.ID, err)
					}
				}
				var err error
				v, err = backing.GetInstance(ctx, v.ID)
				if err != nil {
					return false, err
				}
			}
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
	spec := domain.InstanceSpec{NodeID: p.NodeID, ModelID: p.Model, Cards: p.Cards, Context: p.Context, Slots: p.Slots, MaxRequestTokens: p.MaxContext, MTP: p.Config.MTPState() == "true", CacheTypeK: p.Config.Flags["cache-type-k"], CacheTypeV: p.Config.Flags["cache-type-v"], FlashAttention: p.Config.Flags["flash-attn"]}
	if p.Config.TensorSplit != "" {
		for _, value := range strings.Split(p.Config.TensorSplit, ",") {
			n, e := strconv.ParseFloat(value, 64)
			if e != nil || n <= 0 {
				return false, fmt.Errorf("invalid measured tensor split")
			}
			spec.TensorSplit = append(spec.TensorSplit, n)
		}
	}
	spec.ExtraArgs = map[string]string{}
	for _, key := range []string{"swa-full", "kv-unified"} {
		if value, ok := p.Config.Flags[key]; ok {
			spec.ExtraArgs[key] = value
		}
	}
	resolved, err := m.ResolveInstance(ctx, spec, a.ID+":resolve")
	if err != nil {
		return false, err
	}
	for _, step := range a.Steps {
		old := step.Placement
		if step.Kind == "unload" && old.NodeID == p.NodeID && cardsOverlap(old.Cards, p.Cards) && m.plannerResident(ctx, old) {
			return false, fmt.Errorf("start_instance not issued: target %s still holds destination cards %v; cannot start before draining source", old.ID, p.Cards)
		}
	}
	if err := m.plannerInstanceStartReady(resolved.Spec); err != nil {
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
