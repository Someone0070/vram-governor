package workloads

import (
	"context"
	"fmt"
	"math"
	"sort"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

// plannerJobNeed matches planner.valid's per-job token estimate.
func plannerJobNeed(j planner.Job) int {
	return max(j.Context, int(math.Ceil(j.PromptTokens+j.OutputTokens)))
}

// plannerDemandReason is non-empty when the placement can admit none of its
// model's queued jobs (2026-10-27: an instance with max_request_tokens 22
// owned the RTX 5090 for 21 minutes and admitted nothing). The smallest
// queued job decides, not the head of the queue: one oversized job first in
// line must not hide every placement from the jobs queued behind it.
func plannerDemandReason(p planner.Placement, jobs []planner.Job) string {
	smallest, smallestID := 0, ""
	for _, j := range jobs {
		if j.Model != p.Model || j.Running {
			continue
		}
		if need := plannerJobNeed(j); smallestID == "" || need < smallest || need == smallest && j.ID < smallestID {
			smallest, smallestID = need, j.ID
		}
	}
	if smallestID == "" {
		return ""
	}
	limit := p.MaxContext
	if limit <= 0 {
		limit = p.Context
	}
	if smallest > p.Context || smallest > limit {
		return fmt.Sprintf("max request tokens %d cannot admit any queued job (smallest %s requires %d tokens)", limit, smallestID, smallest)
	}
	return ""
}

func plannerPlacementFromInstance(instance *domain.ModelInstance) planner.Placement {
	maxRequest := instance.Spec.MaxRequestTokens
	if maxRequest <= 0 {
		maxRequest = instance.Spec.Context
	}
	return planner.Placement{ID: instance.TargetID, NodeID: instance.NodeID, Model: instance.Spec.ModelID, Cards: append([]string(nil), instance.Spec.Cards...), Slots: instance.Spec.Slots, Context: instance.Spec.Context, MaxContext: maxRequest, Efficiency: 1}
}

// filterPlannerDemand excludes new placements that cannot admit the head job.
// Existing placements stay visible so the planner can account for their card
// ownership and the deadlock breaker can retire an underfit instance safely.
func filterPlannerDemand(s planner.Snapshot) planner.Snapshot {
	filtered := s.Candidates[:0]
	for _, p := range s.Candidates {
		if reason := plannerDemandReason(p, s.Jobs); reason != "" {
			s.Removed = append(s.Removed, planner.CandidateRemoval{ID: p.ID, Model: p.Model, Reason: reason})
			continue
		}
		filtered = append(filtered, p)
	}
	s.Candidates = filtered
	for _, p := range s.Placements {
		if reason := plannerDemandReason(p, s.Jobs); reason != "" {
			s.Removed = append(s.Removed, planner.CandidateRemoval{ID: p.ID, Model: p.Model, Reason: "resident placement: " + reason})
		}
	}
	return s
}

func plannerDeadlockInstances(s planner.Snapshot, instances []*domain.ModelInstance, now time.Time, wait time.Duration) []*domain.ModelInstance {
	if wait <= 0 {
		return nil
	}
	queued := map[string]time.Time{}
	for _, j := range s.Jobs {
		if j.Running || j.QueuedAt.IsZero() {
			continue
		}
		at, ok := queued[j.Model]
		if !ok || j.QueuedAt.Before(at) {
			queued[j.Model] = j.QueuedAt
		}
	}
	var out []*domain.ModelInstance
	for _, instance := range instances {
		if instance == nil || instance.State != "ready" || instance.DesiredState == "stopped" || instance.Spec.Probe {
			continue
		}
		queuedAt, ok := queued[instance.Spec.ModelID]
		if !ok {
			continue
		}
		p := plannerPlacementFromInstance(instance)
		if plannerDemandReason(p, s.Jobs) == "" {
			continue
		}
		busy := false
		for _, j := range s.Jobs {
			if j.Running && j.Model == p.Model && j.PlacementID == instance.TargetID {
				busy = true
				break
			}
		}
		if busy {
			continue
		}
		if instance.CreatedAt.After(queuedAt) {
			queuedAt = instance.CreatedAt
		}
		if now.Sub(queuedAt) >= wait {
			out = append(out, instance)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (m *Manager) retirePlannerDeadlocks(ctx context.Context, backing store.PlannerStore, s planner.Snapshot) (bool, error) {
	instances, err := m.ListInstances(ctx)
	if err != nil {
		return false, err
	}
	now := time.Now().UTC()
	for _, instance := range plannerDeadlockInstances(s, instances, now, routeStallStaleAfter(m.leaseTTL)) {
		reason := fmt.Sprintf("underfit instance held cards without admitting queued model demand for %s; max_request_tokens=%d context=%d slots=%d", routeStallStaleAfter(m.leaseTTL), instance.Spec.MaxRequestTokens, instance.Spec.Context, instance.Spec.Slots)
		d := store.PlannerDecision{
			ID:      "planner-deadlock-" + instance.ID + fmt.Sprintf("-%d", now.UnixNano()),
			At:      now,
			Mode:    m.PlannerMode(),
			Plan:    planner.Plan{Actions: []planner.Action{{Kind: "unload", Model: instance.Spec.ModelID, NodeID: instance.NodeID, To: instance.TargetID, Reason: reason}}},
			Actions: []planner.Action{{Kind: "unload", Model: instance.Spec.ModelID, NodeID: instance.NodeID, To: instance.TargetID, Reason: reason}},
			Reasons: []string{reason},
		}
		for _, j := range s.Jobs {
			if j.Model == instance.Spec.ModelID && !j.Running {
				d.JobIDs = append(d.JobIDs, j.ID)
			}
		}
		if err := backing.SavePlannerDecision(ctx, d); err != nil {
			return false, err
		}
		m.log.Warn("planner deadlock breaker draining underfit instance", "instance_id", instance.ID, "target_id", instance.TargetID, "model", instance.Spec.ModelID, "reason", reason)
		if _, err := m.StopInstance(ctx, instance.ID); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}
