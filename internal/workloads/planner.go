package workloads

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

type plannerControl struct {
	mu         sync.Mutex
	mode       string
	kick       chan struct{}
	lastDigest string
	// Capability rows are append-only: keep them and read only new ones.
	capRecords []capability.Record
	capAfter   int64
	// Residency facts change slowly; reread them at most every factsTTL.
	factsAt     time.Time
	residencies []*domain.ModelResidency
	transitions []*domain.ResidencyTransition
}

const plannerFactsTTL = 30 * time.Second

func (m *Manager) ConfigurePlanner(mode string) error {
	if mode == "" {
		mode = "shadow"
	}
	if mode != "off" && mode != "shadow" {
		return fmt.Errorf("workloads.planner.mode must be off or shadow")
	}
	m.planner.mu.Lock()
	m.planner.mode = mode
	m.planner.mu.Unlock()
	m.signal()
	return nil
}
func (m *Manager) PlannerMode() string {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	if m.planner.mode == "" {
		return "shadow"
	}
	return m.planner.mode
}

// plannerLoop listens on its own coalescing channel; it never consumes the
// admission wakeup. A fixed one-second debounce bounds burst cost without
// postponing shadow evaluation indefinitely under sustained traffic.
func (m *Manager) plannerLoop(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.planner.kick:
		case <-ticker.C:
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		for {
			select {
			case <-m.planner.kick:
				continue
			default:
			}
			break
		}
		if m.PlannerMode() == "off" {
			continue
		}
		passCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := m.plannerPass(passCtx); err != nil && ctx.Err() == nil {
			m.log.Warn("planner shadow pass failed", "error", err)
		}
		cancel()
	}
}
func (m *Manager) plannerPass(ctx context.Context) error {
	if m.PlannerMode() == "off" {
		return nil
	}
	backing, ok := m.store.(store.PlannerStore)
	if !ok {
		return nil
	}
	if err := m.scorePlanner(ctx, backing); err != nil {
		return err
	}
	snapshot, err := m.PlannerSnapshot(ctx)
	if err != nil {
		return err
	}
	if len(snapshot.Jobs) == 0 {
		return nil
	}
	digest := planner.Digest(snapshot)
	m.planner.mu.Lock()
	same := m.planner.lastDigest == digest
	m.planner.mu.Unlock()
	if same {
		return nil
	}
	keep := planner.Keep(snapshot)
	// Planning is observational. Neither the snapshot builder nor this pass
	// calls a lifecycle, instance, lease mutation, or admission entry point.
	plan := planner.Search(snapshot)
	changed := false
	for _, a := range plan.Actions {
		if a.Kind != "keep" {
			changed = true
		}
	}
	for _, h := range plan.Holds {
		found := false
		for _, p := range snapshot.Placements {
			if planner.Same(p, h.Placement) {
				found = true
			}
		}
		changed = changed || !found
	}
	if !changed {
		return nil
	}
	now := time.Now().UTC()
	decision := store.PlannerDecision{ID: fmt.Sprintf("planner-%d-%s", now.UnixNano(), digest[:16]), At: now, SnapshotDigest: digest, Plan: plan, KeepMakespan: keep.Makespan, PredictedMakespan: plan.Makespan, Actions: plan.Actions, Reasons: []string{}, JobIDs: []string{}}
	for _, a := range plan.Actions {
		decision.Reasons = append(decision.Reasons, a.Reason)
	}
	for _, j := range snapshot.Jobs {
		decision.JobIDs = append(decision.JobIDs, j.ID)
	}
	sort.Strings(decision.JobIDs)
	if err := backing.SavePlannerDecision(ctx, decision); err != nil {
		return err
	}
	m.planner.mu.Lock()
	m.planner.lastDigest = digest
	m.planner.mu.Unlock()
	m.log.Info("planner shadow decision", "id", decision.ID, "keep_seconds", keep.Makespan, "plan_seconds", plan.Makespan, "reasons", decision.Reasons)
	return nil
}
func (m *Manager) scorePlanner(ctx context.Context, backing store.PlannerStore) error {
	decisions, err := backing.ListPendingPlannerDecisions(ctx)
	if err != nil {
		return err
	}
	for _, d := range decisions {
		complete := true
		last := d.At
		failed := 0
		for _, id := range d.JobIDs {
			w, err := m.store.GetWorkload(ctx, id)
			if err != nil {
				return err
			}
			switch w.Status {
			case domain.WorkloadSucceeded, domain.WorkloadFailed, domain.WorkloadCancelled, domain.WorkloadRejected:
			default:
				complete = false
			}
			if w.FinishedAt == nil {
				complete = false
			} else if w.FinishedAt.After(last) {
				last = *w.FinishedAt
			}
			if w.Status != domain.WorkloadSucceeded {
				failed++
			}
		}
		if complete {
			if err := backing.ScorePlannerDecision(ctx, d.ID, last, last.Sub(d.At).Seconds(), failed); err != nil {
				return err
			}
		}
	}
	return nil
}
