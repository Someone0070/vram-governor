package workloads

import (
	"context"
	"fmt"
	"math"
	"time"
	"vram-governor/internal/store"
)

type plannerExecutorWatch struct {
	id       string
	next     int
	rollback bool
	since    time.Time
	bound    time.Duration
}

func (w plannerExecutorWatch) deadline() time.Time {
	if w.id == "" {
		return time.Time{}
	}
	return w.since.Add(w.bound)
}

// Only completed steps and durable job starts refresh the executor deadline.
// An unload drain has its own action bound even if jobs start elsewhere. Polling,
// command retries, instance discovery and recovery holds are not progress.
func (m *Manager) plannerExecutorDeadline(ctx context.Context, a store.PlannerAction, now time.Time) (time.Time, error) {
	rows, err := m.progressRows(ctx)
	if err != nil {
		return time.Time{}, err
	}
	m.planner.mu.Lock()
	w := m.planner.executorWatch
	m.planner.mu.Unlock()
	if w.id != a.ID || w.next != a.Next || w.rollback != a.Rollback {
		since := now
		if w.id != a.ID && !a.StartedAt.IsZero() {
			since = a.StartedAt
		}
		w = plannerExecutorWatch{id: a.ID, next: a.Next, rollback: a.Rollback, since: since}
		if a.Next < len(a.Steps) {
			s := a.Steps[a.Next]
			t := m.targetByID(s.Placement.ID)
			if t.ID == "" {
				t = Target{ID: s.Placement.ID, NodeID: s.Placement.NodeID, AcceleratorID: primaryPlannerCard(s.Placement.Cards)}
			}
			w.bound = m.progressLoadReclaim(ctx, s.Placement.Model, []Target{t}, false)
			if s.Kind == "unload" {
				// Reclaim evidence includes stop plus reload; the unload deadline
				// needs only its measured stop time and reservation lifetime.
				w.bound = m.progressLoadReclaim(ctx, s.Placement.Model, []Target{t}, true) - w.bound
			}
			if s.Kind == "park" || s.Kind == "resume" {
				w.bound = m.progressBound(ctx, s.Placement.Model, []Target{t}, rows)
			}
			// The journal retains measurements for generated instance IDs whose
			// future target has no transition history yet.
			measured := s.Placement.Load
			switch s.Kind {
			case "unload":
				measured = s.Placement.Unload
			case "park":
				measured = s.Placement.Park
			case "resume":
				measured = s.Placement.Resume
			}
			if measured.Count > 0 && measured.Mean > 0 {
				w.bound = time.Duration((measured.Mean + math.Sqrt(measured.PredictiveVariance())) * float64(time.Second))
			}
			w.bound += m.leaseTTL
		}
	}
	instanceStart := a.Next < len(a.Steps) && a.Steps[a.Next].Kind == "load" && a.Steps[a.Next].Mechanism == "instance"
	for _, job := range rows {
		relevant := workloadModel(job) == a.Action.Model
		for _, s := range a.Steps {
			relevant = relevant || workloadModel(job) == s.Placement.Model
		}
		if !instanceStart && a.Next < len(a.Steps) && a.Steps[a.Next].Kind != "unload" && relevant && job.StartedAt != nil && job.StartedAt.After(w.since) && !job.StartedAt.After(now) {
			w.since = *job.StartedAt
		}
	}
	m.planner.mu.Lock()
	m.planner.executorWatch = w
	m.planner.mu.Unlock()
	return w.deadline(), nil
}
func primaryPlannerCard(cards []string) string {
	if len(cards) > 0 {
		return cards[0]
	}
	return ""
}

// Abandon advisory intent, not physical command fences. Durable transitions and
// instance commands still reconcile through their usual authoritative paths.
func (m *Manager) abandonPlannerAction(ctx context.Context, a *store.PlannerAction) error {
	now := time.Now().UTC()
	a.FinishedAt, a.State = &now, "abandoned"
	step := a.Steps[a.Next]
	a.FailureModel, a.FailedPlacement = step.Placement.Model, step.Placement.ID
	p := step.Placement
	for _, load := range a.Steps {
		if load.Kind == "load" && load.Placement.ID == a.Action.To {
			p = load.Placement
			break
		}
	}
	a.FailureModel, a.FailedPlacement = p.Model, p.ID
	a.Action.FailedOption = &p
	pendingError := a.Error
	a.Error = fmt.Sprintf("executor made no progress within measured bound at step %d (%s %s on %s)", a.Next, step.Kind, step.Placement.Model, step.Placement.ID)
	if pendingError != "" {
		a.Error += "; " + pendingError
	}
	if backing, ok := m.store.(store.InstanceStore); ok {
		if rows, err := backing.ListInstances(ctx); err == nil {
			for _, v := range rows {
				if v.ID == a.Instances[p.ID] {
					a.Error += fmt.Sprintf("; instance %s state=%s: %s", v.ID, v.State, v.LastError)
					if v.State != "ready" && v.State != "failed" && v.State != "stopped" {
						_, _ = m.StopInstance(ctx, v.ID)
					}
				}
			}
		}
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	m.rememberPlannerFailureLocked(*a)
	runtime := m.plannerRuntimeLocked()
	runtime.Preferred = nil
	if err := m.store.(store.PlannerExecutorStore).CompletePlannerAction(ctx, *a, runtime); err != nil {
		return err
	}
	m.planner.preferred, m.planner.active = nil, nil
	m.planner.executorWatch = plannerExecutorWatch{}
	m.planner.factsAt = time.Time{}
	// Keep the evaluated digest: an unchanged queue must get an admission turn
	// before the same failed advisory move can be proposed again.
	m.log.Warn("planner action abandoned", "action", a.ID, "reason", a.Error)
	m.signal()
	return nil
}

type plannerExecutorContextKey struct{}

// The exemption is carried only by this executor's call stack. Ordinary demand
// cannot borrow an active plan to evict a resident whose queue it competes with.
func (m *Manager) plannerReassignsDemand(ctx context.Context, target, model string) bool {
	id, _ := ctx.Value(plannerExecutorContextKey{}).(string)
	if id == "" {
		return false
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	for _, a := range m.planner.active {
		if a.ID != id || a.FinishedAt != nil || a.Rollback {
			continue
		}
		unload, replacement := false, false
		for _, s := range a.Steps {
			unload = unload || s.Kind == "unload" && s.Placement.ID == target && s.Placement.Model == model
			replacement = replacement || s.Kind == "load" && s.Placement.ID != target && s.Placement.Model == model
		}
		return unload && replacement
	}
	return false
}

// Running demand always protects its actual copy, including during a move.
func (m *Manager) plannerMoveReclaimable(ctx context.Context, target, model string) bool {
	return m.plannerReassignsDemand(ctx, target, model) && !m.modelActiveOnTarget(model, target)
}
