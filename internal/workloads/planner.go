package workloads

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

type runtimePlacementState = store.RuntimePlacementState

type plannerControl struct {
	diskMode       string
	disks          map[string]planner.DiskInventory
	diskInvalid    map[string]bool
	observedDigest string

	objective         planner.Objective
	evaluationSamples []float64
	queueIntervals    []float64
	queueChangedAt    time.Time

	runtimeHistory   []*domain.Workload
	runtimeHistoryAt time.Time
	runtimes         map[string]runtimePlacementState
	ramPlan          planner.Plan
	ramPlanAt        time.Time
	mu               sync.Mutex
	mode             string
	liveModels       []string
	shadowModels     map[string]string
	failures         map[string]int
	preferred        map[string]string
	active           []store.PlannerAction
	unusable         map[string]bool
	passMu           sync.Mutex
	kick             chan struct{}
	lastDigest       string
	// Capability rows are append-only: keep them and read only new ones.
	capRecords []capability.Record
	capAfter   int64
	// Residency facts change slowly; reread them at most every factsTTL.
	factsAt     time.Time
	residencies []*domain.ModelResidency
	transitions []*domain.ResidencyTransition
}

func (m *Manager) ConfigurePlanner(mode string, models ...string) error {
	return m.ConfigurePlannerObjective(mode, planner.Throughput, models...)
}

func (m *Manager) ConfigurePlannerObjective(mode string, objective planner.Objective, models ...string) error {
	if backing, ok := m.store.(store.PlannerExecutorStore); ok {
		v, err := backing.GetPlannerRuntime(context.Background())
		if err == nil {
			m.applyPlannerRuntime(v)
			return nil
		}
		if err != store.ErrNotFound {
			return err
		}
	}
	return m.SetPlannerRuntime(context.Background(), mode, models, objective)
}

func (m *Manager) SetPlannerRuntime(ctx context.Context, mode string, models []string, objectives ...planner.Objective) error {
	return m.setPlannerSettings(ctx, mode, models, nil, objectives...)
}

// SetPlannerSettings persists a combined admin update in one transaction.
func (m *Manager) SetPlannerSettings(ctx context.Context, mode string, models []string, diskMode *string, objective planner.Objective) error {
	return m.setPlannerSettings(ctx, mode, models, diskMode, objective)
}

func (m *Manager) setPlannerSettings(ctx context.Context, mode string, models []string, diskMode *string, objectives ...planner.Objective) error {
	if mode == "" {
		mode = "shadow"
	}
	if mode != "off" && mode != "shadow" && mode != "live" {
		return fmt.Errorf("workloads.planner.mode must be off, shadow or live")
	}
	for _, model := range models {
		if model == "" {
			return fmt.Errorf("live_models must contain non-empty model names")
		}
	}
	v := store.PlannerRuntime{Mode: mode, LiveModels: append([]string{}, models...), ShadowModels: map[string]string{}, Failures: map[string]int{}}
	backing, ok := m.store.(store.PlannerExecutorStore)
	if !ok {
		return fmt.Errorf("planner executor store unavailable")
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	v.DiskMode = m.planner.diskMode
	if diskMode != nil {
		v.DiskMode = *diskMode
	}
	if v.DiskMode == "" {
		v.DiskMode = "shadow"
	}
	if v.DiskMode != "off" && v.DiskMode != "shadow" && v.DiskMode != "live" {
		return fmt.Errorf("workloads.planner.disk_mode must be off, shadow or live")
	}
	v.Objective = m.planner.objective.Effective()
	if len(objectives) > 0 {
		if !objectives[0].Valid() {
			return fmt.Errorf("workloads.planner.objective must be throughput or latency")
		}
		v.Objective = objectives[0]
	}
	v.ShadowModels = m.planner.shadowModels
	v.Failures = m.planner.failures
	v.Preferred = m.planner.preferred
	v.Runtimes = m.planner.runtimes
	if err := backing.SavePlannerRuntime(ctx, v); err != nil {
		return err
	}
	m.setPlannerRuntimeLocked(v)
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

// plannerLoop has its own coalescing wakeup. Plans advance on observed changes,
// without a timer or a fixed dwell period between placement decisions.
func (m *Manager) plannerLoop(ctx context.Context) {
	m.restorePlannerActions(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.planner.kick:
		}
		if err := m.plannerPass(ctx); err != nil && ctx.Err() == nil {
			m.log.Warn("planner pass failed", "error", err)
		}
	}
}
func (m *Manager) plannerPass(ctx context.Context) error {
	m.planner.passMu.Lock()
	defer m.planner.passMu.Unlock()
	if _, err := m.advancePlannerActions(ctx); err != nil {
		return err
	}
	if m.PlannerMode() == "off" {
		return nil
	}
	if started, err := m.resumeIdleRuntimeDemand(ctx); started || err != nil {
		return err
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
	startedBaseline := time.Now()
	keep := planner.Keep(snapshot)
	if snapshot.EvaluationCost.Count == 0 {
		snapshot.EvaluationCost = capability.Measure([]float64{time.Since(startedBaseline).Seconds()})
	}
	snapshot = m.plannerEligibleSnapshot(snapshot)
	// Shadow and live modes share search; only the executor below may change
	// placement, after the measured gain check.
	started := time.Now()
	plan := planner.Search(snapshot)
	if plan.Evaluations > 0 {
		m.planner.mu.Lock()
		m.planner.evaluationSamples = append(m.planner.evaluationSamples, time.Since(started).Seconds()/float64(plan.Evaluations))
		m.planner.mu.Unlock()
	}
	m.planner.mu.Lock()
	m.planner.ramPlan = plan
	m.planner.ramPlanAt = time.Now()
	m.planner.mu.Unlock()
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
	decision := store.PlannerDecision{ID: fmt.Sprintf("planner-%d-%s", now.UnixNano(), digest[:16]), At: now, SnapshotDigest: digest, Plan: plan, KeepMakespan: keep.Makespan, PredictedMakespan: plan.Makespan, Mode: m.PlannerMode(), Actions: plan.Actions, Reasons: []string{}, JobIDs: []string{}}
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
	if err := m.acceptPlannerDecision(ctx, backing, decision, snapshot); err != nil {
		return err
	}
	m.log.Info("planner decision", "id", decision.ID, "keep_seconds", keep.Makespan, "plan_seconds", plan.Makespan, "reasons", decision.Reasons)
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
			if strings.HasPrefix(id, "runtime-queue:") {
				complete = false
				break
			}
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
