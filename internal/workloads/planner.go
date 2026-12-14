package workloads

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
	"vram-governor/internal/trace"
)

type runtimePlacementState = store.RuntimePlacementState

type plannerControl struct {
	derived         workloadDerivedCache
	candidateStatus plannerCandidateStatus
	statusRuntime   atomic.Pointer[store.PlannerRuntime]
	diskMode        string
	disks           map[string]planner.DiskInventory
	diskInvalid     map[string]bool
	observedDigest  string

	passStarted       time.Time
	passCompleted     time.Time
	passExpected      time.Duration
	passCost          capability.Distribution
	passError         string
	passStop          string
	decisionReadMu    sync.Mutex
	decisionReadBytes uint64
	decisionReadTime  time.Duration
	scoresLoaded      bool
	scoreCursorAt     time.Time
	scoreCursorID     string
	pendingScores     map[string]store.PlannerDecision
	scoreOutcomes     map[string]store.WorkloadOutcome
	scoresAt          time.Time
	scatterAfter      time.Time
	scatterIDs        map[string]bool
	scatterRatios     []float64
	scatterEvidence   map[string]plannerRatio
	scatterMu         sync.Mutex
	snapshotKey       string
	snapshotCache     planner.Snapshot
	// the planner pass's latest full snapshot, for readers that tolerate a
	// few seconds of age (RAM hints) instead of building their own
	passSnapshot   planner.Snapshot
	passSnapshotAt time.Time
	capViews          []planner.CapabilityView
	historyAfter      time.Time
	historyRows       map[string]trace.Record
	jobMeasurements   map[string]domain.ExecutionPerformance
	historyRevisions  map[string]uint64
	runtimeFacts      map[string]runtimeSample
	historyMu         sync.Mutex
	objective         planner.Objective
	// lastThroughput mirrors objective for readers that must not wait on mu
	// (admission): a busy planner must not flip admission to latency mode.
	lastThroughput                                      atomic.Bool
	improvementCurve                                    planner.ImprovementCurve
	exploration                                         planner.ExplorationState
	passEvaluations, passFloorCovered, passFloorOptions int
	passBestAlternativeGain                             float64
	passFloorComplete                                   bool
	passAlternativeEvaluated                            bool
	passNoSearchReason                                  string
	evaluationSamples                                   capability.Distribution
	queueIntervals                                      capability.Distribution
	queueChangedAt                                      time.Time

	runtimes      map[string]runtimePlacementState
	ramPlan       planner.Plan
	ramPlanAt     time.Time
	mu            sync.Mutex
	mode          string
	liveModels    []string
	shadowModels  map[string]string
	failures      map[string]int
	preferred     map[string]string
	executorWatch plannerExecutorWatch
	active        []store.PlannerAction
	unusable      map[string]string
	passMu        sync.Mutex
	kick          chan struct{}
	lastDigest    string
	// A bounded working set of capability observations, read incrementally.
	capRecords []capability.Record
	capAfter   int64
	// Current residency facts and a queue-sized transition sample.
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
			// Watchdog holds live in memory only, so after a restart nothing owns a
			// persisted watchdog shadow and it would never clear. A model that is
			// still blocked is held again on the watchdog's next pass.
			if dropWatchdogShadows(&v) {
				if err := backing.SavePlannerRuntime(context.Background(), v); err != nil {
					return err
				}
			}
			m.applyPlannerRuntime(v)
			return nil
		}
		if err != store.ErrNotFound {
			return err
		}
	}
	return m.SetPlannerRuntime(context.Background(), mode, models, objective)
}

func dropWatchdogShadows(v *store.PlannerRuntime) bool {
	changed := false
	for model, reason := range v.ShadowModels {
		if strings.HasPrefix(reason, "progress watchdog:") {
			delete(v.ShadowModels, model)
			changed = true
		}
	}
	return changed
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
	if !m.planner.mu.TryLock() {
		if v := m.planner.statusRuntime.Load(); v != nil {
			return v.Mode
		}
		return "shadow"
	}
	defer m.planner.mu.Unlock()
	if m.planner.mode == "" {
		return "shadow"
	}
	return m.planner.mode
}

// plannerLoop has its own coalescing wakeup. Plans advance on observed changes,
// with a measured executor deadline when an active action needs a wakeup.
func (m *Manager) plannerLoop(ctx context.Context) {
	m.restorePlannerActions(ctx)
	for {
		m.planner.mu.Lock()
		deadline := m.planner.executorWatch.deadline()
		m.planner.mu.Unlock()
		var alarm <-chan time.Time
		var timer *time.Timer
		if !deadline.IsZero() {
			timer = time.NewTimer(max(0, time.Until(deadline)))
			alarm = timer.C
		}
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return
		case <-m.planner.kick:
		case <-alarm:
		}
		if timer != nil {
			timer.Stop()
		}
		if err := m.plannerPass(ctx); err != nil && ctx.Err() == nil {
			m.log.Warn("planner pass failed", "error", err)
		}
	}
}
func (m *Manager) plannerPass(ctx context.Context) (passErr error) {
	m.planner.passMu.Lock()
	defer m.planner.passMu.Unlock()
	ctx, finishPass := m.beginPlannerPass(ctx)
	defer func() { finishPass(passErr) }()
	if active, err := m.advancePlannerActions(ctx); active || err != nil {
		m.plannerNoSearch("executor action advanced or awaiting measured deadline")
		return err
	}
	if m.PlannerMode() == "off" {
		m.plannerNoSearch("planner mode off")
		return nil
	}
	if started, err := m.resumeIdleRuntimeDemand(ctx); started || err != nil {
		m.plannerNoSearch("idle runtime demand resumed before search")
		return err
	}
	backing, ok := m.store.(store.PlannerStore)
	if !ok {
		m.plannerNoSearch("planner store unavailable")
		return nil
	}
	if err := m.scorePlanner(ctx, backing); err != nil {
		return err
	}
	snapshot, err := m.PlannerSnapshot(ctx)
	if err != nil {
		return err
	}
	if retired, err := m.retirePlannerDeadlocks(ctx, backing, snapshot); err != nil {
		return err
	} else if retired {
		return nil
	}
	snapshot = m.plannerEligibleSnapshot(snapshot)
	if len(snapshot.Jobs) == 0 {
		m.plannerNoSearch("snapshot has no jobs")
		return nil
	}
	m.plannerProgress()
	digestSnapshot := snapshot
	digestSnapshot.EvaluationCost = capability.Distribution{}
	digestSnapshot.QueueChange = capability.Distribution{}
	digest := plannerAdmissionDigest(digestSnapshot)
	m.planner.mu.Lock()
	same := m.planner.lastDigest == digest
	m.planner.mu.Unlock()
	if same {
		m.planner.mu.Lock()
		m.planner.passNoSearchReason = "snapshot unchanged after completed search"
		m.planner.mu.Unlock()
		return nil
	}
	budget := planner.BudgetFromContext(ctx)
	if budget.Deadline().IsZero() {
		window := max(time.Since(m.planner.passStarted), planner.ClockResolution()) * time.Duration(max(1, len(snapshot.Candidates)+len(snapshot.Placements)+len(snapshot.Jobs)))
		budget.LimitWindow(window)
	}
	startedBaseline := time.Now()
	keep := planner.KeepWithin(snapshot, budget)
	if snapshot.EvaluationCost.Count == 0 {
		snapshot.EvaluationCost = capability.Measure([]float64{max(time.Since(startedBaseline), planner.ClockResolution()).Seconds()})
	}
	started := time.Now()
	plan := planner.SearchWithin(snapshot, budget, keep)
	m.planner.mu.Lock()
	m.planner.passStop = budget.Reason()
	m.planner.passNoSearchReason = plan.NoSearchReason
	m.planner.passEvaluations = plan.Evaluations
	m.planner.passFloorCovered, m.planner.passFloorOptions = plan.FloorCovered, plan.FloorOptions
	m.planner.passFloorComplete = plan.FloorComplete
	m.planner.passBestAlternativeGain, m.planner.passAlternativeEvaluated = plan.BestAlternativeGain, plan.AlternativeEvaluated
	m.planner.mu.Unlock()
	if plan.Evaluations > 0 {
		m.planner.mu.Lock()
		m.planner.evaluationSamples = capability.Pool(m.planner.evaluationSamples, capability.Distribution{Mean: max(time.Since(started), planner.ClockResolution()).Seconds() / float64(plan.Evaluations), Count: 1})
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
		m.planner.mu.Lock()
		// An interrupted floor is unfinished work, even when its incumbent wins.
		// Do not turn a transient budget stop into a permanent digest skip.
		if plannerSearchComplete(plan) {
			m.planner.lastDigest = digest
		}
		m.planner.mu.Unlock()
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
	m.rememberPlannerScore(decision)
	m.planner.mu.Lock()
	if plannerSearchComplete(plan) {
		m.planner.lastDigest = digest
	}
	m.planner.mu.Unlock()
	m.plannerProgress()
	if err := m.acceptPlannerDecision(ctx, backing, decision, snapshot); err != nil {
		return err
	}
	m.log.Info("planner decision", "id", decision.ID, "keep_seconds", keep.Makespan, "plan_seconds", plan.Makespan, "reasons", decision.Reasons)
	return nil
}
func (m *Manager) scorePlanner(ctx context.Context, backing store.PlannerStore) error {
	now := time.Now()
	if !m.planner.scoresAt.IsZero() && now.Sub(m.planner.scoresAt) < runtimeFailureProbeCadence {
		return nil
	}
	var scorePage []store.PlannerDecision
	if projected, ok := backing.(store.PlannerScoreStore); ok {
		rows, err := projected.ListPlannerScorePage(ctx, m.planner.scoreCursorAt, m.planner.scoreCursorID, m.plannerEvidenceCapacity())
		if err != nil {
			return err
		}
		scorePage = rows
		for _, d := range rows {
			m.planner.scoreCursorAt, m.planner.scoreCursorID = d.At, d.ID
		}
		if len(rows) == 0 {
			m.planner.scoreCursorAt = time.Time{}
			m.planner.scoreCursorID = ""
		}
		m.planner.scoresLoaded = true
	} else if !m.planner.scoresLoaded {
		decisions, err := m.plannerDecisionBatch(ctx, backing, time.Time{})
		if err != nil {
			return err
		}
		for _, d := range decisions {
			if d.ActualSeconds == nil && d.ActualFinishedAt == nil {
				m.rememberPlannerScore(d)
			}
		}
		if planner.BudgetFromContext(ctx).Stop() {
			return nil
		}
		m.planner.scoresLoaded = true
	}

	decisions := make([]store.PlannerDecision, 0, len(m.planner.pendingScores)+len(scorePage))
	seen := map[string]bool{}
	for _, d := range m.planner.pendingScores {
		decisions = append(decisions, d)
		seen[d.ID] = true
	}
	// Evaluate the recovered page even if its decisions predate the retained
	// working set. Pruning cannot make an old pending score unreachable.
	for _, d := range scorePage {
		if seen[d.ID] {
			continue
		}
		synthetic := false
		for _, id := range d.JobIDs {
			synthetic = synthetic || strings.HasPrefix(id, "runtime-queue:")
		}
		if !synthetic {
			decisions = append(decisions, d)
			seen[d.ID] = true
		}
	}
	ratioCapacity := m.plannerEvidenceCapacity()
	if len(decisions) == 0 {
		m.planner.scoreOutcomes = nil
		m.planner.scoresAt = now
		return nil
	}
	projection, ok := m.store.(store.ControllerProjectionStore)
	if !ok {
		return fmt.Errorf("planner scoring requires workload outcome projection")
	}
	if m.planner.scoreOutcomes == nil {
		m.planner.scoreOutcomes = map[string]store.WorkloadOutcome{}
	}
	needed := map[string]bool{}
	for _, d := range decisions {
		for _, id := range d.JobIDs {
			needed[id] = true
		}
	}
	ids := make([]string, 0, len(needed))
	for id := range needed {
		ids = append(ids, id)
	}
	revisions, err := projection.ListWorkloadRevisions(ctx, ids)
	if err != nil {
		return err
	}
	changed := []string{}
	for _, r := range revisions {
		if cached, ok := m.planner.scoreOutcomes[r.ID]; !ok || cached.Revision != r.Revision {
			changed = append(changed, r.ID)
		}
	}
	if len(changed) > 0 {
		outcomes, err := projection.ListWorkloadOutcomes(ctx, changed)
		if err != nil {
			return err
		}
		for _, outcome := range outcomes {
			m.planner.scoreOutcomes[outcome.ID] = outcome
		}
	}
	for id := range m.planner.scoreOutcomes {
		if !needed[id] {
			delete(m.planner.scoreOutcomes, id)
		}
	}
	m.planner.scoresAt = now

	for _, d := range decisions {
		complete := true
		last := d.At
		failed := 0
		for _, id := range d.JobIDs {
			if strings.HasPrefix(id, "runtime-queue:") {
				complete = false
				break
			}
			w, known := m.planner.scoreOutcomes[id]
			if !known {
				complete = false
				continue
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
			actual := last.Sub(d.At).Seconds()
			if err := backing.ScorePlannerDecision(ctx, d.ID, last, actual, failed); err != nil {
				return err
			}
			delete(m.planner.pendingScores, d.ID)
			m.planner.mu.Lock()
			if d.At.Before(m.planner.scatterAfter) && failed == 0 && actual > 0 && d.PredictedMakespan > 0 && d.KeepMakespan > 0 {
				m.rememberPlannerRatioLocked(d.ID, d.At, actual/d.PredictedMakespan, ratioCapacity)
			}
			m.planner.mu.Unlock()
		}
	}
	m.prunePlannerScores(m.plannerEvidenceCapacity())
	return nil
}

// Only scalar prediction and job identity survive scoring. Full journal plans
// are read once on recovery, rather than copied on every admission signal.
// passMu owns this map; no background scoring goroutines accumulate.
func (m *Manager) rememberPlannerScore(d store.PlannerDecision) {
	for _, id := range d.JobIDs {
		if strings.HasPrefix(id, "runtime-queue:") {
			return
		}
	}
	if m.planner.pendingScores == nil {
		m.planner.pendingScores = map[string]store.PlannerDecision{}
	}
	m.planner.pendingScores[d.ID] = store.PlannerDecision{ID: d.ID, At: d.At, JobIDs: append([]string(nil), d.JobIDs...), KeepMakespan: d.KeepMakespan, PredictedMakespan: d.PredictedMakespan}
	m.prunePlannerScores(m.plannerEvidenceCapacity())
}

func (m *Manager) prunePlannerScores(capacity int) {
	for len(m.planner.pendingScores) > capacity {
		oldest := ""
		var at time.Time
		for id, entry := range m.planner.pendingScores {
			if oldest == "" || entry.At.Before(at) {
				oldest, at = id, entry.At
			}
		}
		delete(m.planner.pendingScores, oldest)
	}
}

// throughputObjective reports the operator's planner objective. Latency mode
// keeps the per-request route preference even for deep queues.
func (m *Manager) throughputObjective() bool {
	if !m.planner.mu.TryLock() {
		return m.planner.lastThroughput.Load()
	}
	defer m.planner.mu.Unlock()
	throughput := m.planner.objective.Effective() == planner.Throughput
	m.planner.lastThroughput.Store(throughput)
	return throughput
}
