package workloads

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func (m *Manager) setPlannerRuntimeLocked(v store.PlannerRuntime) {
	m.planner.objective = v.Objective.Effective()
	m.planner.lastThroughput.Store(m.planner.objective == planner.Throughput)
	m.planner.runtimes = v.Runtimes
	m.planner.mode = v.Mode
	m.planner.diskMode = v.DiskMode
	m.planner.liveModels = append([]string{}, v.LiveModels...)
	m.planner.shadowModels = v.ShadowModels
	m.planner.failures = v.Failures
	m.restorePlannerFailureMarkersLocked()
	m.planner.preferred = v.Preferred
	m.planner.factsAt = time.Time{}
	m.planner.lastDigest = ""
	snapshot := m.plannerRuntimeLocked()
	m.planner.statusRuntime.Store(&snapshot)
}
func (m *Manager) applyPlannerRuntime(v store.PlannerRuntime) {
	m.planner.mu.Lock()
	m.setPlannerRuntimeLocked(v)
	m.planner.mu.Unlock()
	m.signal()
}
func (m *Manager) PlannerRuntime() store.PlannerRuntime {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	return m.plannerRuntimeLocked()
}
func (m *Manager) plannerRuntimeLocked() store.PlannerRuntime {
	v := store.PlannerRuntime{DiskMode: m.planner.diskMode, Objective: m.planner.objective.Effective(), Runtimes: map[string]runtimePlacementState{}, Mode: m.planner.mode, LiveModels: append([]string{}, m.planner.liveModels...), ShadowModels: map[string]string{}, Failures: map[string]int{}, Preferred: map[string]string{}}
	if v.DiskMode == "" {
		v.DiskMode = "shadow"
	}
	if v.Mode == "" {
		v.Mode = "shadow"
	}
	for k, state := range m.planner.runtimes {
		v.Runtimes[k] = state
	}
	for k, target := range m.planner.preferred {
		v.Preferred[k] = target
	}
	for k, r := range m.planner.shadowModels {
		v.ShadowModels[k] = r
	}
	for k, n := range m.planner.failures {
		v.Failures[k] = n
	}
	return v
}
func (m *Manager) plannerLiveLocked(model string) bool {
	if !m.plannerHealthyLocked(time.Now()) || m.planner.mode != "live" || m.planner.shadowModels[model] != "" {
		return false
	}
	if runtimeModelClass(model) != "" {
		return containsString(m.planner.liveModels, model)
	}
	return len(m.planner.liveModels) == 0 || containsString(m.planner.liveModels, model)
}
func (m *Manager) plannerLive(model string) bool {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	return m.plannerLiveLocked(model)
}
func (m *Manager) plannerPreferred(model string) string {
	if !m.planner.mu.TryLock() {
		return ""
	}
	defer m.planner.mu.Unlock()
	if !m.plannerLiveLocked(model) && !(runtimeModelClass(model) != "" && m.plannerPlacementLiveLocked(planner.Placement{ID: m.planner.preferred[model], Model: model, RuntimeClass: runtimeModelClass(model)})) {
		return ""
	}
	return m.planner.preferred[model]
}

// plannerAdmissionBlocked fences only a draining placement. The mode check
// makes shadow an immediate admission kill switch, including during node I/O.
func (m *Manager) plannerAdmissionBlocked(t Target, model string) bool {
	if m.progressSafe(t.Adapter, model) {
		return false
	}
	if class := runtimeClass(t.Adapter); class != "" {
		model = runtimeModel(class)
	}
	if !m.planner.mu.TryLock() {
		return false
	}
	defer m.planner.mu.Unlock()
	if !m.plannerPlacementLiveLocked(planner.Placement{ID: t.ID, Model: model, RuntimeClass: runtimeClass(t.Adapter)}) {
		return false
	}
	if m.planner.runtimes[t.ID].Paused {
		return true
	}
	for _, a := range m.planner.active {
		w := m.planner.executorWatch
		if w.id == a.ID && !time.Now().Before(w.deadline()) {
			// Physical command/lease fences remain authoritative; expired
			// advisory intent cannot keep admission drained during node I/O.
			continue
		}
		if a.FinishedAt != nil {
			continue
		}
		// A future unload is not a drain instruction until an instance load
		// has completed. The cursor advances only after agent readiness.
		starting := false
		for i, step := range a.Steps {
			starting = starting || step.Kind == "load" && step.Mechanism == "instance" && i >= a.Next && !a.Rollback
		}
		if starting {
			continue
		}
		for i, step := range a.Steps {
			if (step.Kind == "unload" || step.Kind == "park") && step.Placement.ID == t.ID && step.Placement.Model == model && (!a.Rollback || i >= a.Next) {
				return true
			}
		}
	}
	return false
}
func (m *Manager) plannerEligibleSnapshot(s planner.Snapshot) planner.Snapshot {
	if m.PlannerMode() != "live" {
		status := plannerSnapshotStatus(s, plannerCandidateStatus{Total: len(s.Candidates) + len(s.Removed), Eligible: len(s.Candidates), Removed: append([]removedPlannerCandidate{}, s.Removed...)})
		m.planner.mu.Lock()
		m.recordCandidateStatusLocked(status)
		m.planner.mu.Unlock()
		return s
	}
	return m.filterPlannerCandidates(s)
}

// PlannerPredictionError is common-bias-free median scatter over scored decisions.
// Every observation contributes; there is no sample minimum or default margin.
func (m *Manager) PlannerPredictionError(ctx context.Context) (float64, int, error) {
	d, err := m.plannerPredictionScatter(ctx)
	return d.Mean, d.Count, err
}

func (m *Manager) plannerPredictionScatter(ctx context.Context) (capability.Distribution, error) {
	releaseMemory := planner.EnterPlanning()
	defer releaseMemory()
	backing, ok := m.store.(store.PlannerStore)
	if !ok {
		return capability.Distribution{}, nil
	}
	capacity := m.plannerEvidenceCapacity()
	m.planner.scatterMu.Lock()
	defer m.planner.scatterMu.Unlock()
	m.planner.mu.Lock()
	since := m.planner.scatterAfter
	m.planner.mu.Unlock()
	rows, err := m.plannerDecisionBatch(ctx, backing, since)
	if err != nil {
		return capability.Distribution{}, err
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	if m.planner.scatterIDs == nil {
		m.planner.scatterIDs = map[string]bool{}
	}
	for _, d := range rows {
		if d.At.After(m.planner.scatterAfter) {
			m.planner.scatterAfter = d.At
		}
		if d.ActualSeconds == nil || *d.ActualSeconds <= 0 || d.FailedJobs != 0 || d.PredictedMakespan <= 0 || d.KeepMakespan <= 0 || m.planner.scatterIDs[d.ID] {
			continue
		}
		m.rememberPlannerRatioLocked(d.ID, d.At, *d.ActualSeconds/d.PredictedMakespan, capacity)
		m.planner.scatterIDs[d.ID] = true
	}
	m.rememberPlannerRatioLocked("", time.Time{}, 0, capacity)
	// Only records at the cursor need deduplication. Older late scores enter via
	// scorePlanner; their full historical plans are never fetched again.
	ids := map[string]bool{}
	for _, d := range rows {
		if d.At.Equal(m.planner.scatterAfter) && m.planner.scatterIDs[d.ID] {
			ids[d.ID] = true
		}
	}
	m.planner.scatterIDs = ids
	values := append([]float64(nil), m.planner.scatterRatios...)

	n := len(values)
	// A plan is chosen by comparing two predictions from the same model, so a
	// consistent bias (the planner ran 20% optimistic in production) cancels
	// out. What decides whether a predicted gain is real is the scatter left
	// after removing that bias: median |ratio/median ratio - 1| (17%).
	bias := median(values)
	if bias <= 0 {
		return capability.Distribution{Count: n}, nil
	}
	residuals := make([]float64, n)
	for i, r := range values {
		residuals[i] = math.Abs(r/bias - 1)
	}
	d := capability.Measure(residuals)
	d.Mean = median(residuals)
	return d, nil
}

func median(values []float64) float64 {
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n%2 == 0 {
		return (sorted[n/2-1] + sorted[n/2]) / 2
	}
	return sorted[n/2]
}
func (m *Manager) restorePlannerActions(ctx context.Context) {
	if backing, ok := m.store.(store.PlannerExecutorStore); ok {
		rows, err := backing.ListPlannerActions(ctx, true, 0)
		if err != nil {
			m.log.Warn("restore planner actions", "error", err)
			return
		}
		m.planner.mu.Lock()
		m.planner.active = rows
		m.planner.mu.Unlock()
		history, err := backing.ListPlannerActions(ctx, false, 0)
		if err != nil {
			m.log.Warn("restore planner option failures", "error", err)
			return
		}
		m.planner.mu.Lock()
		before := len(m.planner.failures)
		for _, a := range history {
			m.clearPlannerDrainFailureLocked(a)
		}
		migrated := len(m.planner.failures) != before
		for _, a := range history {
			if a.State == "abandoned" || a.Rollback {
				m.rememberPlannerFailureLocked(a)
			}
		}
		runtime := m.plannerRuntimeLocked()
		m.planner.mu.Unlock()
		if migrated {
			if err := backing.SavePlannerRuntime(ctx, runtime); err != nil {
				m.log.Warn("persist planner drain timeout migration", "error", err)
			}
		}
	}
}
func (m *Manager) acceptPlannerDecision(ctx context.Context, backing store.PlannerStore, d store.PlannerDecision, s planner.Snapshot) error {
	if m.simpleLLMEnabled() {
		for _, hold := range d.Plan.Holds {
			if hold.Placement.RuntimeClass == "" {
				// Simple mode leaves llama.cpp placement and model swapping to
				// the advertised routers. Runtime-class planners remain active.
				return nil
			}
		}
	}
	// A stale decision cannot bypass failed-option exclusion.
	m.planner.mu.Lock()
	blocked := false
	for _, h := range d.Plan.Holds {
		p := h.Placement
		key := plannerOptionKey(p)
		blocked = blocked || m.planner.unusable[key+"/"+plannerOptionState(s, p)] != "" || m.planner.unusable[key+"/"] != ""
	}
	m.planner.mu.Unlock()
	if blocked {
		return nil
	}
	// Background disk reconciliation owns fetching. Do not displace serving
	// instances until telemetry confirms the verified copy actually exists.
	for _, h := range d.Plan.Holds {
		if h.Placement.Fetch != nil {
			return nil
		}
	}
	if journal, ok := m.store.(store.PlannerExecutorStore); ok {
		rows, err := journal.ListPlannerActions(ctx, true, 0)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			return nil
		}
	}
	if m.PlannerMode() != "live" {
		return nil
	}
	margin, samples, err := m.PlannerPredictionError(ctx)
	if err != nil {
		return err
	}
	before := planner.Keep(s)
	after := d.Plan
	// Old decision journals carry scalar predictions; reconstruct their objective.
	if before.ExpectedCost == 0 {
		before.ExpectedCost = d.KeepMakespan
	}
	if after.ExpectedCost == 0 {
		after.ExpectedCost = d.PredictedMakespan
	}
	scatter := capability.Distribution{Mean: margin, Count: samples}
	if s.PredictionScatter.Count == 0 {
		before.CostSpread = math.Hypot(before.CostSpread, before.ExpectedCost*math.Sqrt(scatter.Mean*scatter.Mean+scatter.PredictiveVariance()))
		after.CostSpread = math.Hypot(after.CostSpread, after.ExpectedCost*math.Sqrt(scatter.Mean*scatter.Mean+scatter.PredictiveVariance()))
	}
	if !planner.ShouldChange(before, after) {
		return nil
	}
	m.plannerProgress()
	preferred := map[string]string{}
	for _, h := range d.Plan.Holds {
		if m.plannerPlacementLive(h.Placement) {
			preferred[h.Placement.Model] = h.Placement.ID
		}
	}
	m.planner.mu.Lock()
	if m.planner.mode != "live" {
		m.planner.mu.Unlock()
		return nil
	}
	runtime := store.PlannerRuntime{DiskMode: m.planner.diskMode, Objective: m.planner.objective.Effective(), Runtimes: m.planner.runtimes, Mode: m.planner.mode, LiveModels: m.planner.liveModels, Failures: m.planner.failures, ShadowModels: m.planner.shadowModels, Preferred: preferred}
	if journal, ok := m.store.(store.PlannerExecutorStore); ok {
		if err := journal.SavePlannerRuntime(ctx, runtime); err != nil {
			m.planner.mu.Unlock()
			return err
		}
	}
	m.planner.preferred = preferred
	m.planner.mu.Unlock()
	journal, ok := m.store.(store.PlannerExecutorStore)
	if !ok {
		return fmt.Errorf("planner executor store unavailable")
	}
	// Start one durable operation, then replan from the observed result. This
	// serializes all cards, including overlaps between different router routes.
	for _, h := range d.Plan.Holds {
		p := h.Placement
		p.StartState = plannerOptionState(s, p)
		if !m.plannerPlacementLive(p) {
			continue
		}
		resident := false
		for _, old := range s.Placements {
			if planner.Same(old, p) {
				resident = true
			}
		}
		if resident {
			continue
		}
		a := store.PlannerAction{ID: d.ID + ":" + p.Model, PlanID: d.ID, Action: planner.Action{Kind: "load", Model: p.Model, To: p.ID}, State: "running", StartedAt: time.Now().UTC(), Parked: []string{}}
		reasons := []string{}
		for _, reason := range d.Plan.Actions {
			if reason.To == p.ID || reason.From != "" {
				reasons = append(reasons, reason.Reason)
			}
		}
		a.Action.Reason = strings.Join(reasons, "; ")
		allowed := true
		restarts := []store.PlannerStep{}
		for _, old := range s.Placements {
			moveSource := false
			if m.targetByID(p.ID).ID == "" && p.RuntimeClass == "" && old.Model == p.Model {
				moveSource = true
				for _, keep := range d.Plan.Holds {
					if planner.Same(keep.Placement, old) {
						moveSource = false
					}
				}
			}
			if !moveSource && (old.NodeID != p.NodeID || !cardsOverlap(old.Cards, p.Cards)) {
				continue
			}
			if !m.plannerPlacementLive(old) {
				allowed = false
				break
			}
			park := false
			for _, j := range s.Jobs {
				if j.Running && j.PlacementID == old.ID {
					park = true
				}
			}
			if park && old.RuntimeClass != "" {
				allowed = false
				break
			}
			if park {
				a.Steps = append(a.Steps, store.PlannerStep{Kind: "park", Placement: old})
				a.Action.Kind = "park-and-move"
			}
			if old.RuntimeClass != "" {
				queued := false
				for _, j := range s.Jobs {
					queued = queued || j.Model == old.Model
				}
				if queued {
					found := false
					for _, h := range d.Plan.Holds {
						q := h.Placement
						if q.Model == old.Model && q.ID != old.ID && (q.NodeID != p.NodeID || !cardsOverlap(q.Cards, p.Cards)) && m.plannerPlacementLive(q) {
							restarts = append(restarts, store.PlannerStep{Kind: "load", Placement: q})
							found = true
							break
						}
					}
					if !found {
						allowed = false
						break
					}
				}
			}
			a.Steps = append(a.Steps, store.PlannerStep{Kind: "unload", Placement: old})
			a.Action.From = old.ID
		}
		if !allowed {
			continue
		}
		a.Steps = append(a.Steps, restarts...)
		a.Steps = append(a.Steps, m.plannerDisplacedLoads(s, d.Plan, a.Steps, p)...)
		if m.targetByID(p.ID).ID == "" && p.RuntimeClass == "" {
			// Instance starts are transactional with respect to serving work:
			// preflight/start/ready precedes every park or unload. Shared-card
			// conflicts fail explicitly rather than waiting on our own drain.
			a.Steps = append([]store.PlannerStep{{Kind: "load", Placement: p}}, a.Steps...)
			a.Steps = append(a.Steps, store.PlannerStep{Kind: "resume", Placement: p})
		} else {
			a.Steps = append(a.Steps, store.PlannerStep{Kind: "load", Placement: p}, store.PlannerStep{Kind: "resume", Placement: p})
		}
		if err = m.bindPlannerSteps(ctx, &a); err != nil {
			return err
		}
		if err = journal.SavePlannerAction(ctx, a); err != nil {
			return err
		}
		m.planner.mu.Lock()
		m.planner.active = []store.PlannerAction{a}
		m.planner.mu.Unlock()
		m.signal()
		return nil
	}
	// A plan can shed a redundant resident without loading a new copy.
	for _, action := range d.Plan.Actions {
		if action.From == "" || (runtimeModelClass(action.Model) == "" && !m.plannerLive(action.Model)) {
			continue
		}
		var p planner.Placement
		for _, old := range s.Placements {
			if old.ID == action.From && old.Model == action.Model {
				p = old
				break
			}
		}
		if p.RuntimeClass != "" {
			busy := false
			for _, j := range s.Jobs {
				busy = busy || j.Model == p.Model
			}
			if busy {
				continue
			}
		}
		if p.ID == "" || !m.plannerPlacementLive(p) {
			continue
		}
		a := store.PlannerAction{ID: d.ID + ":" + p.ID + ":" + p.Model, PlanID: d.ID, Action: action, State: "running", StartedAt: time.Now().UTC()}
		if action.Kind == "park-and-move" {
			a.Steps = append(a.Steps, store.PlannerStep{Kind: "park", Placement: p})
		}
		a.Steps = append(a.Steps, store.PlannerStep{Kind: "unload", Placement: p})
		if err = journal.SavePlannerAction(ctx, a); err != nil {
			return err
		}
		m.planner.mu.Lock()
		m.planner.active = []store.PlannerAction{a}
		m.planner.mu.Unlock()
		m.signal()
		return nil
	}
	return nil
}
func (m *Manager) savePlannerAction(ctx context.Context, a store.PlannerAction) error {
	backing := m.store.(store.PlannerExecutorStore)
	if err := backing.SavePlannerAction(ctx, a); err != nil {
		return err
	}
	m.planner.mu.Lock()
	m.planner.active = []store.PlannerAction{a}
	m.planner.factsAt = time.Time{}
	m.planner.mu.Unlock()
	return nil
}
func (m *Manager) advancePlannerActions(ctx context.Context) (bool, error) {
	backing, ok := m.store.(store.PlannerExecutorStore)
	if !ok {
		return false, nil
	}
	rows, err := backing.ListPlannerActions(ctx, true, 0)
	if err != nil {
		return true, err
	}
	m.planner.mu.Lock()
	m.planner.active = rows
	m.planner.mu.Unlock()
	if len(rows) == 0 {
		m.planner.mu.Lock()
		m.planner.executorWatch = plannerExecutorWatch{}
		m.planner.mu.Unlock()
		return false, nil
	}
	parentCtx := ctx
	a := rows[len(rows)-1]
	// Journals accepted by an older controller may still have drain-first
	// ordering. Upgrade untouched actions before executing any source step.
	if !a.Rollback {
		for i, step := range a.Steps {
			if step.Kind != "load" || step.Mechanism != "instance" || step.Placement.ID != a.Action.To || i == 0 {
				continue
			}
			if a.Next != 0 {
				return true, m.rollbackPlannerAction(ctx, &a, "legacy instance move reached source before destination start")
			}
			a.Steps = append([]store.PlannerStep{step}, append(a.Steps[:i:i], a.Steps[i+1:]...)...)
			if err := m.savePlannerAction(ctx, a); err != nil {
				return true, err
			}
			break
		}
	}
	if a.Next < len(a.Steps) {
		deadline, e := m.plannerExecutorDeadline(ctx, a, time.Now().UTC())
		if e != nil {
			return true, e
		}
		if !time.Now().Before(deadline) {
			return true, m.abandonPlannerAction(ctx, &a)
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(context.WithValue(ctx, plannerExecutorContextKey{}, a.ID), deadline)
		defer cancel()
	}
	for _, step := range a.Steps {
		if m.progressPlannerHeld(step.Placement.ID, step.Placement.Model) {
			return true, nil
		}
	}
	if !a.Rollback && !m.plannerActionLive(a) {
		// Completed node commands are observed below; undo a move whose new copy
		// has not loaded yet. Parked jobs remain queued with their resume state.
		loaded := false
		for _, step := range a.Steps {
			if step.Kind == "load" {
				loaded = m.plannerResident(ctx, step.Placement)
			}
		}
		if !loaded {
			return true, m.rollbackPlannerAction(ctx, &a, "planner switched to shadow")
		}
	}
	if a.Next >= len(a.Steps) {
		return true, m.finishPlannerAction(ctx, &a)
	}
	step := a.Steps[a.Next]
	if !a.Rollback && (step.Placement.RuntimeClass != "" || step.Placement.Model != a.Action.Model) && !m.plannerPlacementLive(step.Placement) {
		return true, m.rollbackPlannerAction(ctx, &a, "planner switched to shadow")
	}
	var done bool
	if m.simpleLLMEnabled() && step.Placement.RuntimeClass == "" {
		done = true
	} else {
		switch step.Kind {
		case "park":
			done, err = m.parkPlannerPlacement(ctx, &a, step.Placement)
		case "unload":
			done, err = m.plannerResidencyStep(ctx, &a, step.Placement, false)
		case "load":
			done, err = m.plannerResidencyStep(ctx, &a, step.Placement, true)
		case "resume":
			done, err = m.plannerResumeStep(ctx, a, step.Placement)
		default:
			err = fmt.Errorf("unknown planner step %q", step.Kind)
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			if parentCtx.Err() == nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
				a.Error = err.Error()
				return true, m.abandonPlannerAction(context.WithoutCancel(ctx), &a)
			}
			return true, err
		}
		if a.Rollback {
			return true, err
		}
		a.FailureModel = step.Placement.Model
		a.FailedPlacement = step.Placement.ID
		return true, m.rollbackPlannerAction(ctx, &a, err.Error())
	}
	if done {
		a.Next++
		if err = m.savePlannerAction(ctx, a); err != nil {
			return true, err
		}
		m.signal()
	}
	return true, nil
}
func (m *Manager) plannerResident(ctx context.Context, p planner.Placement) bool {
	if p.RuntimeClass != "" {
		m.planner.mu.Lock()
		defer m.planner.mu.Unlock()
		return !m.planner.runtimes[p.ID].Paused
	}
	if backing, ok := m.store.(store.InstanceStore); ok {
		rows, err := backing.ListInstances(ctx)
		if err == nil {
			for _, v := range rows {
				if v.NodeID == p.NodeID && v.Spec.ModelID == p.Model && cardsEqual(v.Spec.Cards, p.Cards) && v.Spec.Context == p.Context && v.Spec.Slots == p.Slots && v.State == "ready" {
					return true
				}
			}
		}
	}
	p.ID = m.plannerPlacementTarget(ctx, p)
	r, err := m.store.GetModelResidency(ctx, p.ID, p.Model)
	if err == nil && r != nil {
		return r.ObservedTier == domain.ResidencyHotVRAM
	}
	return containsString(m.targetByID(p.ID).ResidentModels, p.Model)
}
func (m *Manager) parkPlannerPlacement(ctx context.Context, a *store.PlannerAction, p planner.Placement) (bool, error) {
	rows, err := m.controllerWorkloadSummaries(ctx)
	if err != nil {
		return false, err
	}
	busy := false
	for _, w := range rows {
		if w.Status != domain.WorkloadRunning || w.Decision.TargetID != p.ID {
			continue
		}
		busy = true
		if !containsString(a.Parked, w.Request.ID) {
			a.Parked = append(a.Parked, w.Request.ID)
			if err = m.savePlannerAction(ctx, *a); err != nil {
				return false, err
			}
		}
		value, ok := m.asyncRuns.Load(w.Request.ID)
		if !ok {
			continue
		}
		ref := value.(asyncRunRef)
		parker, ok := ref.adapter.(runParker)
		if !ok {
			continue
		}
		safe, _ := ref.pauseState()
		if !safe {
			continue
		}
		ref.park(parker, m.targetByID(p.ID), p.Model)
	}
	return !busy && !m.instanceCardsBusy(domain.InstanceSpec{Cards: p.Cards}), nil
}
func (m *Manager) plannerResumeStep(ctx context.Context, a store.PlannerAction, p planner.Placement) (bool, error) {
	p.ID = m.plannerPlacementTarget(ctx, p)
	m.planner.mu.Lock()
	if m.planner.preferred == nil {
		m.planner.preferred = map[string]string{}
	}
	m.planner.preferred[p.Model] = p.ID
	m.planner.mu.Unlock()
	for _, id := range a.Parked {
		w, err := m.store.GetWorkload(ctx, id)
		if err != nil {
			return false, err
		}
		if workloadModel(w) != p.Model {
			continue
		}
		switch w.Status {
		case domain.WorkloadQueued, domain.WorkloadWaiting:
			return false, nil
		case domain.WorkloadRunning:
			if w.Decision.TargetID != p.ID && m.plannerActionLive(a) {
				return false, nil
			}
		}
	}
	return true, nil
}
func (m *Manager) plannerResidencyStep(ctx context.Context, a *store.PlannerAction, p planner.Placement, hot bool) (bool, error) {
	if hot && p.RuntimeClass == "" && m.targetByID(p.ID).ID != "" && !m.plannerResident(ctx, p) {
		ready, err := m.plannerBackgroundLoadReady(ctx, p)
		if err != nil || !ready {
			return false, err
		}
	}
	if p.RuntimeClass != "" {
		return m.plannerRuntimeStep(ctx, a, p, hot)
	}
	mechanism := ""
	if a.Next < len(a.Steps) {
		mechanism = a.Steps[a.Next].Mechanism
	}
	if mechanism == "instance" {
		return m.plannerInstanceStep(ctx, a, p, hot)
	}
	if mechanism == "residency" && m.targetByID(p.ID).ID == "" {
		return false, nil
	}
	if backing, ok := m.store.(store.InstanceStore); ok {
		rows, err := backing.ListInstances(ctx)
		if err != nil {
			return false, err
		}
		for _, v := range rows {
			if v.TargetID == p.ID {
				return m.plannerInstanceStep(ctx, a, p, hot)
			}
		}
	}
	target := m.targetByID(p.ID)
	if target.ID == "" {
		return m.plannerInstanceStep(ctx, a, p, hot)
	}
	if !hot && m.dispatchDemandProtectsPlacement(ctx, target, p.Model) {
		m.log.Info("planner unload skipped for dispatcher demand", "action", a.ID, "route", target.ID, "model", p.Model)
		return true, nil
	}
	desired := reclaimResidencyTier(target)
	if hot {
		desired = domain.ResidencyHotVRAM
	}
	key := fmt.Sprintf("%s:step:%t:%d", a.ID, a.Rollback, a.Next)
	// Reconcile durable command outcomes before any attempt to reserve or send.
	if tr, e := m.store.GetResidencyTransitionByIdempotency(ctx, key); e == nil {
		if tr.Status == domain.ResidencyTransitionSucceeded {
			return true, nil
		}
		if recoverableResidencyTransition(tr) {
			m.recoverResidencyTransitionsForTarget(ctx, p.ID)
			return false, nil
		}
		return false, fmt.Errorf("residency transition %s: %s", tr.ID, tr.Error)
	} else if !errors.Is(e, store.ErrNotFound) {
		return false, e
	}
	if m.plannerResident(ctx, p) == hot {
		return true, nil
	}
	if m.instanceCardsBusy(domain.InstanceSpec{Cards: p.Cards}) {
		return false, nil
	}
	// A planner load must never evict an unplanned copy or another model.
	if hot {
		for _, t := range m.Targets() {
			if t.NodeID != p.NodeID || !cardsOverlap(p.Cards, targetAccelerators(t)) {
				continue
			}
			if runtimeClass(t.Adapter) != "" {
				continue
			}
			for _, model := range t.ResidentModels {
				if t.ID != p.ID || model != p.Model {
					return false, nil
				}
			}
		}
	}
	lifecycle, ok := m.adapterLifecycle(target.Adapter)
	if !ok {
		m.mu.RLock()
		lifecycle = m.controllerResidency
		m.mu.RUnlock()
	}
	if lifecycle == nil {
		return false, fmt.Errorf("target %s cannot change residency", p.ID)
	}
	release, err := m.beginResidencyOperation(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	holder := &domain.Workload{Request: domain.WorkloadRequest{ID: "planner-command:" + key, Disruption: domain.DisruptionLocked}}
	reservation, acquired, _, err := m.reserveTarget(ctx, target, holder, Requirements{})
	if err != nil || !acquired {
		return false, err
	}
	defer m.releaseTarget(context.WithoutCancel(ctx), reservation)
	_, err = m.transitionModel(ctx, lifecycle, target, p.Model, desired, "planner", "planner", "", key, reservation.lease)
	if err != nil {
		if tr, e := m.store.GetResidencyTransitionByIdempotency(context.WithoutCancel(ctx), key); e == nil && recoverableResidencyTransition(tr) {
			return false, nil
		}
	}
	if hot && err != nil {
		m.recordModelLoadFailure(target, p.Model, err.Error())
	}
	if hot && err == nil {
		m.clearModelLoadFailure(target.ID, p.Model)
	}
	return err == nil, err
}

func (m *Manager) dispatchDemandProtectsPlacement(ctx context.Context, target Target, model string) bool {
	m.mu.RLock()
	actorOwned := m.dispatchActorConfig.Enabled && m.dispatchActors[target.ID] != nil && m.dispatchRouteAllowedLocked(target)
	committed := m.dispatchSwitchCommitted[target.ID] != 0
	m.mu.RUnlock()
	if !actorOwned && !committed {
		return false
	}
	rows, err := m.controllerWorkloadSummaries(ctx)
	if err != nil {
		return true
	}
	for _, row := range rows {
		if row == nil || workloadModel(row) != model || row.Request.Adapter != target.Adapter {
			continue
		}
		if row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting {
			m.mu.RLock()
			assigned := m.dispatchJobRoutes[row.Request.ID]
			m.mu.RUnlock()
			if assigned == "" || assigned == target.ID {
				return true
			}
		}
		if row.Status == domain.WorkloadRunning && (row.Decision.TargetID == target.ID || row.Plan != nil && row.Plan.TargetID == target.ID) {
			return true
		}
	}
	return false
}
func (m *Manager) rollbackPlannerAction(ctx context.Context, a *store.PlannerAction, reason string) error {
	if a.Action.FailedOption == nil {
		for _, step := range a.Steps {
			id := a.FailedPlacement
			if id == "" {
				id = a.Action.To
			}
			if step.Placement.ID == id {
				p := step.Placement
				a.Action.FailedOption = &p
				break
			}
		}
	}
	steps := []store.PlannerStep{}
	// Unload the new copy before restoring old card sets. These steps use the
	// same lifecycle path and are themselves journaled and restartable.
	for _, s := range a.Steps {
		if s.Kind == "load" && (m.plannerResident(ctx, s.Placement) || a.Instances[s.Placement.ID] != "") {
			s.Kind = "unload"
			steps = append(steps, s)
		}
	}
	for _, s := range a.Steps {
		if s.Kind == "unload" {
			s.Kind = "load"
			steps = append(steps, s)
		}
	}
	a.Rollback = true
	a.Error = reason
	a.Steps = steps
	a.Next = 0
	a.State = "rolling_back"
	m.planner.mu.Lock()
	m.planner.preferred = nil
	m.planner.lastDigest = ""
	m.rememberPlannerFailureLocked(*a)
	m.planner.mu.Unlock()
	if err := m.savePlannerAction(ctx, *a); err != nil {
		return err
	}
	m.signal()
	return nil
}
func (m *Manager) finishPlannerAction(ctx context.Context, a *store.PlannerAction) error {
	now := time.Now().UTC()
	a.FinishedAt = &now
	a.State = "succeeded"
	if a.Rollback {
		a.State = "rolled_back"
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	v := store.PlannerRuntime{DiskMode: m.planner.diskMode, Objective: m.planner.objective.Effective(), Runtimes: m.planner.runtimes, Mode: m.planner.mode, LiveModels: append([]string{}, m.planner.liveModels...), Failures: map[string]int{}, ShadowModels: map[string]string{}, Preferred: m.planner.preferred}
	for k, n := range m.planner.failures {
		v.Failures[k] = n
	}
	for k, r := range m.planner.shadowModels {
		v.ShadowModels[k] = r
	}
	failureModel := a.FailureModel
	if failureModel == "" {
		failureModel = a.Action.Model
	}
	if a.Rollback && a.Error != "planner switched to shadow" {
		v.Failures[failureModel]++
	} else if !a.Rollback {
		v.Failures[a.Action.Model] = 0
	}
	// Failed placements are excluded by their observed failure, rather than a
	// model-wide failure-count policy that also disables healthy replicas.
	if err := m.store.(store.PlannerExecutorStore).CompletePlannerAction(ctx, *a, v); err != nil {
		return err
	}
	m.planner.failures = v.Failures
	m.planner.shadowModels = v.ShadowModels
	if reason := v.ShadowModels[failureModel]; reason != "" {
		m.log.Warn("planner model returned to shadow", "model", failureModel, "reason", reason)
	}
	m.planner.active = nil
	m.planner.executorWatch = plannerExecutorWatch{}
	m.planner.lastDigest = ""
	m.planner.factsAt = time.Time{}
	m.signal()
	return nil
}
