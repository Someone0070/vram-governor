package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func runtimeClass(adapter string) string {
	switch adapter {
	case "speech", "comfy":
		return adapter
	}
	return ""
}
func runtimeModel(adapter string) string {
	if c := runtimeClass(adapter); c != "" {
		return c + ":*"
	}
	return ""
}
func runtimeModelClass(model string) string {
	for _, c := range []string{"speech", "comfy"} {
		if strings.HasPrefix(model, c+":") {
			return c
		}
	}
	return ""
}
func medianRuntime(values []float64, fallback float64) float64 {
	if len(values) == 0 {
		return fallback
	}
	sort.Float64s(values)
	return values[len(values)/2]
}
func runtimeHistoryKey(w *domain.Workload) string {
	var body struct{ Model, Operation string }
	_ = json.Unmarshal(w.Request.Payload, &body)
	key := w.Request.Adapter + "/" + body.Model + "/" + body.Operation + "/" + w.Request.WorkloadType
	if w.Request.Adapter == "comfy" {
		models, nodes, _ := comfyWorkflowRequirements(w.Request.Payload, nil)
		sort.Strings(models)
		sort.Strings(nodes)
		key += fmt.Sprintf("/%v/%v/%dx%d/%d/%d", models, nodes, w.Request.Bounds.Width, w.Request.Bounds.Height, w.Request.Bounds.Frames, w.Request.Bounds.Steps)
	}
	return key
}

func (m *Manager) addRuntimeSnapshot(ctx context.Context, s *planner.Snapshot, rows []*domain.Workload, records []capability.Record, transitions []*domain.ResidencyTransition) error {
	targets := m.Targets()
	hasRuntime := false
	for _, t := range targets {
		hasRuntime = hasRuntime || runtimeClass(t.Adapter) != ""
	}
	if !hasRuntime {
		return nil
	}
	durations := map[string][]float64{}
	targetDurations := map[string][]float64{}
	m.planner.mu.Lock()
	for _, fact := range m.planner.runtimeFacts {
		if fact.seconds > 0 {
			durations[fact.key] = append(durations[fact.key], fact.seconds)
			targetDurations[fact.target] = append(targetDurations[fact.target], fact.seconds)
		}
	}
	m.planner.mu.Unlock()
	for _, w := range rows {
		class := runtimeClass(w.Request.Adapter)
		if w.CancellationOwner != "" || class == "" || (w.Status != domain.WorkloadRunning && w.Status != domain.WorkloadWaiting && w.Status != domain.WorkloadQueued) || m.queuedClientPaused(w) {
			continue
		}
		m.planner.derived.Lock()
		fact, cached := m.planner.derived.rows[w.Request.ID]
		m.planner.derived.Unlock()
		key := fact.runtimeKey
		if !cached {
			key = runtimeHistoryKey(w)
		}
		seconds := medianRuntime(durations[key], -1)
		if seconds > 0 && w.Status == domain.WorkloadRunning && w.Progress > 0 && w.Progress < 1 {
			seconds = seconds * (1 - w.Progress)
		}
		j := planner.Job{Service: capability.Measure(durations[key]), ID: w.Request.ID, Model: runtimeModel(class), ServiceSeconds: seconds, Running: w.Status == domain.WorkloadRunning, PlacementID: w.Decision.TargetID, TargetID: w.Request.PinnedTargetID, EligibleTargets: nil}
		m.mu.RLock()
		adapter := m.adapters[w.Request.Adapter]
		m.mu.RUnlock()
		if adapter != nil {
			req, known := fact.requirements, fact.requirementsKnown
			if !cached {
				var e error
				req, e = adapter.Requirements(ctx, w.Request)
				known = e == nil
			}
			if known {
				j.EligibleTargets = []string{}
				for _, t := range targets {
					if t.Adapter != class || !t.Enabled || t.Quarantined || t.Cloud || (j.TargetID != "" && j.TargetID != t.ID) {
						continue
					}
					if req.RuntimeProtocol != "" && req.RuntimeProtocol != t.RuntimeProtocol {
						continue
					}
					if req.Model != "" && !containsString(t.Models, req.Model) {
						continue
					}
					compatible := true
					if !t.ComfyUI {
						for _, model := range req.RequiredModels {
							compatible = compatible && containsString(t.Models, model)
						}
						for _, node := range req.CustomNodes {
							compatible = compatible && containsString(t.CustomNodes, node)
						}
					}
					if compatible {
						j.EligibleTargets = append(j.EligibleTargets, t.ID)
					}
				}
			}
		}
		s.Jobs = append(s.Jobs, j)
	}
	m.planner.mu.Lock()
	states := map[string]runtimePlacementState{}
	for k, v := range m.planner.runtimes {
		states[k] = v
	}
	m.planner.mu.Unlock()
	for _, t := range targets {
		class := runtimeClass(t.Adapter)
		if class == "" || !t.Enabled || t.Cloud || t.Quarantined || len(targetAccelerators(t)) == 0 {
			continue
		}
		state := states[t.ID]
		p := planner.Placement{ID: t.ID, NodeID: t.NodeID, Model: runtimeModel(class), RuntimeClass: class, Cards: targetAccelerators(t), Slots: t.Slots, Context: 1, LoadSeconds: state.StartSeconds, UnloadSeconds: state.StopSeconds, LoadEvidence: "unknown", VRAMMiB: map[string]float64{}, MemoryEvidence: "advertised"}
		if p.NodeID == "" {
			for _, n := range s.Nodes {
				fits := true
				for _, card := range p.Cards {
					found := false
					for _, c := range n.Cards {
						found = found || c.ID == card
					}
					fits = fits && found
				}
				if fits {
					p.NodeID = n.ID
					break
				}
			}
		}
		if class == "comfy" && (t.RuntimeProtocol != managedComfyProtocol || !t.SupportsAcceleratorReclaim) {
			p.ControlUnavailable = "native ComfyUI has no correlated reclaim status; managed reclaim is required for live stops"
		}
		loads, stops := []float64{}, []float64{}
		for _, r := range records {
			if r.Load == nil || r.Load.TargetID != t.ID || r.Load.Outcome != "loaded" {
				continue
			}
			if r.Load.WallSeconds > 0 {
				loads = append(loads, r.Load.WallSeconds)
			}
			if !r.Load.MemoryIncomplete {
				for card, b := range r.Load.Buffers {
					if b.Total() > 0 {
						id := card
						if mapped := r.Load.DeviceAccelerators[card]; mapped != "" {
							id = mapped
						}
						p.VRAMMiB[id] = b.Total()
						p.MemoryEvidence = "capability"
					}
				}
			}
		}
		for _, tr := range transitions {
			if tr.TargetID == t.ID && tr.Status == domain.ResidencyTransitionSucceeded && tr.StartedAt != nil && tr.FinishedAt != nil {
				if tr.ToTier == domain.ResidencyHotVRAM {
					loads = append(loads, tr.FinishedAt.Sub(*tr.StartedAt).Seconds())
				} else {
					stops = append(stops, tr.FinishedAt.Sub(*tr.StartedAt).Seconds())
				}
			}
		}
		p.Load = capability.Measure(loads)
		p.Unload = capability.Measure(stops)
		p.LoadSeconds = medianRuntime(loads, p.LoadSeconds)
		p.UnloadSeconds = medianRuntime(stops, p.UnloadSeconds)
		if p.LoadSeconds <= 0 {
			p.LoadSeconds = -1
		} else {
			p.LoadEvidence = "measured-runtime"
		}
		if p.UnloadSeconds <= 0 {
			// A runtime without its own stop samples uses the measured process-load
			// time scale as an uncertain prior, with zero stop observations.
			var processTimes []float64
			for _, record := range records {
				if record.Load != nil && record.Load.Outcome == "loaded" && record.Load.WallSeconds > 0 {
					processTimes = append(processTimes, record.Load.WallSeconds)
				}
			}
			timing := capability.Measure(processTimes)
			inferred := planner.SwitchCosts(planner.Placement{Load: timing, LoadSeconds: timing.Mean}, nil, nil)
			p.Unload, p.UnloadSeconds = inferred.Unload, inferred.UnloadSeconds
		}
		for _, card := range p.Cards {
			if p.VRAMMiB[card] <= 0 {
				p.VRAMMiB[card] = float64(t.StandaloneVRAMMB) / float64(len(p.Cards))
				if t.StandaloneVRAMVerified {
					p.MemoryEvidence = t.StandaloneVRAMSource
				}
			}
		}
		if class == "comfy" && t.AcceleratorVRAMMB > 0 {
			// ComfyUI fills whatever VRAM is free with model cache and offloads to
			// RAM when short, so its measured peak is the card, not a requirement.
			// A 31.7 GB "need" on a 32.6 GB 5090 exceeded what the card can ever
			// free and held every video job forever (2026-11-17).
			ceiling := 0.9 * float64(t.AcceleratorVRAMMB) / float64(len(p.Cards))
			for _, card := range p.Cards {
				p.VRAMMiB[card] = min(p.VRAMMiB[card], ceiling)
			}
		}
		// The normal observation path attributes a verified standalone footprint;
		// whole-card telemetry could instead belong to another runtime.
		busy, pending := t.QueueRunning, t.QueuePending
		for _, j := range s.Jobs {
			if j.Model == p.Model && j.PlacementID == t.ID {
				if j.Running {
					busy--
				} else {
					pending--
				}
			}
		}
		for i := 0; i < max(0, busy)+max(0, pending); i++ {
			running := i < max(0, busy)
			s.Jobs = append(s.Jobs, planner.Job{ID: fmt.Sprintf("runtime-queue:%s:%d", t.ID, i), Model: p.Model, PlacementID: t.ID, TargetID: t.ID, Service: capability.Measure(targetDurations[t.ID]), ServiceSeconds: medianRuntime(targetDurations[t.ID], -1), Running: running})
		}
		s.Candidates = append(s.Candidates, p)
		resident := false
		for _, model := range t.ResidentModels {
			if m.residentOccupiesCard(ctx, t, model) {
				resident = true
				break
			}
		}
		if (!state.Paused && resident) || t.QueueRunning > 0 || t.QueuePending > 0 || t.Active > 0 || runtimeDemand(*s, p) {
			s.Placements = append(s.Placements, p)
		}
	}
	return nil
}

func (m *Manager) plannerPlacementLiveLocked(p planner.Placement) bool {
	if !m.plannerHealthyLocked(time.Now()) {
		return false
	}
	if p.RuntimeClass == "" {
		return p.ControlUnavailable == "" && m.plannerLiveLocked(p.Model)
	}
	return p.ControlUnavailable == "" && m.planner.mode == "live" && m.planner.shadowModels[p.Model] == "" && m.planner.shadowModels[p.ID] == "" && (containsString(m.planner.liveModels, p.Model) || containsString(m.planner.liveModels, p.ID) || containsString(m.planner.liveModels, p.RuntimeClass+":"+p.ID))
}
func (m *Manager) plannerPlacementLive(p planner.Placement) bool {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	return m.plannerPlacementLiveLocked(p)
}

// Runtime pause uses the existing reclaimer and reservation paths. Starting is
// admission on an installed endpoint: these runtimes load their models lazily.
// No process is created or killed by the planner.
func (m *Manager) plannerRuntimeStep(ctx context.Context, a *store.PlannerAction, p planner.Placement, hot bool) (bool, error) {
	target := m.targetByID(p.ID)
	if target.ID == "" {
		return false, nil
	}
	if runtimeClass(target.Adapter) != p.RuntimeClass || (target.NodeID != "" && target.NodeID != p.NodeID) || !cardsEqual(targetAccelerators(target), p.Cards) {
		return false, fmt.Errorf("runtime target changed")
	}
	if m.plannerResident(ctx, p) == hot {
		return true, nil
	}
	if m.instanceCardsBusy(domain.InstanceSpec{Cards: p.Cards}) {
		return false, nil
	}
	rows, err := m.controllerWorkloadSummaries(ctx)
	if err != nil {
		return false, err
	}
	for _, w := range rows {
		if w.Status == domain.WorkloadRunning && (w.Decision.TargetID == p.ID || (p.RuntimeClass == "speech" && w.Request.Adapter == "speech" && (m.targetByID(w.Decision.TargetID).NodeID == p.NodeID || target.NodeID == ""))) {
			return false, nil
		}
	}
	if target.QueueRunning > 0 || target.Active > 0 {
		return false, nil
	}
	if !hot && target.QueuePending > 0 {
		return false, nil
	}
	owner := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("planner-runtime:%s:%t:%d", a.ID, a.Rollback, a.Next), Disruption: domain.DisruptionLocked}}
	reservation, acquired, _, err := m.reserveTarget(ctx, target, owner, Requirements{})
	if err != nil || !acquired {
		return false, err
	}
	defer m.releaseTarget(context.WithoutCancel(ctx), reservation)
	started := time.Now()
	stopMeasured := !hot
	if hot {
		for _, card := range p.Cards {
			if err = m.setGPUPerformanceProfile(ctx, card, "active", owner.Request.ID+":"+card); err != nil {
				return false, err
			}
		}
	}
	if !hot {
		m.mu.RLock()
		adapter := m.adapters[target.Adapter]
		m.mu.RUnlock()
		reclaimer, ok := adapter.(AcceleratorReclaimer)
		if !ok {
			return false, ErrUnsupported
		}
		// Preserve the established authoritative observation boundary. Native
		// ComfyUI /free alone cannot prove the memory was released.
		if target.Adapter == "comfy" {
			tr, e := m.transitionRuntimeCache(ctx, reclaimer, target, owner, reservation.lease, "planner")
			if e != nil {
				if tr != nil && recoverableResidencyTransition(tr) {
					return false, nil
				}
				return false, e
			}
			stopMeasured = tr != nil
			if tr != nil && tr.Status != domain.ResidencyTransitionSucceeded {
				return false, nil
			}
		} else if err = reclaimer.ReclaimAccelerator(ctx, target); err != nil {
			return false, err
		}
	}
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	if m.planner.runtimes == nil {
		m.planner.runtimes = map[string]runtimePlacementState{}
	}
	previous, existed := m.planner.runtimes[p.ID]
	state := previous
	state.Paused = !hot
	if stopMeasured {
		state.StopSeconds = time.Since(started).Seconds()
	}
	m.planner.runtimes[p.ID] = state
	v := store.PlannerRuntime{DiskMode: m.planner.diskMode, Runtimes: m.planner.runtimes, Mode: m.planner.mode, LiveModels: m.planner.liveModels, ShadowModels: m.planner.shadowModels, Failures: m.planner.failures, Preferred: m.planner.preferred}
	if err = m.store.(store.PlannerExecutorStore).SavePlannerRuntime(ctx, v); err != nil {
		if existed {
			m.planner.runtimes[p.ID] = previous
		} else {
			delete(m.planner.runtimes, p.ID)
		}
		return false, err
	}
	return true, nil
}

func (m *Manager) runtimePaused(id string) bool {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	return m.planner.runtimes[id].Paused
}

// A paused installation must remain reachable when new demand arrives after
// the plan which lent its card has finished. With no competing LLM demand,
// resuming cannot sacrifice an LLM gain, even when service time is unknown.
func (m *Manager) resumeIdleRuntimeDemand(ctx context.Context) (bool, error) {
	if m.PlannerMode() != "live" {
		return false, nil
	}
	journal, ok := m.store.(store.PlannerExecutorStore)
	if !ok {
		return false, nil
	}
	active, err := journal.ListPlannerActions(ctx, true, 0)
	if err != nil || len(active) > 0 {
		return false, err
	}
	m.planner.mu.Lock()
	hasPaused := false
	for _, state := range m.planner.runtimes {
		hasPaused = hasPaused || state.Paused
	}
	m.planner.mu.Unlock()
	if !hasPaused {
		return false, nil
	}
	rows, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return false, err
	}
	targets := m.Targets()
	for _, target := range targets {
		class := runtimeClass(target.Adapter)
		p := planner.Placement{ID: target.ID, NodeID: target.NodeID, Model: runtimeModel(class), RuntimeClass: class, Cards: targetAccelerators(target)}
		if class == "" || !target.Enabled || target.Quarantined || !m.runtimePaused(target.ID) || !m.plannerPlacementLive(p) {
			continue
		}
		demand := []string{}
		competing := false
		for _, w := range rows {
			if (w.Status != domain.WorkloadQueued && w.Status != domain.WorkloadWaiting && w.Status != domain.WorkloadRunning) || m.queuedClientPaused(w) {
				continue
			}
			m.mu.RLock()
			adapter := m.adapters[w.Request.Adapter]
			m.mu.RUnlock()
			if adapter == nil {
				continue
			}
			req, e := adapter.Requirements(ctx, w.Request)
			if e != nil {
				continue
			}
			if runtimeClass(w.Request.Adapter) == "" {
				for _, t := range targets {
					if cardsOverlap(targetAccelerators(t), p.Cards) && t.Adapter == w.Request.Adapter && (req.Model == "" || containsString(t.Models, req.Model)) {
						competing = true
					}
				}
				continue
			}
			if w.Request.Adapter != class || w.Status == domain.WorkloadRunning || (w.Request.PinnedTargetID != "" && w.Request.PinnedTargetID != target.ID) || (req.Model != "" && !containsString(target.Models, req.Model)) || (req.RuntimeProtocol != "" && req.RuntimeProtocol != target.RuntimeProtocol) {
				continue
			}
			compatible := true
			if !target.ComfyUI {
				for _, model := range req.RequiredModels {
					compatible = compatible && containsString(target.Models, model)
				}
				for _, node := range req.CustomNodes {
					compatible = compatible && containsString(target.CustomNodes, node)
				}
			}
			if compatible {
				demand = append(demand, w.Request.ID)
			}
		}
		if competing || len(demand) == 0 || m.instanceCardsBusy(domain.InstanceSpec{Cards: p.Cards}) {
			continue
		}
		now := time.Now().UTC()
		id := fmt.Sprintf("runtime-demand-%d", now.UnixNano())
		action := planner.Action{Kind: "runtime-start", Model: p.Model, To: p.ID, PredictionUnknown: true, Reason: "resume installed " + class + " for queued work: no competing LLM demand on its cards; lazy model load uses normal admission"}
		decision := store.PlannerDecision{ID: id, At: now, Mode: "live", JobIDs: demand, Actions: []planner.Action{action}, Reasons: []string{action.Reason}, PredictedMakespan: -1, KeepMakespan: -1, Plan: planner.Plan{PredictionUnknown: true, Makespan: -1, Actions: []planner.Action{action}}}
		backing, ok := m.store.(store.PlannerStore)
		if !ok {
			return false, nil
		}
		if err = backing.SavePlannerDecision(ctx, decision); err != nil {
			return false, err
		}
		a := store.PlannerAction{ID: id + ":" + p.ID, PlanID: id, Action: action, State: "running", StartedAt: now, Steps: []store.PlannerStep{{Kind: "load", Placement: p, Mechanism: "runtime"}}}
		if err = m.savePlannerAction(ctx, a); err != nil {
			return false, err
		}
		m.signal()
		return true, nil
	}
	return false, nil
}

func (m *Manager) plannerActionLive(a store.PlannerAction) bool {
	if runtimeModelClass(a.Action.Model) == "" {
		return m.plannerLive(a.Action.Model)
	}
	for _, step := range a.Steps {
		if step.Placement.Model == a.Action.Model {
			return m.plannerPlacementLive(step.Placement)
		}
	}
	return false
}
