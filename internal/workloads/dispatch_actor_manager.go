package workloads

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/domain"
)

const (
	dispatchReconcileLimit = 5
	dispatchReconcileEvery = 10 * time.Second
)

type dispatchRouteQuarantine struct {
	model, transitionID string
	since, next         time.Time
	attempts            int
	blocker             string
	inFlight            bool
}

func (m *Manager) dispatchClockNow() time.Time {
	m.mu.RLock()
	now := m.dispatchNow
	m.mu.RUnlock()
	if now == nil {
		return time.Now().UTC()
	}
	return now().UTC()
}

// SetDispatchClock injects the dispatch/reconciliation clock for deterministic tests.
func (m *Manager) SetDispatchClock(now func() time.Time) {
	m.mu.Lock()
	m.dispatchNow = now
	m.mu.Unlock()
}

func (m *Manager) startDispatchTransitionReconcile(targetID, model string) {
	rows, err := m.store.ListRecoverableResidencyTransitions(m.lifecycleContext(), targetID)
	if err != nil {
		return
	}
	var candidate *domain.ResidencyTransition
	for _, row := range rows {
		if row != nil && row.Model == model && (row.Status == domain.ResidencyTransitionPlanned || row.Status == domain.ResidencyTransitionRunning) {
			if candidate == nil || candidate.CreatedAt.Before(row.CreatedAt) {
				candidate = row
			}
		}
	}
	if candidate == nil {
		return
	}
	m.mu.Lock()
	if m.dispatchRouteQuarantines == nil {
		m.dispatchRouteQuarantines = make(map[string]dispatchRouteQuarantine)
	}
	key := targetID + "\x00" + model
	if _, exists := m.dispatchRouteQuarantines[key]; !exists {
		now := m.dispatchNow
		started := candidate.CreatedAt
		if started.IsZero() {
			started = time.Now().UTC()
		}
		if now == nil {
			now = time.Now
		}
		m.dispatchRouteQuarantines[key] = dispatchRouteQuarantine{model: model, transitionID: candidate.ID, since: started.UTC(), next: now().UTC().Add(dispatchReconcileEvery)}
	}
	m.mu.Unlock()
}

// reconcileDispatchRouteQuarantines runs one correlated recovery pass every ten
// seconds. Five unsuccessful passes close the route until fresh evidence or an
// operator clear arrives.
func (m *Manager) reconcileDispatchRouteQuarantines() {
	now := m.dispatchClockNow()
	m.mu.Lock()
	var due []string
	for key, state := range m.dispatchRouteQuarantines {
		if !state.inFlight && state.blocker == "" && !state.next.After(now) {
			state.inFlight = true
			m.dispatchRouteQuarantines[key] = state
			due = append(due, key)
		}
	}
	m.mu.Unlock()
	for _, key := range due {
		m.mu.RLock()
		state := m.dispatchRouteQuarantines[key]
		m.mu.RUnlock()
		m.recoverActorManagedResidencyTransitionsForTarget(m.lifecycleContext(), strings.SplitN(key, "\x00", 2)[0])
		rows, err := m.store.ListRecoverableResidencyTransitions(m.lifecycleContext(), strings.SplitN(key, "\x00", 2)[0])
		stillPending := false
		if err != nil {
			m.mu.Lock()
			current := m.dispatchRouteQuarantines[key]
			current.inFlight = false
			current.next = now.Add(dispatchReconcileEvery)
			m.dispatchRouteQuarantines[key] = current
			m.mu.Unlock()
			continue
		} else {
			for _, row := range rows {
				if row != nil && row.ID == state.transitionID && (row.Status == domain.ResidencyTransitionPlanned || row.Status == domain.ResidencyTransitionRunning) {
					stillPending = true
					break
				}
			}
		}
		if !stillPending {
			terminal, getErr := m.store.GetResidencyTransition(m.lifecycleContext(), state.transitionID)
			resolved := getErr == nil && terminal != nil && terminal.ObservedFence > 0 && (terminal.Status == domain.ResidencyTransitionSucceeded || terminal.Status == domain.ResidencyTransitionFailed && terminal.ObservedTier != "")
			if resolved && m.dispatchActorOwnsDemandLoad(terminal) {
				m.clearDispatchRouteQuarantine(strings.SplitN(key, "\x00", 2)[0], state.model)
				continue
			}
		}
		m.mu.Lock()
		current := m.dispatchRouteQuarantines[key]
		current.attempts++
		current.inFlight = false
		current.next = now.Add(dispatchReconcileEvery)
		if current.attempts >= dispatchReconcileLimit {
			current.blocker = fmt.Sprintf("route quarantined: transition %s unresolved since %s", current.transitionID, current.since.UTC().Format(time.RFC3339))
		}
		m.dispatchRouteQuarantines[key] = current
		quarantined := current.blocker != ""
		m.mu.Unlock()
		if quarantined {
			parts := strings.SplitN(key, "\x00", 2)
			m.sendDispatchEvent(parts[0], DispatchRouteQuarantined{Quarantined: true})
			m.clearControllerResidencyPending(parts[0])
		}
	}
}

func (m *Manager) clearControllerResidencyPending(targetID string) {
	m.mu.RLock()
	adapter := m.controllerResidency
	m.mu.RUnlock()
	if adapter == nil {
		return
	}
	adapter.mu.Lock()
	for key, pending := range adapter.pending {
		if pending.TargetID == targetID {
			delete(adapter.pending, key)
		}
	}
	adapter.mu.Unlock()
}

func (m *Manager) clearDispatchRouteQuarantine(targetID, model string) {
	key := targetID + "\x00" + model
	m.mu.Lock()
	_, exists := m.dispatchRouteQuarantines[key]
	delete(m.dispatchRouteQuarantines, key)
	m.mu.Unlock()
	if exists {
		m.sendDispatchEvent(targetID, DispatchRouteQuarantined{Quarantined: false})
		m.sendDispatchEvent(targetID, DispatchTimer{At: m.dispatchClockNow()})
	}
}

// ClearDispatchRouteQuarantine is the explicit operator recovery path.
func (m *Manager) ClearDispatchRouteQuarantine(targetID, model string) bool {
	m.mu.RLock()
	state, exists := m.dispatchRouteQuarantines[targetID+"\x00"+model]
	m.mu.RUnlock()
	if exists {
		m.clearControllerResidencyPending(targetID)
		m.clearDispatchRouteQuarantine(targetID, model)
		m.mu.Lock()
		if m.recoveryTransitions == nil {
			m.recoveryTransitions = make(map[string]struct{})
		}
		m.recoveryTransitions[state.transitionID] = struct{}{}
		m.mu.Unlock()
		m.NotifyResidencyRecovery()
	}
	return exists
}

type dispatchTargetContextKey struct{}
type dispatchAttemptContextKey struct{}

// dispatchLeaseLimit expands only actor-forced admissions on an enabled,
// allowlisted route. Ordinary reconciliation keeps the target's slot cap.
func (m *Manager) dispatchLeaseLimit(ctx context.Context, targetID string, slots int) int {
	forced, _ := ctx.Value(dispatchTargetContextKey{}).(string)
	if forced == "" || forced != targetID {
		return slots
	}
	m.mu.RLock()
	enabled := m.dispatchActorConfig.Enabled
	allowed := m.dispatchRouteIDAllowedLocked(targetID)
	factor := m.dispatchActorConfig.normalized().EngineQueueFactor
	m.mu.RUnlock()
	if enabled && allowed && slots > 0 {
		return slots + int(math.Ceil(float64(slots)*factor))
	}
	return slots
}

func (m *Manager) ensureDispatchActor(target Target) {
	m.mu.Lock()
	if !m.dispatchActorConfig.Enabled || m.dispatchActorRoutes == nil {
		m.mu.Unlock()
		return
	}
	if !m.dispatchRouteAllowedLocked(target) {
		m.mu.Unlock()
		return
	}
	if m.dispatchActors == nil {
		m.dispatchActors = make(map[string]*acceleratorDispatcher)
	}
	if m.dispatchSwitchCommitted == nil {
		m.dispatchSwitchCommitted = make(map[string]bool)
	}
	if m.dispatchActors[target.ID] != nil {
		m.mu.Unlock()
		return
	}
	cfg := m.dispatchActorConfig
	a := newAcceleratorDispatcher(target.ID, cfg, m.log, nil, func(ids []string) {
		m.asyncWG.Add(1)
		go func() { defer m.asyncWG.Done(); m.dispatchActorAdmit(target.ID, ids) }()
	})
	a.onSwitch = func(model, id string, generation uint64) {
		m.mu.Lock()
		if m.dispatchSwitchCommitted[target.ID] {
			m.mu.Unlock()
			return
		}
		m.dispatchSwitchCommitted[target.ID] = true
		m.mu.Unlock()
		m.sendDispatchEvent(target.ID, DispatchTransitionStarted{Model: model})
		m.asyncWG.Add(1)
		go func() {
			defer m.asyncWG.Done()
			ctx := context.WithValue(m.lifecycleContext(), dispatchTargetContextKey{}, target.ID)
			ctx = context.WithValue(ctx, dispatchAttemptContextKey{}, m.dispatchLoadAttemptID(target, model, generation))
			row, err := m.store.GetWorkload(ctx, id)
			ok := err == nil && row != nil && (row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting)
			if ok {
				m.tryAdmit(ctx, row)
				row, err = m.store.GetWorkload(ctx, id)
				ok = err == nil && row != nil && row.Decision.Admitted && row.Decision.TargetID == target.ID
			}
			if ok {
				m.sendDispatchEvent(target.ID, JobLeaseGranted{ID: id})
			}
			errText := ""
			if !ok && row != nil {
				errText = row.Decision.Blocker
				if row.Error != "" {
					errText = row.Error
				}
			}
			if !ok {
				m.startDispatchTransitionReconcile(target.ID, model)
			}
			m.sendDispatchEvent(target.ID, DispatchSwitchDone{Model: model, OK: ok, Generation: generation, Err: errText})
		}()
	}
	a.onSwitchFailure = func(model string, retry time.Time, cause string) {
		m.asyncWG.Add(1)
		go func() {
			defer m.asyncWG.Done()
			m.recordDispatchLoadFailure(target.ID, model, retry, cause)
		}()
	}
	a.onSwitchSuccess = func(model string) {
		m.asyncWG.Add(1)
		go func() {
			defer m.asyncWG.Done()
			m.clearDispatchLoadFailure(target.ID, model)
		}()
	}
	a.onSwitchSettled = func() {
		m.mu.Lock()
		delete(m.dispatchSwitchCommitted, target.ID)
		m.mu.Unlock()
	}
	m.dispatchActors[target.ID] = a
	m.mu.Unlock()
}

func (m *Manager) dispatchLoadAttemptID(target Target, model string, generation uint64) string {
	attempt := generation
	if row, err := m.store.GetModelResidency(m.lifecycleContext(), target.ID, model); err == nil && row != nil && row.DispatchUnfitFingerprint == targetExecutionFingerprint(target) {
		persisted := uint64(row.DispatchUnfitCount + 1)
		if persisted > attempt {
			attempt = persisted
		}
	}
	return fmt.Sprintf("actor-%s-%d", target.ID, attempt)
}

func (m *Manager) recordDispatchLoadFailure(targetID, model string, retry time.Time, cause string) {
	if cause == "" {
		cause = "load command failed"
	}
	m.persistDispatchUnfit(targetID, model, retry, cause)
	rows, err := m.listWorkloads(m.withWorkloadSnapshot(m.lifecycleContext()))
	if err != nil {
		return
	}
	now := time.Now().UTC()
	for _, row := range rows {
		if row == nil || (row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting) {
			continue
		}
		rowModel := workloadModel(row)
		if row.Plan != nil && row.Plan.Model != "" {
			rowModel = row.Plan.Model
		}
		if rowModel != model {
			continue
		}
		text := fmt.Sprintf("model load failed on %s; retry after %s: %s", targetID, retry.Format(time.RFC3339), cause)
		row.Status = domain.WorkloadWaiting
		row.Decision = domain.AdmissionDecision{Admitted: false, Blocker: text, BlockerCode: domain.BlockerModelLoadFailed, RetryAfter: &retry, Confidence: 1}
		row.UpdatedAt = now
		_, _ = m.replaceWorkloadCAS(m.lifecycleContext(), row, workloadStatuses(domain.WorkloadQueued, domain.WorkloadWaiting), "")
	}
}

func (m *Manager) persistDispatchUnfit(targetID, model string, until time.Time, cause string) {
	target := m.targetByID(targetID)
	if target.ID == "" || model == "" {
		return
	}
	ctx := m.lifecycleContext()
	fingerprint := targetExecutionFingerprint(target)
	for attempt := 0; attempt < 4; attempt++ {
		row, err := m.store.GetModelResidency(ctx, targetID, model)
		if err != nil || row == nil {
			return
		}
		count := 1
		if row.DispatchUnfitFingerprint == fingerprint {
			count = row.DispatchUnfitCount + 1
		}
		row.DispatchUnfitFingerprint = fingerprint
		row.DispatchUnfitCount = count
		row.DispatchUnfitUntil = &until
		row.DispatchUnfitError = cause
		row.UpdatedAt = time.Now().UTC()
		if _, err = m.store.CompareAndSwapModelResidency(ctx, row, row.Revision); err == nil {
			return
		}
	}
}

func (m *Manager) clearDispatchLoadFailure(targetID, model string) {
	target := m.targetByID(targetID)
	if target.ID == "" || model == "" {
		return
	}
	ctx := m.lifecycleContext()
	for attempt := 0; attempt < 4; attempt++ {
		row, err := m.store.GetModelResidency(ctx, targetID, model)
		if err != nil || row == nil || row.DispatchUnfitUntil == nil && row.DispatchUnfitFingerprint == "" {
			return
		}
		row.DispatchUnfitUntil = nil
		row.DispatchUnfitFingerprint = ""
		row.DispatchUnfitCount = 0
		row.DispatchUnfitError = ""
		row.UpdatedAt = time.Now().UTC()
		if _, err = m.store.CompareAndSwapModelResidency(ctx, row, row.Revision); err == nil {
			return
		}
	}
}

func (m *Manager) dispatchActorAdmit(targetID string, ids []string) {
	for _, id := range ids {
		ctx := context.WithValue(m.lifecycleContext(), dispatchTargetContextKey{}, targetID)
		row, err := m.store.GetWorkload(ctx, id)
		if err == nil && row != nil && (row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting) {
			m.tryAdmit(ctx, row)
			row, err = m.store.GetWorkload(ctx, id)
		}
		m.mu.RLock()
		actor := m.dispatchActors[targetID]
		m.mu.RUnlock()
		if actor == nil {
			continue
		}
		if err != nil || row == nil || !row.Decision.Admitted {
			actor.send(JobAdmissionRejected{ID: id})
		} else if row.Decision.TargetID != targetID {
			actor.send(JobCancelled{ID: id})
		} else {
			actor.send(JobLeaseGranted{ID: id})
		}
	}
}

func (m *Manager) syncDispatchArrival(row *domain.Workload) {
	if row == nil || row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting {
		return
	}
	model := workloadModel(row)
	if row.Plan != nil && row.Plan.Model != "" {
		model = row.Plan.Model
	}
	if model == "" {
		return
	}
	for _, targetID := range m.dispatchActorTargetIDs() {
		target := m.targetByID(targetID)
		if !dispatchTargetSupportsModel(target, model) {
			continue
		}
		m.sendDispatchEvent(targetID, JobArrived{ID: row.Request.ID, Model: model, EnqueuedAt: row.CreatedAt, EstimatedSeconds: dispatchWorkEstimate(target, model, row)})
	}
}

func dispatchTargetSupportsModel(target Target, model string) bool {
	if target.ID == "" || model == "" {
		return false
	}
	if _, pooled := modelPool(target, model); pooled {
		return true
	}
	return len(target.Models) == 0 || containsString(target.Models, model)
}

func dispatchWorkEstimate(target Target, model string, row *domain.Workload) float64 {
	if row == nil {
		return 0
	}
	pool, ok := modelPool(target, model)
	if !ok {
		return 0
	}
	output := row.Request.Bounds.MaxOutput
	contextTokens := row.Request.Bounds.ContextTokens
	prompt := max(0, contextTokens-output)
	seconds := 0.0
	if output > 0 && pool.DecodeTPS > 0 {
		seconds += float64(output) / pool.DecodeTPS
	}
	if prompt > 0 && pool.PromptTPS > 0 {
		seconds += float64(prompt) / pool.PromptTPS
	}
	return seconds
}

func (m *Manager) sendDispatchEvent(targetID string, event DispatchEvent) {
	m.mu.RLock()
	actor := m.dispatchActors[targetID]
	m.mu.RUnlock()
	if actor != nil {
		actor.send(event)
	}
}

func (m *Manager) dispatchActorTargetIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, len(m.dispatchActors))
	for id := range m.dispatchActors {
		ids = append(ids, id)
	}
	return ids
}

func (m *Manager) dispatchResidentModel(ctx context.Context, target Target) string {
	resident := append([]string(nil), target.ResidentModels...)
	if rows, err := m.store.ListModelResidencies(ctx); err == nil {
		for _, row := range rows {
			if row.TargetID == target.ID && row.ObservedTier == domain.ResidencyHotVRAM && !containsString(resident, row.Model) {
				resident = append(resident, row.Model)
			}
		}
	}
	if len(resident) == 1 {
		return resident[0]
	}
	return ""
}

func (m *Manager) syncDispatchActor(ctx context.Context, targetID string, rows []*domain.Workload) {
	m.mu.RLock()
	committed := m.dispatchSwitchCommitted[targetID]
	m.mu.RUnlock()
	if committed {
		return
	}
	target := m.targetByID(targetID)
	if target.ID == "" {
		return
	}
	resident := m.dispatchResidentModel(ctx, target)
	waiting := make([]JobArrived, 0)
	inflight := make([]JobArrived, 0)
	for _, row := range rows {
		if row == nil {
			continue
		}
		model := workloadModel(row)
		if row.Plan != nil && row.Plan.Model != "" {
			model = row.Plan.Model
		}
		if !dispatchTargetSupportsModel(target, model) {
			continue
		}
		if row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting {
			waiting = append(waiting, JobArrived{ID: row.Request.ID, Model: model, EnqueuedAt: row.CreatedAt, EstimatedSeconds: dispatchWorkEstimate(target, model, row)})
			continue
		}
		if row.Decision.Admitted || row.Status == domain.WorkloadRunning {
			if row.Decision.TargetID == targetID || row.Plan != nil && row.Plan.TargetID == targetID {
				inflight = append(inflight, JobArrived{ID: row.Request.ID, Model: model, EnqueuedAt: row.CreatedAt})
			}
		}
	}
	sort.SliceStable(waiting, func(i, j int) bool {
		if waiting[i].EnqueuedAt.Equal(waiting[j].EnqueuedAt) {
			return waiting[i].ID < waiting[j].ID
		}
		return waiting[i].EnqueuedAt.Before(waiting[j].EnqueuedAt)
	})
	sort.SliceStable(inflight, func(i, j int) bool {
		if inflight[i].EnqueuedAt.Equal(inflight[j].EnqueuedAt) {
			return inflight[i].ID < inflight[j].ID
		}
		return inflight[i].EnqueuedAt.Before(inflight[j].EnqueuedAt)
	})
	loadCosts := map[string]float64{}
	failedUntil := map[string]time.Time{}
	failedReason := map[string]string{}
	failureCount := map[string]int{}
	for _, job := range waiting {
		if _, done := loadCosts[job.Model]; done {
			continue
		}
		key := targetID + "\x00" + job.Model
		m.mu.RLock()
		seconds := m.dispatchSwitchLoadCosts[key]
		m.mu.RUnlock()
		if seconds <= 0 {
			seconds = m.progressLoadReclaim(ctx, job.Model, []Target{target}, false).Seconds()
			if seconds > 0 {
				m.mu.Lock()
				if m.dispatchSwitchLoadCosts == nil {
					m.dispatchSwitchLoadCosts = map[string]float64{}
				}
				m.dispatchSwitchLoadCosts[key] = seconds
				m.mu.Unlock()
			}
		}
		loadCosts[job.Model] = seconds
		if residency, residencyErr := m.store.GetModelResidency(ctx, targetID, job.Model); residencyErr == nil && residency != nil {
			if residency.DispatchUnfitFingerprint == targetExecutionFingerprint(target) {
				failureCount[job.Model] = residency.DispatchUnfitCount
				failedReason[job.Model] = residency.DispatchUnfitError
				if residency.DispatchUnfitUntil != nil && residency.DispatchUnfitUntil.After(time.Now()) {
					failedUntil[job.Model] = *residency.DispatchUnfitUntil
				}
			} else if residency.DispatchUnfitFingerprint != "" && residency.DispatchUnfitFingerprint != targetExecutionFingerprint(target) {
				m.clearDispatchLoadFailure(targetID, job.Model)
			}
		}
	}
	m.mu.RLock()
	actor := m.dispatchActors[targetID]
	m.mu.RUnlock()
	if actor != nil {
		actor.send(DispatchRebuild{Resident: resident, Waiting: waiting, InFlight: inflight, LoadCosts: loadCosts, FailedUntil: failedUntil, FailedReason: failedReason, FailureCount: failureCount})
	}
}

func (m *Manager) startDispatchActorPoller(ctx context.Context) {
	m.loopWG.Add(1)
	go func() {
		defer m.loopWG.Done()
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		inflight := map[string]bool{}
		var inflightMu sync.Mutex
		poll := func() {
			m.reconcileDispatchRouteQuarantines()
			if len(m.dispatchActorTargetIDs()) == 0 {
				return
			}
			rows, err := m.listWorkloads(m.withWorkloadSnapshot(ctx))
			if err != nil {
				return
			}
			for _, id := range m.dispatchActorTargetIDs() {
				m.syncDispatchActor(ctx, id, rows)
				m.sendDispatchEvent(id, DispatchTimer{At: time.Now().UTC()})
				inflightMu.Lock()
				if inflight[id] {
					inflightMu.Unlock()
					continue
				}
				inflight[id] = true
				inflightMu.Unlock()
				go func(routeID string) {
					defer func() { inflightMu.Lock(); delete(inflight, routeID); inflightMu.Unlock() }()
					target := m.targetByID(routeID)
					model := m.dispatchResidentModel(ctx, target)
					if model == "" {
						return
					}
					slots, err := m.readRouteSlots(ctx, target, model)
					if err != nil {
						return
					}
					busy := 0
					for _, slot := range slots {
						if slot.Processing {
							busy++
						}
					}
					m.sendDispatchEvent(routeID, MetricsSample{At: time.Now().UTC(), Model: model, Slots: len(slots), Busy: busy})
				}(id)
			}
		}
		poll()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				poll()
			}
		}
	}()
}

func (m *Manager) stopDispatchActors() {
	m.mu.Lock()
	actors := m.dispatchActors
	m.dispatchActors = make(map[string]*acceleratorDispatcher)
	m.mu.Unlock()
	for _, actor := range actors {
		actor.close()
	}
}

func (m *Manager) dispatchActorOwnsTarget(target Target, model string) bool {
	m.mu.RLock()
	enabled := m.dispatchActorConfig.Enabled
	configured := m.dispatchRouteAllowedLocked(target)
	actor := m.dispatchActors[target.ID]
	m.mu.RUnlock()
	if !enabled || !configured || actor == nil {
		return false
	}
	return m.dispatchResidentModel(m.lifecycleContext(), target) == model && model != ""
}

func (m *Manager) dispatchActorOwnsDemandLoad(transition *domain.ResidencyTransition) bool {
	if transition == nil || transition.ToTier != domain.ResidencyHotVRAM || transition.WorkloadID == "" || !strings.HasPrefix(transition.Reason, "workload_demand runtime=") {
		return false
	}
	target := m.targetByID(transition.TargetID)
	m.mu.RLock()
	managed := m.dispatchActorConfig.Enabled && m.dispatchRouteAllowedLocked(target)
	m.mu.RUnlock()
	return managed
}

func (m *Manager) dispatchAdmissionTargets(targets []Target, model, forcedTarget string) []Target {
	filtered := targets[:0]
	for _, target := range targets {
		if forcedTarget != "" {
			if target.ID == forcedTarget {
				filtered = append(filtered, target)
			}
			continue
		}
		m.mu.RLock()
		actorOwnsRoute := m.dispatchActorConfig.Enabled && m.dispatchActors[target.ID] != nil
		committed := m.dispatchSwitchCommitted[target.ID]
		m.mu.RUnlock()
		if !actorOwnsRoute && !committed {
			filtered = append(filtered, target)
		}
	}
	return filtered
}

// dispatchRouteAllowedLocked reports whether the dispatch actor owns a route:
// listed by ID, or "*" for every llama.cpp router route on every node.
// Dedicated instances ("<node>-inst-...") serve one fixed model and stay on
// the legacy path. Callers hold m.mu.
func (m *Manager) dispatchRouteAllowedLocked(target Target) bool {
	if target.ID == "" {
		return false
	}
	if _, listed := m.dispatchActorRoutes[target.ID]; listed {
		return true
	}
	if _, all := m.dispatchActorRoutes["*"]; !all {
		return false
	}
	return target.Adapter == "llamacpp" && !strings.Contains(target.ID, "-inst-")
}

// dispatchRouteIDAllowedLocked is dispatchRouteAllowedLocked for a route known
// only by ID (it may not be registered yet). Callers hold m.mu.
func (m *Manager) dispatchRouteIDAllowedLocked(id string) bool {
	target := m.targets[id]
	if target.ID == "" {
		target = Target{ID: id}
	}
	return m.dispatchRouteAllowedLocked(target)
}
