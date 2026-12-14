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
	dispatchUnfitLoadKind  = "load_model"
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
	m.expireUnresolvedResidencyTransitions(m.lifecycleContext(), now)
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
	if m.llmScheduler == LLMSchedulerSimple && target.Adapter == "llamacpp" {
		m.mu.Unlock()
		return
	}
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
		m.dispatchSwitchCommitted = make(map[string]uint64)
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
		if committedGeneration := m.dispatchSwitchCommitted[target.ID]; committedGeneration != 0 {
			m.mu.Unlock()
			m.log.Warn("dispatch switch dropped because route already has a committed switch", "route", target.ID, "model", model, "workload_id", id, "generation", generation, "committed_generation", committedGeneration)
			m.sendDispatchEvent(target.ID, JobCancelled{ID: id})
			if !m.sendDispatchEvent(target.ID, DispatchSwitchDone{Model: model, Generation: generation, Err: "route already has a committed switch"}) {
				m.log.Warn("dispatch switch rejection event dropped", "route", target.ID, "model", model, "workload_id", id, "generation", generation, "reason", "actor unavailable")
			}
			return
		}
		m.dispatchSwitchCommitted[target.ID] = generation
		m.mu.Unlock()
		if !m.sendDispatchEvent(target.ID, DispatchTransitionStarted{Model: model}) {
			m.log.Warn("dispatch switch transition event dropped", "route", target.ID, "model", model, "workload_id", id, "generation", generation, "reason", "actor unavailable")
		}
		m.asyncWG.Add(1)
		go func() {
			defer m.asyncWG.Done()
			ctx := context.WithValue(m.lifecycleContext(), dispatchTargetContextKey{}, target.ID)
			ctx = context.WithValue(ctx, dispatchAttemptContextKey{}, m.dispatchLoadAttemptID(target, model, generation))
			originalID := id
			row, err := m.store.GetWorkload(ctx, id)
			ok := err == nil && row != nil && (row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting)
			if !ok {
				reason := "workload unavailable"
				switch {
				case err != nil:
					reason = "workload lookup failed: " + err.Error()
				case row == nil:
					reason = "workload lookup returned no row"
				default:
					reason = "workload is no longer waiting: status=" + string(row.Status)
				}
				m.log.Info("dispatch switch admission skipped", "route", target.ID, "model", model, "workload_id", id, "generation", generation, "reason", reason)
				if replacement, replacementErr := m.nextDispatchSwitchWorkload(ctx, target, model, id); replacementErr == nil && replacement != nil {
					id, row, err, ok = replacement.Request.ID, replacement, nil, true
					m.log.Info("dispatch switch retargeted to waiting workload", "route", target.ID, "model", model, "original_workload_id", originalID, "workload_id", id, "generation", generation)
				}
			}
			if ok {
				for attempt := 0; attempt < 2; attempt++ {
					m.tryAdmit(ctx, row)
					row, err = m.store.GetWorkload(ctx, id)
					ok = err == nil && row != nil && row.Decision.Admitted && row.Decision.TargetID == target.ID
					if ok || err != nil || row == nil || row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting {
						break
					}
					m.log.Info("dispatch switch admission retrying after workload CAS race", "route", target.ID, "model", model, "workload_id", id, "generation", generation, "attempt", attempt+2, "reason", row.Decision.Blocker)
				}
			}
			if ok {
				m.sendDispatchEvent(target.ID, JobLeaseGranted{ID: id})
			}
			if originalID != id {
				m.sendDispatchEvent(target.ID, JobCancelled{ID: originalID})
				m.releaseDispatchJobRoute(originalID, target.ID)
			}
			m.releaseDispatchJobRoute(id, target.ID)
			errText := ""
			loadFailed := false
			if !ok && row != nil {
				errText = row.Decision.Blocker
				if row.Error != "" {
					errText = row.Error
				}
				if reason, looksLikeLoadFailure := dispatchLoadFailureForTarget(row, target.ID); looksLikeLoadFailure {
					// tryAdmit records only typed, definite load_model failures in
					// modelLoadFailures. The workload blocker text also wraps command
					// envelope, identity, offline, and capacity errors as "model load
					// failed"; those must not become durable dispatch-unfit evidence.
					if _, failures, _ := m.modelLoadFenced(target, model); failures > 0 {
						errText, loadFailed = reason, true
					}
				}
			}
			if !ok && errText == "" {
				if err != nil {
					errText = "workload refresh failed: " + err.Error()
				} else {
					errText = "workload was not admitted to the forced dispatch route"
				}
			}
			if !ok && loadFailed {
				m.startDispatchTransitionReconcile(target.ID, model)
			}
			if !ok {
				m.log.Info("dispatch switch admission rejected", "route", target.ID, "model", model, "workload_id", id, "generation", generation, "load_failed", loadFailed, "reason", errText)
				m.sendDispatchEvent(target.ID, JobCancelled{ID: id})
			}
			if !m.sendDispatchEvent(target.ID, DispatchSwitchDone{Model: model, OK: ok, LoadFailed: loadFailed, Generation: generation, Err: errText}) {
				m.log.Warn("dispatch switch result dropped", "route", target.ID, "model", model, "workload_id", id, "generation", generation, "reason", "actor unavailable", "admitted", ok)
				m.releaseDispatchSwitchCommit(target.ID, generation)
			}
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
	a.onSwitchSettled = func(generation uint64) {
		m.releaseDispatchSwitchCommit(target.ID, generation)
	}
	m.dispatchActors[target.ID] = a
	m.mu.Unlock()
}

func (m *Manager) nextDispatchSwitchWorkload(ctx context.Context, target Target, model, exclude string) (*domain.Workload, error) {
	rows, err := m.listWorkloads(m.withWorkloadSnapshot(ctx))
	if err != nil {
		return nil, err
	}
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i] == nil || rows[j] == nil {
			return rows[j] == nil
		}
		if rows[i].CreatedAt.Equal(rows[j].CreatedAt) {
			return rows[i].Request.ID < rows[j].Request.ID
		}
		return rows[i].CreatedAt.Before(rows[j].CreatedAt)
	})
	for _, row := range rows {
		if row == nil || row.Request.ID == exclude || row.Request.Adapter != target.Adapter ||
			(row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting) || m.queuedClientPaused(row) || workloadModel(row) != model {
			continue
		}
		m.mu.Lock()
		assigned := m.dispatchJobRoutes[row.Request.ID]
		if assigned == "" || assigned == target.ID {
			m.dispatchJobRoutes[row.Request.ID] = target.ID
			m.mu.Unlock()
			return row, nil
		}
		m.mu.Unlock()
	}
	return nil, nil
}

func (m *Manager) releaseDispatchSwitchCommit(targetID string, generation uint64) {
	m.mu.Lock()
	if committed := m.dispatchSwitchCommitted[targetID]; generation == 0 || committed == generation {
		delete(m.dispatchSwitchCommitted, targetID)
	}
	m.mu.Unlock()
}

func dispatchLoadFailureForTarget(row *domain.Workload, targetID string) (string, bool) {
	if row == nil || targetID == "" {
		return "", false
	}
	prefix := targetID + ": model load failed:"
	for _, reason := range append([]string{row.Decision.Blocker}, row.Decision.Alternatives...) {
		if strings.HasPrefix(reason, prefix) {
			return reason, true
		}
	}
	return "", false
}

func dispatchUnfitIsGenuineLoadFailure(row *domain.ModelResidency, target Target) bool {
	return row != nil && row.DispatchUnfitKind == dispatchUnfitLoadKind && row.DispatchUnfitFingerprint == targetExecutionFingerprint(target) && row.DispatchUnfitCount > 0
}

func (m *Manager) dispatchLoadAttemptID(target Target, model string, generation uint64) string {
	attempt := generation
	if row, err := m.store.GetModelResidency(m.lifecycleContext(), target.ID, model); err == nil && dispatchUnfitIsGenuineLoadFailure(row, target) {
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
	// The circuit breaker belongs to one route/model execution fingerprint.
	// Do not copy it into the shared workload row: every dispatch actor observes
	// that row, so a route-local failure there becomes another route's failure
	// reason and retry fence.
	m.persistDispatchUnfit(targetID, model, retry, cause)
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
		if row.DispatchUnfitKind == dispatchUnfitLoadKind && row.DispatchUnfitFingerprint == fingerprint {
			count = row.DispatchUnfitCount + 1
		}
		row.DispatchUnfitFingerprint = fingerprint
		row.DispatchUnfitKind = dispatchUnfitLoadKind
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
		row.DispatchUnfitKind = ""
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
			m.releaseDispatchJobRoute(id, targetID)
			continue
		}
		if err != nil || row == nil || !row.Decision.Admitted {
			actor.send(JobCancelled{ID: id})
		} else if row.Decision.TargetID != targetID {
			actor.send(JobCancelled{ID: id})
		} else {
			actor.send(JobLeaseGranted{ID: id})
		}
		m.releaseDispatchJobRoute(id, targetID)
	}
}

func (m *Manager) syncDispatchArrival(ctx context.Context, row *domain.Workload) {
	if row == nil || (row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting) || m.queuedClientPaused(row) {
		return
	}
	model := workloadModel(row)
	if row.Plan != nil && row.Plan.Model != "" {
		model = row.Plan.Model
	}
	if model == "" {
		return
	}
	targetID := m.dispatchTargetForWorkload(ctx, row, model)
	if targetID != "" {
		target := m.targetByID(targetID)
		m.sendDispatchEvent(targetID, JobArrived{ID: row.Request.ID, Model: model, EnqueuedAt: row.CreatedAt, EstimatedSeconds: dispatchWorkEstimate(target, model, row)})
		m.reserveDispatchAssignment(ctx, targetID, model, row)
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

// dispatchTargetForWorkload assigns one waiting workload to one actor route.
// It reuses the admission estimator and placement preferences, with fewer cards
// as the final best-fit tie-breaker so a small cold model does not claim a split
// route when a single-card route is otherwise equivalent.
func (m *Manager) dispatchTargetForWorkload(ctx context.Context, row *domain.Workload, model string) string {
	if row == nil || model == "" {
		return ""
	}
	m.mu.RLock()
	assigned := m.dispatchJobRoutes[row.Request.ID]
	assignedTarget := m.targets[assigned]
	assignedActor := m.dispatchActors[assigned]
	adapter := m.adapters[row.Request.Adapter]
	candidates := make([]Target, 0, len(m.dispatchActors))
	for targetID := range m.dispatchActors {
		if target := m.targets[targetID]; target.ID != "" {
			candidates = append(candidates, m.runtimeProfileCapacityViewLocked(target))
		}
	}
	m.mu.RUnlock()
	if assigned != "" && assignedActor != nil && assignedTarget.Adapter == row.Request.Adapter && dispatchTargetSupportsModel(assignedTarget, model) && (row.Request.PinnedTargetID == "" || assigned == row.Request.PinnedTargetID) {
		// A job parked on a route that holds a different model would need an
		// eviction there; if another route already holds this model, it serves
		// the job now. Crossed assignments (glm-ocr jobs on the gemma card and
		// gemma jobs on the glm-ocr card) refused each other's switches and
		// deadlocked both cards (2026-11-14). An empty route keeps its jobs so a
		// backlog still spreads to it.
		if len(assignedTarget.ResidentModels) > 0 && !containsString(assignedTarget.ResidentModels, model) && row.Request.PinnedTargetID == "" {
			if holder := residentDispatchRoute(candidates, row.Request.Adapter, model, assigned); holder != "" {
				return m.claimDispatchJobRoute(row.Request.ID, holder)
			}
		}
		return assigned
	}
	if len(candidates) == 0 {
		return ""
	}
	if adapter == nil {
		fallback := candidates[:0]
		for _, target := range candidates {
			if dispatchTargetSupportsModel(target, model) && (row.Request.PinnedTargetID == "" || target.ID == row.Request.PinnedTargetID) {
				fallback = append(fallback, target)
			}
		}
		sort.SliceStable(fallback, func(i, j int) bool {
			if acceleratorCount(fallback[i]) != acceleratorCount(fallback[j]) {
				return acceleratorCount(fallback[i]) < acceleratorCount(fallback[j])
			}
			return fallback[i].ID < fallback[j].ID
		})
		if len(fallback) > 0 {
			return m.claimDispatchJobRoute(row.Request.ID, fallback[0].ID)
		}
		return ""
	}
	req, err := adapter.Requirements(ctx, row.Request)
	if err != nil {
		m.log.Info("dispatch route selection skipped", "workload_id", row.Request.ID, "model", model, "reason", "requirements failed", "error", err)
		return ""
	}
	if req.Model == "" {
		req.Model = model
	}
	eligible := candidates[:0]
	for _, target := range candidates {
		if target.Adapter != row.Request.Adapter || !target.Enabled || target.Quarantined || !dispatchTargetSupportsModel(target, model) {
			continue
		}
		if row.Request.PinnedTargetID != "" && target.ID != row.Request.PinnedTargetID {
			continue
		}
		if target.Cloud && row.Request.Egress == domain.EgressLocalOnly || m.routeUnavailableSoon(row, target, model) {
			continue
		}
		if !targetSupportsDisruption(adapter, target, row.Request.Disruption) {
			continue
		}
		if req.RuntimeProtocol != "" && target.RuntimeProtocol != req.RuntimeProtocol {
			continue
		}
		if !containsString(target.ResidentModels, model) && !target.SupportsModelLifecycle {
			continue
		}
		if pool, pooled := modelPool(target, model); pooled {
			if req.ContextTokens > pool.MaxRequestTokens || req.ImageInput && pool.Vision != nil && !*pool.Vision {
				continue
			}
		} else if _, fits := contextSlack(target, req.ContextTokens); req.ContextTokens > 0 && !fits {
			continue
		}
		if blocker := m.inventoryBlocker(ctx, target, req); blocker != "" {
			continue
		}
		if residency, residencyErr := m.store.GetModelResidency(ctx, target.ID, model); residencyErr == nil && residency != nil && residency.DispatchUnfitFingerprint != "" {
			if dispatchUnfitIsGenuineLoadFailure(residency, target) {
				if residency.DispatchUnfitUntil != nil && residency.DispatchUnfitUntil.After(time.Now()) {
					continue
				}
			} else {
				// Rows written by older controllers did not record whether the
				// cause was a genuine load_model failure. They cannot safely count
				// as proof that this model is unloadable on the route.
				m.clearDispatchLoadFailure(target.ID, model)
			}
		}
		eligible = append(eligible, target)
	}
	if len(eligible) == 0 {
		return ""
	}
	estimates := m.estimateTargets(ctx, eligible, row, req)
	speedViews := make(map[string]Target, len(eligible))
	for _, target := range eligible {
		speedViews[target.ID] = m.withLearnedSpeeds(target, model)
	}
	plannedTarget := m.plannerAssignedTarget(ctx, row.Request.ID, model)
	occupied := m.gpuOccupiedByOthers(eligible)
	sort.SliceStable(eligible, func(i, j int) bool {
		left, right := eligible[i], eligible[j]
		if occupied[left.ID] != occupied[right.ID] {
			return !occupied[left.ID]
		}
		if ranker, ok := adapter.(SpeedRanker); ok {
			if preference := speechSpeedPreference(ranker, left, right, model); preference != 0 {
				return preference < 0
			}
		}
		if plannedTarget != "" && (left.ID == plannedTarget) != (right.ID == plannedTarget) {
			return left.ID == plannedTarget
		}
		if preference := poolSpeedPreference(speedViews[left.ID], speedViews[right.ID], row.Request, req); preference != 0 {
			return preference < 0
		}
		if preference := contextProfilePreference(left, right, row.Request.Adapter, req); preference != 0 {
			return preference < 0
		}
		if estimates[left.ID] != nil && estimates[right.ID] != nil && estimates[left.ID].score != estimates[right.ID].score {
			return estimates[left.ID].score < estimates[right.ID].score
		}
		if acceleratorCount(left) != acceleratorCount(right) {
			return acceleratorCount(left) < acceleratorCount(right)
		}
		return left.ID < right.ID
	})
	if eft := m.routeEFTs(ctx, eligible, model, float64(max(0, req.ContextTokens-req.OutputTokens)), float64(req.OutputTokens), req.ImageInput); len(eft) > 0 {
		sortRoutesByEFT(eligible, eft)
	}
	eligible = independentDispatchTargets(eligible)
	if len(eligible) == 0 {
		return ""
	}
	// EFT needs calibrated rates. When rates are absent, the virtual assignment
	// count still spreads a burst by calibrated slots instead of deterministically
	// pinning every row to the first route ID.
	sort.SliceStable(eligible, func(i, j int) bool {
		leftSlots, rightSlots := max(1, eligible[i].Slots), max(1, eligible[j].Slots)
		if pool, ok := modelPool(eligible[i], model); ok && pool.Slots > 0 {
			leftSlots = pool.Slots
		}
		if pool, ok := modelPool(eligible[j], model); ok && pool.Slots > 0 {
			rightSlots = pool.Slots
		}
		left, right := m.dispatchVirtualAssignments(ctx, eligible[i].ID, model), m.dispatchVirtualAssignments(ctx, eligible[j].ID, model)
		return left*rightSlots < right*leftSlots
	})
	return m.claimDispatchJobRoute(row.Request.ID, eligible[0].ID)
}

// independentDispatchTargets treats overlapping routes as alternate physical
// shapes, not additive capacity. Prefer the smallest shapes so gpu0 + gpu3 can
// run together instead of also feeding a split gpu0+gpu3 route.
func independentDispatchTargets(routes []Target) []Target {
	sort.SliceStable(routes, func(i, j int) bool {
		left, right := acceleratorCount(routes[i]), acceleratorCount(routes[j])
		if left != right {
			return left < right
		}
		return routes[i].ID < routes[j].ID
	})
	independent := routes[:0]
	for _, candidate := range routes {
		overlaps := false
		for _, selected := range independent {
			if targetsShareAccelerator(candidate, selected) {
				overlaps = true
				break
			}
		}
		if !overlaps {
			independent = append(independent, candidate)
		}
	}
	return independent
}

// dispatchModelRouteLimitLocked lifts the legacy per-model accelerator default
// to the number of independent calibrated replicas owned by dispatch actors.
// Callers hold m.mu.
func (m *Manager) dispatchModelRouteLimitLocked(model string) int {
	if !m.dispatchActorConfig.Enabled || model == "" {
		return 0
	}
	routes := make([]Target, 0, len(m.dispatchActors))
	for targetID, actor := range m.dispatchActors {
		target := m.targets[targetID]
		if actor == nil || target.ID == "" || !target.Enabled || target.Quarantined ||
			!m.dispatchRouteAllowedLocked(target) || !dispatchTargetSupportsModel(target, model) || target.ModelQuarantines[model] != "" {
			continue
		}
		routes = append(routes, target)
	}
	return len(independentDispatchTargets(routes))
}

func (m *Manager) dispatchVirtualAssignments(ctx context.Context, targetID, model string) int {
	snapshot := snapshotFromContext(ctx)
	if snapshot == nil {
		return 0
	}
	snapshot.eftMu.Lock()
	defer snapshot.eftMu.Unlock()
	if snapshot.eft == nil {
		return 0
	}
	snapshot.eft.mu.Lock()
	defer snapshot.eft.mu.Unlock()
	return snapshot.eft.counts[admissionRouteModelKey{targetID, model}]
}

// reserveDispatchAssignment makes earlier waiting rows visible to later route
// selections in the same poll. Without this virtual queue, every row in a
// burst sees the same frozen active-placement snapshot and chooses one card.
func (m *Manager) reserveDispatchAssignment(ctx context.Context, targetID, model string, row *domain.Workload) {
	snapshot := snapshotFromContext(ctx)
	if snapshot == nil || targetID == "" || model == "" || row == nil {
		return
	}
	target := m.targetByID(targetID)
	seconds := dispatchWorkEstimate(target, model, row)
	if seconds <= 0 {
		seconds = 30
	}
	snapshot.eftMu.Lock()
	if snapshot.eft != nil {
		snapshot.eft.mu.Lock()
		key := admissionRouteModelKey{targetID, model}
		snapshot.eft.counts[key]++
		snapshot.eft.remaining[key] = append(snapshot.eft.remaining[key], seconds)
		snapshot.eft.active[key] = append(snapshot.eft.active[key], activePlacement{targetID: targetID, model: model, workloadID: row.Request.ID, contextTokens: row.Request.Bounds.ContextTokens, outputTokens: row.Request.Bounds.MaxOutput})
		snapshot.eft.mu.Unlock()
	}
	snapshot.eftMu.Unlock()
}

func (m *Manager) claimDispatchJobRoute(workloadID, targetID string) string {
	if workloadID == "" || targetID == "" {
		return ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.dispatchJobRoutes == nil {
		m.dispatchJobRoutes = make(map[string]string)
	}
	if current := m.dispatchJobRoutes[workloadID]; current != "" && m.dispatchActors[current] != nil {
		return current
	}
	m.dispatchJobRoutes[workloadID] = targetID
	return targetID
}

func (m *Manager) releaseDispatchJobRoute(workloadID, targetID string) {
	if workloadID == "" {
		return
	}
	m.mu.Lock()
	if targetID == "" || m.dispatchJobRoutes[workloadID] == targetID {
		delete(m.dispatchJobRoutes, workloadID)
	}
	m.mu.Unlock()
}

func (m *Manager) sendDispatchEvent(targetID string, event DispatchEvent) bool {
	m.mu.RLock()
	actor := m.dispatchActors[targetID]
	m.mu.RUnlock()
	if actor != nil {
		return actor.send(event)
	}
	return false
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

func (m *Manager) dispatchAssignments(ctx context.Context, rows []*domain.Workload) map[string]string {
	assignments := make(map[string]string)
	waiting := make(map[string]struct{})
	ordered := append([]*domain.Workload(nil), rows...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i] == nil || ordered[j] == nil {
			return ordered[j] == nil
		}
		if ordered[i].CreatedAt.Equal(ordered[j].CreatedAt) {
			return ordered[i].Request.ID < ordered[j].Request.ID
		}
		return ordered[i].CreatedAt.Before(ordered[j].CreatedAt)
	})
	ctx = context.WithValue(ctx, workloadSnapshotKey{}, newWorkloadSnapshot(rows, nil))
	_ = m.admissionEFTInputs(ctx)
	for _, row := range ordered {
		if row == nil || row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting {
			continue
		}
		if m.queuedClientPaused(row) {
			continue
		}
		waiting[row.Request.ID] = struct{}{}
		model := workloadModel(row)
		if row.Plan != nil && row.Plan.Model != "" {
			model = row.Plan.Model
		}
		if targetID := m.dispatchTargetForWorkload(ctx, row, model); targetID != "" {
			assignments[row.Request.ID] = targetID
			m.reserveDispatchAssignment(ctx, targetID, model, row)
		}
	}
	m.mu.Lock()
	for workloadID := range m.dispatchJobRoutes {
		if _, exists := waiting[workloadID]; !exists {
			delete(m.dispatchJobRoutes, workloadID)
		}
	}
	m.mu.Unlock()
	return assignments
}

func (m *Manager) syncDispatchActor(ctx context.Context, targetID string, rows []*domain.Workload) {
	m.syncDispatchActorAssignments(ctx, targetID, rows, m.dispatchAssignments(ctx, rows))
}

func (m *Manager) syncDispatchActorAssignments(ctx context.Context, targetID string, rows []*domain.Workload, assignments map[string]string) {
	m.mu.RLock()
	committed := m.dispatchSwitchCommitted[targetID] != 0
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
			if assignments[row.Request.ID] != targetID {
				continue
			}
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
	calibratedSlots := map[string]int{}
	for model, pool := range target.ModelPools {
		if pool.Slots > 0 {
			calibratedSlots[model] = pool.Slots
		}
	}
	for _, model := range target.Models {
		if calibratedSlots[model] <= 0 && target.Slots > 0 {
			calibratedSlots[model] = target.Slots
		}
	}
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
			if dispatchUnfitIsGenuineLoadFailure(residency, target) {
				failureCount[job.Model] = residency.DispatchUnfitCount
				failedReason[job.Model] = residency.DispatchUnfitError
				if residency.DispatchUnfitUntil != nil && residency.DispatchUnfitUntil.After(time.Now()) {
					failedUntil[job.Model] = *residency.DispatchUnfitUntil
				}
			} else if residency.DispatchUnfitFingerprint != "" {
				m.clearDispatchLoadFailure(targetID, job.Model)
			}
		}
	}
	m.mu.RLock()
	actor := m.dispatchActors[targetID]
	m.mu.RUnlock()
	if actor != nil {
		actor.send(DispatchRebuild{Resident: resident, Waiting: waiting, InFlight: inflight, CalibratedSlots: calibratedSlots, LoadCosts: loadCosts, FailedUntil: failedUntil, FailedReason: failedReason, FailureCount: failureCount})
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
			assignments := m.dispatchAssignments(ctx, rows)
			for _, id := range m.dispatchActorTargetIDs() {
				m.syncDispatchActorAssignments(ctx, id, rows, assignments)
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
					calibrated := target.Slots
					if pool, ok := modelPool(target, model); ok && pool.Slots > 0 {
						calibrated = pool.Slots
					}
					slots, busy, err := m.readRouteDispatchMetrics(ctx, target, model, calibrated)
					if err != nil {
						m.log.Debug("dispatch router metrics unavailable", "route", routeID, "model", model, "error", err)
						return
					}
					m.sendDispatchEvent(routeID, MetricsSample{At: time.Now().UTC(), Model: model, Slots: slots, Busy: busy})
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
		committed := m.dispatchSwitchCommitted[target.ID] != 0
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

// residentDispatchRoute returns a usable route other than exclude that already
// holds model, preferring the fewest accelerators.
func residentDispatchRoute(candidates []Target, adapter, model, exclude string) string {
	best := Target{}
	for _, target := range candidates {
		if target.ID == exclude || target.Adapter != adapter || !target.Enabled || target.Quarantined || !containsString(target.ResidentModels, model) {
			continue
		}
		if best.ID == "" || acceleratorCount(target) < acceleratorCount(best) || acceleratorCount(target) == acceleratorCount(best) && target.ID < best.ID {
			best = target
		}
	}
	return best.ID
}
