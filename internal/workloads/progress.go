package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
	"vram-governor/internal/capability"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// ProgressStatus is keyed by adapter and model and contains no request material.
type ProgressStatus struct {
	Adapter     string        `json:"adapter"`
	Model       string        `json:"model"`
	State       string        `json:"state"`
	Since       time.Time     `json:"since"`
	Step        int           `json:"step"`
	StepReached int           `json:"step_reached"`
	Blockers    []string      `json:"blockers"`
	Waiting     int           `json:"waiting"`
	Bound       time.Duration `json:"bound_ns"`
	SafeMode    bool          `json:"safe_mode"`
}
type progressEntry struct {
	ProgressStatus
	lastStep   time.Time
	lastStart  time.Time
	progressed bool
	lastAlert  time.Time
	lastTokens int64
}
type progressWatch struct {
	mu               sync.Mutex
	scanMu           sync.Mutex
	historySince     time.Time
	measurements     map[string]progressMeasurement
	entries          map[string]*progressEntry
	safe             sync.Map
	runtimeVRAM      sync.Map
	runtimeReclaimed sync.Map
	actions          sync.Map
	alertDone        sync.Map
	recover          func(context.Context, string, time.Duration) error
	exit             func(int)
	webhook          string
}

func progressKey(adapter, model string) string { return adapter + "\x00" + model }

// ConfigureProgress wires authoritative API reconciliation and the core's exit.
func (m *Manager) ConfigureProgress(webhook string, recover func(context.Context, string, time.Duration) error, exit func(int)) {
	m.progress.mu.Lock()
	defer m.progress.mu.Unlock()
	m.progress.webhook, m.progress.recover, m.progress.exit = webhook, recover, exit
}

// SetProgressExit belongs to the core executable; API embedders retain control
// of their own process lifecycle.
func (m *Manager) SetProgressExit(exit func(int)) {
	m.progress.mu.Lock()
	defer m.progress.mu.Unlock()
	m.progress.exit = exit
}

func (m *Manager) progressSafe(adapter, model string) bool {
	_, ok := m.progress.safe.Load(progressKey(adapter, model))
	return ok
}
func (m *Manager) ProgressStatus() []ProgressStatus {
	m.progress.mu.Lock()
	defer m.progress.mu.Unlock()
	out := []ProgressStatus{}
	for _, entry := range m.progress.entries {
		v := entry.ProgressStatus
		v.Blockers = append([]string{}, v.Blockers...)
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool {
		return progressKey(out[i].Adapter, out[i].Model) < progressKey(out[j].Adapter, out[j].Model)
	})
	return out
}

// Bound = longest successful model load + longest measured first token +
// admission cadence. Unknown load uses the configured transition timeout;
// unknown first token uses the configured lease TTL. These are fallbacks only,
// not tuning knobs. Each measurement replaces its fallback, even when shorter.
func (m *Manager) progressBound(ctx context.Context, model string, targets []Target, history []*domain.Workload) time.Duration {
	// Node-measured load times first. Controller transition durations include
	// controller-side waits (a lock stall once recorded an hour), so they are
	// only a fallback, and their median is used rather than the worst case.
	var load, first time.Duration
	var transitions []time.Duration
	for _, target := range targets {
		if backing, ok := m.store.(store.CapabilityStore); ok {
			_ = store.WalkCapability(ctx, backing, store.CapabilityQuery{Kind: "load"}, func(r capability.Record) {
				if r.Load != nil && r.Load.Model == model && r.Load.TargetID == target.ID && r.Load.Outcome == "loaded" {
					load = max(load, time.Duration(r.Load.WallSeconds*float64(time.Second)))
				}
			})
		}
		rows, err := m.store.ListTargetResidencyTransitions(ctx, target.ID, model)
		if err != nil {
			continue
		}
		for _, tr := range rows {
			if tr.Model == model && tr.ToTier == domain.ResidencyHotVRAM && tr.Status == domain.ResidencyTransitionSucceeded && tr.StartedAt != nil && tr.FinishedAt != nil {
				transitions = append(transitions, tr.FinishedAt.Sub(*tr.StartedAt))
			}
		}
	}
	if load <= 0 && len(transitions) > 0 {
		sort.Slice(transitions, func(i, j int) bool { return transitions[i] < transitions[j] })
		load = transitions[len(transitions)/2]
	}
	for _, w := range history {
		if hasExact(progressModels(w), model) && len(targets) > 0 && w.Request.Adapter == targets[0].Adapter && w.Execution != nil && w.Execution.Performance != nil {
			first = max(first, time.Duration(w.Execution.Performance.TTFTMS*float64(time.Millisecond)))
		}
	}
	if load <= 0 {
		load = m.residency.TransitionTimeout
	}
	if first <= 0 {
		first = m.leaseTTL
	}
	return max(runtimeFailureProbeCadence, load+first+runtimeFailureProbeCadence)
}
func (m *Manager) progressLoop(ctx context.Context) {
	// Operator kill switch: VG_PROGRESS_WATCHDOG=off disables escalation.
	if strings.EqualFold(os.Getenv("VG_PROGRESS_WATCHDOG"), "off") {
		m.log.Warn("progress watchdog disabled by VG_PROGRESS_WATCHDOG=off")
		return
	}
	ticker := time.NewTicker(runtimeFailureProbeCadence) // admission loop's cadence
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			if !m.draining.Load() {
				m.checkProgress(ctx, now.UTC())
			}
		}
	}
}

// Pending commands and readiness fences must not hide a connected idle card.
func (m *Manager) progressIdle(target Target, targets []Target, rows []*domain.Workload) bool {
	queued := map[string]bool{}
	for _, w := range rows {
		if queuedWorkload(w) {
			queued[w.Request.ID] = true
		}
	}
	m.placementMu.Lock()
	busy := false
	for _, peer := range targets {
		if peer.ID == target.ID || targetsShareAccelerator(peer, target) {
			active := m.targetActive[peer.ID]
			for _, p := range m.activePlacements {
				if p.targetID == peer.ID && queued[p.workloadID] {
					active--
				}
			}
			if active > 0 || peer.QueueRunning > 0 {
				busy = true
			}
		}
	}
	m.placementMu.Unlock()
	for _, w := range rows {
		if w.Status != domain.WorkloadRunning || w.Plan == nil {
			continue
		}
		for _, peer := range targets {
			if peer.ID == w.Plan.TargetID && (peer.ID == target.ID || targetsShareAccelerator(peer, target)) {
				busy = true
			}
		}
	}
	return !busy
}

func (m *Manager) checkProgress(ctx context.Context, now time.Time) {
	// Retain short executions between samples and measured first-token history.
	rows, err := m.progressRows(ctx)
	if err != nil {
		return
	}
	targets := m.Targets()
	waiting := map[string][]*domain.Workload{}
	running := map[string]bool{}
	starts := map[string]time.Time{}
	tokens := map[string]int64{}
	for _, w := range rows {
		for _, model := range progressModels(w) {
			key := progressKey(w.Request.Adapter, model)
			if w.StartedAt != nil && w.StartedAt.After(starts[key]) {
				starts[key] = *w.StartedAt
			}
			if w.Execution != nil && w.Execution.StartedAt.After(starts[key]) {
				starts[key] = w.Execution.StartedAt
			}
			if live, ok := m.LiveProgress(w.Request.ID); ok {
				tokens[key] += live.Tokens
			}
			if w.Status == domain.WorkloadRunning {
				running[key] = true
			}
			if w.Status == domain.WorkloadWaiting || w.Status == domain.WorkloadQueued {
				waiting[key] = append(waiting[key], w)
			}
		}
	}
	// Cancellation alone cannot pretend that an unresolved block recovered.
	for _, status := range m.ProgressStatus() {
		key := progressKey(status.Adapter, status.Model)
		if len(waiting[key]) == 0 {
			m.progress.mu.Lock()
			e := m.progress.entries[key]
			if starts[key].After(e.lastStart) || running[key] || tokens[key] > e.lastTokens {
				e.progressed = true
			}
			if e.progressed {
				e.State, e.Waiting, e.SafeMode = "recovered", 0, false
				m.progress.safe.Delete(key)
				recovered := e.ProgressStatus
				m.progress.mu.Unlock()
				if status.State != "recovered" && (status.SafeMode || status.Step > 0) {
					m.progressEvent(ctx, recovered, "recovery", now)
				}
			} else {
				e.Waiting = 0
				m.progress.mu.Unlock()
			}
		}
	}
	for key, jobs := range waiting {
		sample := jobs[0]
		model, adapter := strings.SplitN(key, "\x00", 2)[1], sample.Request.Adapter
		eligible := []Target{}
		for _, t := range targets {
			if t.Cloud || t.Adapter != adapter || !t.Enabled || !containsString(t.Models, model) {
				continue
			}
			if sample.Request.PinnedTargetID != "" && sample.Request.PinnedTargetID != t.ID {
				continue
			}
			if m.nodeRecoveryConnected(ctx, mustNodeID(t)) && m.progressIdle(t, targets, rows) {
				eligible = append(eligible, t)
			}
		}
		m.progress.mu.Lock()
		previous := m.progress.entries[key]
		bound := time.Duration(0)
		if previous != nil && previous.State != "capacity_busy" && previous.State != "recovered" {
			bound = previous.Bound
		}
		m.progress.mu.Unlock()
		if bound <= 0 {
			bound = m.progressBound(ctx, model, eligible, rows)
		}
		blockers := []string{}
		for _, w := range jobs {
			if w.Decision.Blocker != "" && !hasExact(blockers, w.Decision.Blocker) {
				blockers = append(blockers, w.Decision.Blocker)
			}
		}
		m.progress.mu.Lock()
		if m.progress.entries == nil {
			m.progress.entries = map[string]*progressEntry{}
		}
		e := m.progress.entries[key]
		if e == nil || e.State == "recovered" {
			since := now
			for _, job := range jobs {
				if !job.CreatedAt.IsZero() && job.CreatedAt.Before(since) {
					since = job.CreatedAt
				}
			}
			if starts[key].After(since) && starts[key].Before(now) {
				since = starts[key]
			}
			e = &progressEntry{ProgressStatus: ProgressStatus{Adapter: adapter, Model: model, State: "watching", Since: since}, lastStep: since, lastStart: starts[key]}
			m.progress.entries[key] = e
		}
		if e.Step > 0 {
			bound = e.Bound
		}
		e.Waiting, e.Bound, e.Blockers = len(jobs), bound, blockers
		progressed := starts[key].After(e.lastStart) || running[key] || tokens[key] > e.lastTokens
		e.lastTokens = tokens[key]
		if progressed || len(eligible) == 0 {
			if progressed {
				e.progressed = true
				e.lastStart = starts[key]
				e.Step = 0
			}
			e.Since, e.lastStep = now, now
			if progressed {
				e.State = "progressing"
			} else {
				e.State = "capacity_busy"
			}
			m.progress.mu.Unlock()
			continue
		}
		if now.Sub(e.lastStep) < bound || e.Step >= 5 {
			m.progress.mu.Unlock()
			continue
		}
		e.Step++
		e.StepReached = max(e.StepReached, e.Step)
		e.lastStep, e.State = now, "escalating"
		if e.Step >= 2 {
			e.SafeMode = true
			m.progress.safe.Store(key, true)
		}
		status := e.ProgressStatus
		m.progress.mu.Unlock()
		m.progressEvent(ctx, status, "escalation", now)
		m.progressAction(ctx, key, status, eligible, sample)
	}
}

func (m *Manager) progressEvent(ctx context.Context, status ProgressStatus, kind string, now time.Time) {
	severity := "warning"
	if kind == "recovery" {
		status.Step = max(status.Step, status.StepReached)
		severity = "info"
	}
	if status.Step == 5 && kind != "recovery" {
		severity = "critical"
	}
	m.log.Warn("progress watchdog", "model", status.Model, "adapter", status.Adapter, "step", status.Step, "state", status.State, "blockers", status.Blockers, "waiting", status.Waiting, "since", status.Since)
	m.audit(ctx, "progress-watchdog", "", "progress."+kind, severity, status)
	if status.Step < 2 && kind != "recovery" {
		return
	}
	m.progress.mu.Lock()
	e := m.progress.entries[progressKey(status.Adapter, status.Model)]
	webhook := m.progress.webhook
	send := webhook != ""
	delay := time.Duration(0)
	if send {
		if !e.lastAlert.IsZero() {
			delay = max(0, e.lastAlert.Add(status.Bound).Sub(now))
		}
		e.lastAlert = now.Add(delay)
	}
	m.progress.mu.Unlock()
	if !send || !m.trackAsync() {
		return
	}
	done := make(chan struct{})
	m.progress.alertDone.Store(progressKey(status.Adapter, status.Model), done)
	go func() {
		defer m.untrackAsync()
		defer close(done)
		if delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
		}
		alertCtx, cancel := context.WithTimeout(ctx, status.Bound)
		defer cancel()
		if err := sendProgressAlert(alertCtx, webhook, status, severity); err != nil {
			m.log.Warn("progress alert delivery failed", "model", status.Model, "error", err)
		}
	}()
}
func sendProgressAlert(ctx context.Context, destination string, status ProgressStatus, severity string) error {
	payload := struct {
		Severity string    `json:"severity"`
		Model    string    `json:"model"`
		Step     int       `json:"step"`
		Blockers []string  `json:"blockers"`
		Waiting  int       `json:"waiting"`
		Since    time.Time `json:"since"`
	}{severity, status.Model, status.Step, status.Blockers, status.Waiting, status.Since}
	// Blocker text can contain backend response bodies. Alerts carry only stable
	// blocker codes; the private trace retains the original diagnostic strings.
	payload.Blockers = []string{}
	for _, blocker := range status.Blockers {
		code := string(ClassifyBlocker(blocker))
		if !hasExact(payload.Blockers, code) {
			payload.Blockers = append(payload.Blockers, code)
		}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	u, err := url.Parse(destination)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, destination, bytes.NewReader(body))
	if err != nil {
		return err
	}
	contentType := "text/plain; charset=utf-8"
	if strings.HasSuffix(u.Path, ".json") {
		contentType = "application/json"
	}
	req.Header.Set("Content-Type", contentType)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode/100 != 2 {
		return fmt.Errorf("webhook HTTP %d", response.StatusCode)
	}
	_, err = io.Copy(io.Discard, response.Body)
	return err
}

func (m *Manager) progressAction(ctx context.Context, key string, status ProgressStatus, targets []Target, w *domain.Workload) {
	actionKey := fmt.Sprintf("%s:%d", key, status.Step)
	if _, loaded := m.progress.actions.LoadOrStore(actionKey, true); loaded {
		return
	}
	if !m.trackAsync() {
		m.progress.actions.Delete(actionKey)
		return
	}
	go func() {
		defer m.untrackAsync()
		defer m.progress.actions.Delete(actionKey)
		actionCtx, cancel := context.WithTimeout(ctx, status.Bound)
		defer cancel()
		if status.Step >= 3 && !m.progressStillBlocked(actionCtx, status) {
			return
		}
		switch status.Step {
		case 1:
			m.progress.mu.Lock()
			recover := m.progress.recover
			m.progress.mu.Unlock()
			nodes := map[string]bool{}
			var queries sync.WaitGroup
			for _, t := range m.Targets() {
				node := mustNodeID(t)
				if recover != nil && !nodes[node] && m.nodeRecoveryConnected(actionCtx, node) {
					nodes[node] = true
					queries.Add(1)
					go func(node string) {
						defer queries.Done()
						if err := recover(actionCtx, node, status.Bound); err != nil {
							m.log.Warn("progress authoritative refresh", "node", node, "error", err)
						}
					}(node)
				}
			}
			m.initializeResidencyRecovery(actionCtx)
			m.recoverRegisteredResidencyTransitions(actionCtx)
			queries.Wait()
		case 2:
			m.signal()
		case 3:
			for _, t := range targets {
				if err := m.progressFreeMemory(actionCtx, t, status.Model); errors.Is(err, errProgressVRAM) {
					if err := m.progressReclaim(actionCtx, t, w); err != nil {
						m.log.Warn("progress reclaim", "target", t.ID, "error", err)
					}
				}
			}
		case 4:
			v := m.PlannerRuntime()
			v.Mode = "off"
			if v.ShadowModels == nil {
				v.ShadowModels = map[string]string{}
			}
			v.ShadowModels[status.Model] = "progress watchdog: " + strings.Join(status.Blockers, "; ")
			if backing, ok := m.store.(store.PlannerExecutorStore); ok {
				if err := backing.SavePlannerRuntime(actionCtx, v); err != nil {
					m.log.Error("progress planner persistence", "error", err)
				}
			}
			m.applyPlannerRuntime(v)
		case 5:
			m.progress.mu.Lock()
			exit := m.progress.exit
			m.progress.mu.Unlock()
			if done, ok := m.progress.alertDone.Load(key); ok {
				select {
				case <-done.(chan struct{}):
				case <-actionCtx.Done():
				}
			}
			verifyCtx, verifyCancel := context.WithTimeout(ctx, status.Bound)
			defer verifyCancel()
			if exit != nil && m.progressStillBlocked(verifyCtx, status) {
				exit(1)
			}
		}
		m.signal()
	}()
}

var errProgressVRAM = errors.New("insufficient measured free VRAM")

// Safe mode never bypasses live streams, missing telemetry, or an offline node.
// With no controller footprint observation, retain exclusive node/runtime
// allocation rather than inventing a new measurement gate. Positive measured
// free VRAM is required. Unknown companion splits follow that same fallback;
// a whole-model total is never presented as a measured per-card requirement.
func (m *Manager) progressFreeMemory(ctx context.Context, t Target, model string, excludeWorkloadID ...string) error {
	if !m.nodeRecoveryConnected(ctx, mustNodeID(t)) {
		return fmt.Errorf("node offline")
	}
	if err := m.progressPhysicalIdle(ctx, t, excludeWorkloadID...); err != nil {
		return err
	}
	capacity, err := m.capacityForModel(ctx, t, model)
	required := int64(0)
	unknownFootprint := false
	if err == nil {
		required, err = addCapacityBytes(capacity.ModelBytes, capacity.ProfileBytes)
	} else if t.StandaloneVRAMVerified {
		required, err = checkedMiBToBytes(t.StandaloneVRAMMB, "measured model VRAM")
		if len(targetAccelerators(t)) > 1 {
			required = 0
			unknownFootprint = true
		}
	} else {
		err = nil
		unknownFootprint = true
	}
	if err != nil {
		return err
	}
	if required <= 0 {
		unknownFootprint = true
	}
	resident := hasExact(t.ResidentModels, model) && m.residentOccupiesCard(ctx, t, model)
	if resident {
		required = 0
		unknownFootprint = false
	}
	if len(excludeWorkloadID) > 0 && excludeWorkloadID[0] != "" {
		m.placementMu.Lock()
		for _, p := range m.activePlacements {
			if p.workloadID == excludeWorkloadID[0] && p.requestIncrementVerified {
				required, err = addCapacityBytes(required, p.requestIncrementBytes)
				break
			}
		}
		m.placementMu.Unlock()
		if err != nil {
			return err
		}
	}
	_, reserve, _, err := targetCapacityBytes(t)
	if err != nil {
		return err
	}
	node, err := m.nodes.GetNode(ctx, mustNodeID(t))
	if err != nil {
		return err
	}
	for _, card := range targetAccelerators(t) {
		needed := required
		unknownCard := unknownFootprint
		if card != t.AcceleratorID {
			needed = 0
			unknownCard = !resident
		}
		needed, err = addCapacityBytes(needed, reserve)
		if err != nil {
			return err
		}
		found := false
		for _, a := range node.Accelerators {
			if a.ID != card {
				continue
			}
			found = true
			free, err := checkedMiBToBytes(a.VRAMFreeMB, "measured free VRAM")
			if err != nil {
				return err
			}
			if a.VRAMTotalMB <= 0 || free < needed || unknownCard && free <= needed {
				return fmt.Errorf("%w on %s", errProgressVRAM, card)
			}
		}
		if !found {
			return fmt.Errorf("card telemetry unavailable: %s", card)
		}
	}
	return nil
}

// Reuse fenced reclaim paths, never delete projections or command fences.
// All runtime reclaim implementations are eligible; all queued work is protected.
func (m *Manager) progressReclaim(ctx context.Context, selected Target, w *domain.Workload) error {
	release, err := m.beginResidencyOperation(ctx)
	if err != nil {
		return err
	}
	defer release()
	rows, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return err
	}
	targets := m.Targets()
	residencies, err := m.store.ListModelResidencies(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, t := range targets {
		if t.ID != selected.ID && !targetsShareAccelerator(t, selected) {
			continue
		}
		if t.QueuePending > 0 || !m.progressIdle(t, targets, rows) {
			continue
		}
		demand := false
		for _, job := range rows {
			if job.Request.Adapter != t.Adapter || !queuedWorkload(job) {
				continue
			}
			if job.Request.ID == w.Request.ID || job.Request.PinnedTargetID != "" && job.Request.PinnedTargetID != t.ID {
				continue
			}
			if !t.SupportsModelLifecycle && containsString(t.Models, workloadModel(job)) {
				demand = true
			}
		}
		if demand {
			continue
		}
		m.mu.RLock()
		adapter := m.adapters[t.Adapter]
		m.mu.RUnlock()
		if t.SupportsModelLifecycle {
			lifecycle, ok := m.adapterLifecycle(t.Adapter)
			if !ok {
				continue
			}
			models := append([]string(nil), t.ResidentModels...)
			for _, row := range residencies {
				if row.TargetID == t.ID && row.ObservedTier == domain.ResidencyHotVRAM && !hasExact(models, row.Model) {
					models = append(models, row.Model)
				}
			}
			for _, model := range models {
				queued := false
				for _, job := range rows {
					if queuedWorkload(job) && job.Request.Adapter == t.Adapter && hasExact(progressModels(job), model) && (job.Request.PinnedTargetID == "" || job.Request.PinnedTargetID == t.ID) {
						queued = true
						break
					}
				}
				if queued || m.modelActiveOnTarget(model, t.ID) || (t.ID == selected.ID && model == workloadModel(w)) {
					continue
				}
				if _, err := m.transitionModel(ctx, lifecycle, t, model, reclaimResidencyTier(t), "progress_reclaim", w.Request.OwnerID, w.Request.ID, newID("progress-reclaim"), nil); err != nil {
					failures = append(failures, err)
					continue
				}
				t = m.targetByID(t.ID)
			}
		} else if reclaimer, ok := adapter.(AcceleratorReclaimer); ok && t.SupportsAcceleratorReclaim {
			if strings.EqualFold(t.Adapter, "comfy") {
				if _, err := m.transitionRuntimeCache(ctx, reclaimer, t, w, nil, "progress_reclaim"); err != nil {
					failures = append(failures, err)
					continue
				}
			} else {
				release, ok := m.beginTargetResidencyRecovery(t)
				if !ok {
					continue
				}
				err := reclaimer.ReclaimAccelerator(ctx, t)
				release()
				if err != nil {
					failures = append(failures, err)
					continue
				}
				m.progress.runtimeReclaimed.Store(t.ID, time.Now().UTC())
				// A successful unload is an attempt, not a fabricated free-memory observation.
				m.audit(ctx, "progress-watchdog", w.Request.ID, "progress.reclaim", "info", map[string]string{"target": t.ID, "runtime": t.Adapter})
			}
		}
	}
	return errors.Join(failures...)
}

func (m *Manager) progressPhysicalIdle(ctx context.Context, t Target, exclude ...string) error {
	ignored := ""
	if len(exclude) > 0 {
		ignored = exclude[0]
	}
	targets := m.Targets()
	rows, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return err
	}
	for _, peer := range targets {
		if peer.ID != t.ID && !targetsShareAccelerator(peer, t) {
			continue
		}
		if peer.QueueRunning > 0 || peer.QueuePending > 0 {
			return fmt.Errorf("runtime has active or queued work")
		}
		m.placementMu.Lock()
		count := m.targetActive[peer.ID]
		for _, p := range m.activePlacements {
			if ignored != "" && p.workloadID == ignored && p.targetID == peer.ID {
				count--
			}
		}
		m.placementMu.Unlock()
		if count > 0 {
			return fmt.Errorf("active streams on cards")
		}
		for _, w := range rows {
			if w.Request.ID != ignored && w.Status == domain.WorkloadRunning && w.Plan != nil && w.Plan.TargetID == peer.ID {
				return fmt.Errorf("active streams on cards")
			}
		}
	}
	return nil
}

// Suspend advisory planner moves involving a model in safe mode. Durable
// commands already sent still reconcile through the authoritative recovery path.
func (m *Manager) progressPlannerHeld(targetID, model string) bool {
	t := m.targetByID(targetID)
	if m.progressSafe(t.Adapter, model) {
		return true
	}
	held := false
	m.progress.safe.Range(func(key, value any) bool {
		parts := strings.SplitN(key.(string), "\x00", 2)
		if len(parts) == 2 && parts[0] == t.Adapter && containsString(t.Models, parts[1]) {
			held = true
			return false
		}
		return true
	})
	return held
}

// Keep only aggregate history in memory. Steady-state watchdog passes read
// active inventory plus rows updated since the previous read, rather than
// deserializing every historical prompt once per admission tick.
type progressMeasurement struct {
	adapter, model string
	firstTokenMS   float64
	startedAt      time.Time
}

func (m *Manager) progressRows(ctx context.Context) ([]*domain.Workload, error) {
	m.progress.scanMu.Lock()
	defer m.progress.scanMu.Unlock()
	at := time.Now().UTC()
	current, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return nil, err
	}
	recent, err := m.store.ListRecentWorkloads(ctx, m.progress.historySince)
	if err != nil {
		return nil, err
	}
	if m.progress.measurements == nil {
		m.progress.measurements = map[string]progressMeasurement{}
	}
	for _, rows := range [][]*domain.Workload{recent, current} {
		for _, w := range rows {
			for _, model := range progressModels(w) {
				key := progressKey(w.Request.Adapter, model)
				v := m.progress.measurements[key]
				v.adapter, v.model = w.Request.Adapter, model
				if w.StartedAt != nil && w.StartedAt.After(v.startedAt) {
					v.startedAt = *w.StartedAt
				}
				if w.Execution != nil {
					if w.Execution.StartedAt.After(v.startedAt) {
						v.startedAt = w.Execution.StartedAt
					}
					if w.Execution.Performance != nil {
						v.firstTokenMS = max(v.firstTokenMS, w.Execution.Performance.TTFTMS)
					}
				}
				m.progress.measurements[key] = v
			}
		}
	}
	m.progress.historySince = at
	rows := append([]*domain.Workload(nil), current...)
	for _, v := range m.progress.measurements {
		payload, _ := json.Marshal(map[string]string{"model": v.model})
		start := v.startedAt
		rows = append(rows, &domain.Workload{Request: domain.WorkloadRequest{Adapter: v.adapter, Payload: payload}, Status: domain.WorkloadSucceeded, StartedAt: &start, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{TTFTMS: v.firstTokenMS}}})
	}
	return rows, nil
}

// Revalidate before destructive escalation. Work may have started between the
// watchdog snapshot and this asynchronous action; such a race must not restart
// a core that has already restored service.
func (m *Manager) progressStillBlocked(ctx context.Context, status ProgressStatus) bool {
	rows, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return false
	}
	m.progress.mu.Lock()
	entry := m.progress.entries[progressKey(status.Adapter, status.Model)]
	if entry == nil || entry.Step != status.Step || entry.State == "recovered" {
		m.progress.mu.Unlock()
		return false
	}
	baseline := entry.lastStart
	epoch := entry.lastStep
	lastTokens := entry.lastTokens
	m.progress.mu.Unlock()
	waiting := false
	tokens := int64(0)
	for _, w := range rows {
		if w.Request.Adapter != status.Adapter || !hasExact(progressModels(w), status.Model) {
			continue
		}
		if w.Status == domain.WorkloadRunning || w.StartedAt != nil && w.StartedAt.After(baseline) {
			return false
		}
		if live, ok := m.LiveProgress(w.Request.ID); ok {
			tokens += live.Tokens
		}
		waiting = waiting || queuedWorkload(w)
	}
	if !waiting || tokens > lastTokens {
		return false
	}
	recent, err := m.store.ListRecentWorkloads(ctx, epoch.Add(-status.Bound))
	if err != nil {
		return false
	}
	for _, w := range recent {
		if w.Request.Adapter == status.Adapter && hasExact(progressModels(w), status.Model) {
			if w.StartedAt != nil && w.StartedAt.After(baseline) || w.Execution != nil && w.Execution.StartedAt.After(baseline) {
				return false
			}
		}
	}
	targets := m.Targets()
	for _, t := range targets {
		if t.Enabled && t.Adapter == status.Adapter && containsString(t.Models, status.Model) && m.nodeRecoveryConnected(ctx, mustNodeID(t)) && m.progressIdle(t, targets, rows) {
			return true
		}
	}
	return false
}

// A Comfy workflow can require several installed weights without a top-level
// model field. Each required model has its own clock; starting the workflow
// restores progress for all of its weights, not for unrelated workflows.
func progressModels(w *domain.Workload) []string {
	models := []string{}
	if model := workloadModel(w); model != "" {
		models = append(models, model)
	}
	if strings.EqualFold(w.Request.Adapter, "comfy") {
		required, _, _ := comfyWorkflowRequirements(w.Request.Payload, nil)
		for _, model := range required {
			if model != "" && !hasExact(models, model) {
				models = append(models, model)
			}
		}
	}
	if len(models) == 0 {
		return []string{""}
	}
	sort.Strings(models)
	return models
}
func (m *Manager) progressWorkloadSafe(w *domain.Workload) bool {
	for _, model := range progressModels(w) {
		if m.progressSafe(w.Request.Adapter, model) {
			return true
		}
	}
	return false
}
