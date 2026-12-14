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
	"sync/atomic"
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
	lastStep       time.Time
	lastStart      time.Time
	progressed     bool
	lastAlert      time.Time
	lastTokens     int64
	actionPending  bool
	actionDuration time.Duration
	completedStep  int
}
type progressWatch struct {
	mu                sync.Mutex
	scanMu            sync.Mutex
	historySince      time.Time
	snapshot          *controllerWorkloadSnapshot
	snapshotRows      []*domain.Workload
	measurements      map[string]progressMeasurement
	entries           map[string]*progressEntry
	safe              sync.Map
	runtimeVRAM       sync.Map
	runtimeReclaimed  sync.Map
	runtimeCache      sync.Map
	runtimeCacheSkips atomic.Uint64
	actions           sync.Map
	alertDone         sync.Map
	plannerMu         sync.Mutex
	plannerPrevious   *store.PlannerRuntime
	plannerHolds      map[string]string
	recover           func(context.Context, string, time.Duration) error
	exit              func(int)
	webhook           string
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

// progressStarted ends the override at durable admission, before another job
// can enter on stale safe-mode gates. Sampling remains the fallback for tokens
// and work started by other recovery paths.
func (m *Manager) progressStarted(ctx context.Context, w *domain.Workload) {
	now := time.Now().UTC()
	for _, model := range progressModels(w) {
		key := progressKey(w.Request.Adapter, model)
		m.progress.mu.Lock()
		e := m.progress.entries[key]
		if e != nil {
			e.progressed, e.SafeMode = true, false
			e.State, e.Step = "progressing", 0
			e.Since, e.lastStep = now, now
			if w.StartedAt != nil {
				e.lastStart = progressLatest(e.lastStart, *w.StartedAt)
			}
		}
		m.progress.safe.Delete(key)
		m.progress.mu.Unlock()
		m.progressRestorePlanner(ctx, key)
	}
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

// Real request latency includes the admission-to-dispatch interval. Use p95
// across retained job measurements, never a sum of unrelated TTFT maxima.
func (m *Manager) progressBound(ctx context.Context, model string, targets []Target, history []*domain.Workload) time.Duration {
	var samples []time.Duration
	for _, w := range history {
		if len(targets) == 0 || w.Request.Adapter != targets[0].Adapter || !hasExact(progressModels(w), model) {
			continue
		}
		if d := progressAdmissionFirst(w); d > 0 {
			samples = append(samples, d)
		}
	}
	latency := progressP95(samples)
	if latency <= 0 {
		latency = m.progressLoadReclaim(ctx, model, targets, false) + m.leaseTTL
	}
	// An idle card may still hold weights. Include the largest resident's
	// measured reclaim plus reload cost, across every overlapping runtime.
	var displacement time.Duration
	residencies, err := m.store.ListModelResidencies(ctx)
	if err != nil {
		return max(latency, m.residency.TransitionTimeout) + runtimeFailureProbeCadence
	}
	for _, peer := range m.Targets() {
		overlaps := false
		for _, t := range targets {
			overlaps = overlaps || progressSharesCards(peer, t)
		}
		if !overlaps {
			continue
		}
		models := append([]string(nil), peer.ResidentModels...)
		for _, r := range residencies {
			if r.TargetID == peer.ID && r.ObservedTier == domain.ResidencyHotVRAM && !hasExact(models, r.Model) {
				models = append(models, r.Model)
			}
		}
		for _, resident := range models {
			if resident != model && m.residentOccupiesCard(ctx, peer, resident) {
				displacement = max(displacement, m.progressLoadReclaim(ctx, resident, []Target{peer}, true))
			}
		}
	}
	return latency + displacement + runtimeFailureProbeCadence
}

func progressAdmissionFirst(w *domain.Workload) time.Duration {
	if w.StartedAt == nil || w.Execution == nil || w.Execution.Performance == nil || w.Execution.Performance.TTFTMS <= 0 {
		return 0
	}
	first := time.Duration(w.Execution.Performance.TTFTMS * float64(time.Millisecond))
	if w.Execution.StartedAt.After(*w.StartedAt) {
		first += w.Execution.StartedAt.Sub(*w.StartedAt)
	}
	return first
}
func progressP95(samples []time.Duration) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	return samples[(store.DurationEvidencePercentile*len(samples)+99)/100-1]
}
func (m *Manager) progressLoadReclaim(ctx context.Context, model string, targets []Target, reclaim bool) time.Duration {
	var loads, stops []time.Duration
	for _, t := range targets {
		if backing, ok := m.store.(store.CapabilityStore); ok {
			_ = store.WalkCapability(ctx, backing, store.CapabilityQuery{Kind: "load"}, func(r capability.Record) {
				if r.Load != nil && r.Load.Model == model && r.Load.TargetID == t.ID && r.Load.Outcome == "loaded" && r.Load.WallSeconds > 0 {
					loads = append(loads, time.Duration(r.Load.WallSeconds*float64(time.Second)))
				}
			})
		}
		rows, err := m.store.ListTargetResidencyTransitions(ctx, t.ID, model)
		if err != nil {
			continue
		}
		for _, tr := range rows {
			if tr.Status != domain.ResidencyTransitionSucceeded || tr.StartedAt == nil || tr.FinishedAt == nil {
				continue
			}
			d := tr.FinishedAt.Sub(*tr.StartedAt)
			if d <= 0 {
				continue
			}
			if tr.ToTier == domain.ResidencyHotVRAM {
				loads = append(loads, d)
			} else if tr.FromTier == domain.ResidencyHotVRAM {
				stops = append(stops, d)
			}
		}
	}
	load := progressP95(loads)
	if load <= 0 {
		load = m.residency.TransitionTimeout
	}
	if !reclaim {
		return load
	}
	stop := progressP95(stops)
	if stop <= 0 {
		stop = m.residency.TransitionTimeout
	}
	return load + stop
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

// Compare physical IDs on the node, independently of target/runtime keys.
func progressSharesCards(a, b Target) bool {
	return mustNodeID(a) == mustNodeID(b) && (a.ID == b.ID || targetsShareAccelerator(a, b))
}

// Pending admission reservations and readiness fences do not represent running
// work. Durable running jobs, trace card ownership, live streams and telemetry do.
func (m *Manager) progressIdle(ctx context.Context, target Target, targets []Target, rows []*domain.Workload) bool {
	return m.progressCardsIdle(ctx, target, targets, rows, "") == nil
}

// An instance key can change while its primary card stays stable. Expand that
// physical ID through all advertised split-card runtimes before declaring idle.
func progressCardAliasBusy(target Target, targets []Target, targetID, card string, models []string) bool {
	if hasExact(targetAccelerators(target), card) && card != "" {
		return true
	}
	for _, peer := range targets {
		if peer.ID == targetID {
			return progressSharesCards(peer, target)
		}
	}
	if card == "" {
		return false
	}
	// Only an unregistered instance needs alias resolution. A known one-card
	// runtime does not inherit companions from a dormant split runtime.
	for _, peer := range targets {
		if peer.AcceleratorID != card || !progressSharesCards(peer, target) {
			continue
		}
		for _, model := range models {
			if hasExact(peer.Models, model) || hasExact(peer.ResidentModels, model) {
				return true
			}
		}
	}
	return false
}
func (m *Manager) progressCardsIdle(ctx context.Context, target Target, targets []Target, rows []*domain.Workload, ignored string) error {
	cards := targetAccelerators(target)
	// Resolve retired instance keys as well as current advertisements.
	m.mu.RLock()
	for _, t := range m.retiredTargets {
		// Retired counters are historical; use these rows only for identity.
		t.QueueRunning, t.QueuePending = 0, 0
		targets = append(targets, t)
	}
	m.mu.RUnlock()
	if backing, ok := m.store.(store.InstanceStore); ok {
		instances, err := backing.ListInstances(ctx)
		if err != nil {
			return err
		}
		for _, v := range instances {
			if len(v.Spec.Cards) == 0 {
				continue
			}
			targets = append(targets, Target{ID: v.TargetID, NodeID: v.NodeID, AcceleratorID: v.Spec.Cards[0], CompanionAcceleratorIDs: v.Spec.Cards[1:]})
		}
	}
	if len(cards) == 0 || m.nodes == nil {
		return fmt.Errorf("card telemetry unavailable")
	}
	peers := map[string]bool{}
	for _, peer := range targets {
		if progressSharesCards(peer, target) {
			peers[peer.ID] = true
			if peer.QueueRunning > 0 {
				return fmt.Errorf("runtime running work")
			}
		}
	}
	busyIDs := map[string]bool{}
	resolved := map[string]bool{}
	for _, w := range rows {
		if w.Request.ID == ignored {
			continue
		}
		_, live := m.LiveProgress(w.Request.ID)
		if w.Status != domain.WorkloadRunning && !live {
			continue
		}
		busyIDs[w.Request.ID] = true
		// Controller summaries, parked retries and pending admissions can lack
		// Plan while retaining authoritative placement elsewhere.
		placements := []domain.ExecutionPlan{{TargetID: w.Decision.TargetID, AcceleratorID: w.Decision.AcceleratorID}}
		if w.Plan != nil {
			placements = append(placements, *w.Plan)
		}
		m.placementMu.Lock()
		if p, ok := m.activePlacements[w.Request.ID]; ok {
			placements = append(placements, domain.ExecutionPlan{TargetID: p.targetID, AcceleratorID: p.acceleratorID})
		}
		m.placementMu.Unlock()
		m.mu.RLock()
		if p := m.pendingStreams[w.Request.ID]; p != nil {
			placements = append(placements, domain.ExecutionPlan{TargetID: p.target.ID, AcceleratorID: p.target.AcceleratorID})
		}
		if r := m.reservations[w.Request.ID]; r != nil {
			placements = append(placements, domain.ExecutionPlan{TargetID: r.targetID})
		}
		m.mu.RUnlock()
		for _, p := range placements {
			resolved[w.Request.ID] = resolved[w.Request.ID] || p.AcceleratorID != ""
			for _, t := range targets {
				if t.ID == p.TargetID && p.TargetID != "" {
					resolved[w.Request.ID] = true
				}
			}
			if peers[p.TargetID] || progressCardAliasBusy(target, targets, p.TargetID, p.AcceleratorID, progressModels(w)) {
				return fmt.Errorf("running workload %s on cards", w.Request.ID)
			}
		}

	}
	if backing, ok := m.store.(store.TraceStore); ok {
		active, err := backing.ListFleetActive(ctx)
		if err != nil {
			return err
		}
		for _, row := range active {
			if row.Workload.Request.ID == ignored {
				continue
			}
			_, live := m.LiveProgress(row.Workload.Request.ID)
			if row.Workload.Status != domain.WorkloadRunning && !live {
				continue
			}
			for _, fact := range row.Reservations {
				if fact.ReleasedAt != nil {
					continue
				}
				if len(fact.AcceleratorIDs) > 0 {
					resolved[row.Workload.Request.ID] = true
				}
				for _, id := range fact.AcceleratorIDs {
					if hasExact(cards, id) {
						return fmt.Errorf("running reservation on cards")
					}
				}
			}
		}
	}
	for id := range busyIDs {
		if !resolved[id] {
			return fmt.Errorf("running workload %s placement unknown", id)
		}
	}
	// A stream absent from this snapshot may belong to a known placement on
	// another card. Resolve it before turning an orphan into a fleet-wide veto.
	orphans := map[string]bool{}
	collect := func(id, _ any) bool {
		if id.(string) != ignored && !busyIDs[id.(string)] {
			orphans[id.(string)] = true
		}
		return true
	}
	m.liveProgress.byID.Range(collect)
	m.asyncRuns.Range(collect)
	for id := range orphans {
		m.placementMu.Lock()
		p, ok := m.activePlacements[id]
		m.placementMu.Unlock()
		if ok {
			if peers[p.targetID] || progressCardAliasBusy(target, targets, p.targetID, p.acceleratorID, []string{p.model}) {
				return fmt.Errorf("live stream %s on cards", id)
			}
			resolved[id] = p.acceleratorID != ""
			for _, t := range targets {
				if t.ID == p.targetID {
					resolved[id] = true
				}
			}
		}
		if !resolved[id] {
			return fmt.Errorf("live stream %s placement unknown", id)
		}
	}
	queued := map[string]bool{}
	for _, w := range rows {
		if queuedWorkload(w) {
			queued[w.Request.ID] = true
		}
	}
	m.placementMu.Lock()
	defer m.placementMu.Unlock()
	for _, p := range m.activePlacements {
		if p.workloadID != ignored && !queued[p.workloadID] && (peers[p.targetID] || progressCardAliasBusy(target, targets, p.targetID, p.acceleratorID, []string{p.model})) {
			return fmt.Errorf("active stream on cards")
		}
	}
	for id := range peers {
		count := m.targetActive[id]
		for _, p := range m.activePlacements {
			if p.targetID == id && (queued[p.workloadID] || p.workloadID == ignored) {
				count--
			}
		}
		if count > 0 {
			return fmt.Errorf("active streams on cards")
		}
	}
	node, err := m.nodes.GetNode(ctx, mustNodeID(target))
	if err != nil {
		return err
	}
	for _, card := range cards {
		found := false
		for _, a := range node.Accelerators {
			if a.ID == card {
				found = true
				if a.UtilizationPct > 0 {
					return fmt.Errorf("card has in-flight work")
				}
			}
		}
		if !found {
			return fmt.Errorf("card telemetry unavailable: %s", card)
		}
	}
	return nil
}

func (m *Manager) checkProgress(ctx context.Context, now time.Time) {
	// Retain short executions between samples and measured first-token history.
	rows, err := m.progressRowsAt(ctx, now)
	if err != nil {
		return
	}
	targets := m.Targets()
	waiting := map[string][]*domain.Workload{}
	running := map[string]bool{}
	starts := map[string]time.Time{}
	tokens := map[string]int64{}
	for _, w := range rows {
		for _, model := range m.controllerProgressModels(w) {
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
				m.progressRestorePlanner(ctx, key)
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
			if m.nodeRecoveryConnected(ctx, mustNodeID(t)) && m.progressIdle(ctx, t, targets, rows) {
				eligible = append(eligible, t)
			}
		}
		bound := m.progressBound(ctx, model, eligible, rows)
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
			// Persisted job age is not controller observation time.
			since := now
			e = &progressEntry{ProgressStatus: ProgressStatus{Adapter: adapter, Model: model, State: "watching", Since: since}, lastStep: since, lastStart: starts[key]}
			m.progress.entries[key] = e
		}
		bound = max(bound, e.Bound)
		e.Waiting, e.Bound, e.Blockers = len(jobs), bound, blockers
		progressed := starts[key].After(e.lastStart) || running[key] || tokens[key] > e.lastTokens
		e.lastTokens = tokens[key]
		recent := false
		capacityBusy := false
		for _, job := range jobs {
			recent = recent || !job.CreatedAt.IsZero() && now.Sub(job.CreatedAt) < bound
			capacityBusy = capacityBusy || progressFastRouteGate(job.Decision.Blocker)
		}
		if progressed || recent || capacityBusy || len(eligible) == 0 {
			e.Step, e.completedStep = 0, 0
			if progressed || recent || capacityBusy {
				e.SafeMode = false
				m.progress.safe.Delete(key)
			}
			if progressed {
				e.progressed = true
				e.SafeMode = false
				m.progress.safe.Delete(key)
				e.lastStart = starts[key]
				e.Step = 0
			}
			e.Since, e.lastStep = now, now
			if progressed {
				e.State = "progressing"
			} else {
				e.Step = 0
				e.State = "capacity_busy"
			}
			m.progress.mu.Unlock()
			m.progressRestorePlanner(ctx, key)
			continue
		}
		if e.actionPending || now.Sub(e.lastStep) < max(bound, e.actionDuration) || e.Step >= 5 {
			m.progress.mu.Unlock()
			continue
		}
		if e.Step == 4 && (e.completedStep != 4 || now.Sub(m.startedAt) < bound || now.Sub(e.Since) < time.Duration(e.Step+1)*bound || m.progressAnyRunning(ctx)) {
			e.State, e.lastStep = "exit_deferred", now
			status := e.ProgressStatus
			m.progress.mu.Unlock()
			m.progressEvent(ctx, status, "exit_deferred", now)
			continue
		}
		e.Step++
		e.StepReached = max(e.StepReached, e.Step)
		e.lastStep, e.State = now, "escalating"
		e.actionPending = true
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
	started := time.Now()
	m.progress.mu.Lock()
	owner := m.progress.entries[key]
	epoch := time.Time{}
	if owner != nil {
		epoch = owner.lastStep
	}
	m.progress.mu.Unlock()
	complete := func() {
		m.progress.mu.Lock()
		defer m.progress.mu.Unlock()
		if e := m.progress.entries[key]; e != nil && e == owner {
			e.actionPending = false
			if e.Step == status.Step && e.lastStep.Equal(epoch) {
				e.completedStep = status.Step
				e.actionDuration = time.Since(started)
				e.lastStep = progressLatest(e.lastStep.Add(e.actionDuration), time.Now().UTC())
			}
		}
	}
	actionKey := fmt.Sprintf("%s:%p:%d", key, owner, status.Step)
	if _, loaded := m.progress.actions.LoadOrStore(actionKey, true); loaded {
		return
	}
	if !m.trackAsync() {
		complete()
		m.progress.actions.Delete(actionKey)
		return
	}
	go func() {
		defer m.untrackAsync()
		defer m.progress.actions.Delete(actionKey)
		defer complete()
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
			m.progressHoldPlanner(actionCtx, key, status)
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
			if m.progressAnyRunning(verifyCtx) {
				m.progress.mu.Lock()
				if e := m.progress.entries[key]; e == owner && e.Step == 5 {
					e.Step = 4
					e.State = "exit_deferred"
					status = e.ProgressStatus
				}
				m.progress.mu.Unlock()
				m.progressEvent(ctx, status, "exit_deferred", time.Now().UTC())
				return
			}
			m.progress.mu.Lock()
			completed := owner != nil && owner.completedStep == 4
			m.progress.mu.Unlock()
			if exit != nil && completed && m.progressStillBlocked(verifyCtx, status) && !m.progressAnyRunning(verifyCtx) {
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
	yielding := m.plannerProcessMemory().Yielding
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
			if a.VRAMTotalMB <= 0 {
				return fmt.Errorf("%w on %s", errProgressVRAM, card)
			}
			freeMiB := int64(availableVRAMMiB(float64(a.VRAMTotalMB), float64(a.VRAMFreeMB), yielding[card]))
			free, err := checkedMiBToBytes(freeMiB, "measured free VRAM")
			if err != nil {
				return err
			}
			if free < needed || unknownCard && free <= needed {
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
		if t.QueuePending > 0 || !m.progressIdle(ctx, t, targets, rows) {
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
		if t.SupportsModelLifecycle && !managedRuntimeCache(t) {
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
	rows, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return err
	}
	return m.progressCardsIdle(ctx, t, m.Targets(), rows, ignored)
}

// Exiting affects every model, including streams on unrelated cards/nodes.
func (m *Manager) progressAnyRunning(ctx context.Context) bool {
	rows, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return true
	}
	for _, w := range rows {
		if w.Status == domain.WorkloadRunning {
			return true
		}
		if _, ok := m.LiveProgress(w.Request.ID); ok {
			return true
		}
	}
	live := false
	m.liveProgress.byID.Range(func(_, _ any) bool { live = true; return false })
	m.asyncRuns.Range(func(_, _ any) bool { live = true; return false })
	if live {
		return true
	}
	for _, t := range m.Targets() {
		if t.QueueRunning > 0 {
			return true
		}
	}
	m.placementMu.Lock()
	defer m.placementMu.Unlock()
	for _, n := range m.targetActive {
		if n > 0 {
			return true
		}
	}
	return false
}

// The watchdog override is temporary. Keep the durable mode intact so a crash
// cannot strand the planner off; the last recovering stall restores the mode.
func (m *Manager) progressHoldPlanner(ctx context.Context, key string, status ProgressStatus) {
	m.progress.plannerMu.Lock()
	defer m.progress.plannerMu.Unlock()
	if !m.progressStillBlocked(ctx, status) {
		return
	}
	v := m.PlannerRuntime()
	if m.progress.plannerPrevious == nil {
		previous := m.PlannerRuntime()
		m.progress.plannerPrevious = &previous
		m.progress.plannerHolds = map[string]string{}
	}
	m.progress.plannerHolds[key] = status.Model
	v.Mode = "off"
	v.ShadowModels[status.Model] = "progress watchdog: " + strings.Join(status.Blockers, "; ")
	m.applyPlannerRuntime(v)
}
func (m *Manager) progressRestorePlanner(ctx context.Context, key string) {
	m.progress.plannerMu.Lock()
	defer m.progress.plannerMu.Unlock()
	model, ok := m.progress.plannerHolds[key]
	if !ok {
		return
	}
	v := m.PlannerRuntime()
	previous := m.progress.plannerPrevious
	if reason, ok := previous.ShadowModels[model]; ok {
		v.ShadowModels[model] = reason
	} else {
		delete(v.ShadowModels, model)
	}
	delete(m.progress.plannerHolds, key)
	if len(m.progress.plannerHolds) == 0 {
		if v.Mode == "off" {
			v.Mode = previous.Mode
		}
		// Other planner writes may have persisted the temporary mode during the
		// stall. Restore it durably before releasing ownership of the override.
		if backing, ok := m.store.(store.PlannerExecutorStore); ok {
			if err := backing.SavePlannerRuntime(ctx, v); err != nil {
				m.progress.plannerHolds[key] = model
				m.log.Error("progress planner restoration", "error", err)
				return
			}
		}
		m.progress.plannerPrevious = nil
	}
	m.applyPlannerRuntime(v)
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

// Keep only numeric job measurements in memory. Steady-state watchdog passes read
// active inventory plus rows updated since the previous read, rather than
// deserializing every historical prompt once per admission tick.
type progressMeasurement struct {
	adapter, model   string
	target, id       string
	finishedAt       time.Time
	status           domain.WorkloadStatus
	completionTokens int64
	duration         time.Duration
	admissionFirst   time.Duration
	startedAt        time.Time
	observedAt       time.Time
}

func (m *Manager) progressRows(ctx context.Context) ([]*domain.Workload, error) {
	return m.progressRowsAt(ctx, time.Now().UTC())
}

func (m *Manager) progressRowsAt(ctx context.Context, at time.Time) ([]*domain.Workload, error) {
	m.progress.scanMu.Lock()
	defer m.progress.scanMu.Unlock()
	snapshot, err := m.controllerSnapshotAt(ctx, at)
	if err != nil {
		return nil, err
	}
	if m.progress.snapshot == snapshot {
		return m.progress.snapshotRows, nil
	}
	current := snapshot.rows
	since := m.progress.historySince
	if since.IsZero() {
		since = at.Add(-max(m.leaseTTL, m.residency.TransitionTimeout))
	}
	var recent []*domain.Workload
	if projected, ok := m.store.(store.ControllerProjectionStore); ok {
		recent, err = projected.ListProgressWorkloadSamples(ctx, since, store.DurationEvidenceSamples*m.plannerEvidenceCapacity())
		if err == nil {
			// The first-token projection omits placement. Bounded planner samples
			// supply target identity for completed stream drain measurements.
			var completed []*domain.Workload
			completed, err = projected.ListPlannerWorkloadSamples(ctx, since, store.DurationEvidenceSamples*m.plannerEvidenceCapacity())
			recent = append(recent, completed...)
		}
	} else {
		recent, err = m.store.ListRecentWorkloads(ctx, since)
	}
	if err != nil {
		return nil, err
	}
	if m.progress.measurements == nil {
		m.progress.measurements = map[string]progressMeasurement{}
	}
	for _, rows := range [][]*domain.Workload{recent, current} {
		for _, w := range rows {
			for _, model := range m.controllerProgressModels(w) {
				key := progressKey(w.Request.Adapter, model) + "\x00" + w.Request.ID
				v := m.progress.measurements[key]
				v.adapter, v.model = w.Request.Adapter, model
				v.id = w.Request.ID
				if target := plannerDrainTarget(w); target != "" {
					v.target = target
				}
				if w.FinishedAt != nil {
					v.status = w.Status
					v.finishedAt = *w.FinishedAt
					if w.Status == domain.WorkloadSucceeded && w.StartedAt != nil {
						v.duration = w.FinishedAt.Sub(*w.StartedAt)
					}
				}
				v.observedAt = progressLatest(w.UpdatedAt, w.CreatedAt)
				if w.FinishedAt != nil {
					v.observedAt = progressLatest(v.observedAt, *w.FinishedAt)
				}
				if w.StartedAt != nil {
					v.observedAt = progressLatest(v.observedAt, *w.StartedAt)
				}
				if w.StartedAt != nil && w.StartedAt.After(v.startedAt) {
					v.startedAt = *w.StartedAt
				}
				if w.Execution != nil {
					if w.Execution.StartedAt.After(v.startedAt) {
						v.startedAt = w.Execution.StartedAt
					}
					if w.Execution.Performance != nil {
						v.admissionFirst = progressAdmissionFirst(w)
						v.completionTokens = w.Execution.Performance.CompletionTokens
					}
				}
				m.progress.measurements[key] = v
			}
		}
	}
	m.progress.historySince = at
	rows := append([]*domain.Workload(nil), current...)
	// The existing lease and transition observation deadlines define recency;
	// there is no independent watchdog history tuning window.
	for key, v := range m.progress.measurements {
		if v.observedAt.Before(at.Add(-max(m.leaseTTL, m.residency.TransitionTimeout))) {
			delete(m.progress.measurements, key)
			continue
		}
		payload, _ := json.Marshal(map[string]string{"model": v.model})
		start := v.startedAt
		if v.duration > 0 {
			start = v.finishedAt.Add(-v.duration)
		}
		sample := &domain.Workload{Request: domain.WorkloadRequest{ID: v.id, Adapter: v.adapter, Payload: payload}, Status: domain.WorkloadSucceeded, StartedAt: &start, Decision: domain.AdmissionDecision{TargetID: v.target}, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{TTFTMS: float64(v.admissionFirst) / float64(time.Millisecond), CompletionTokens: v.completionTokens}}}
		if v.finishedAt.IsZero() {
			sample.Request.ID = ""
		}
		if !v.finishedAt.IsZero() {
			finish := v.finishedAt
			sample.FinishedAt = &finish
			sample.Status = v.status
		}
		rows = append(rows, sample)
	}
	m.progress.snapshot, m.progress.snapshotRows = snapshot, rows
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
	asOf := progressLatest(time.Now().UTC(), epoch)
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
		if queuedWorkload(w) && (progressFastRouteGate(w.Decision.Blocker) || !w.CreatedAt.IsZero() && asOf.Sub(w.CreatedAt) < status.Bound) {
			return false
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
		if t.Enabled && t.Adapter == status.Adapter && containsString(t.Models, status.Model) && m.nodeRecoveryConnected(ctx, mustNodeID(t)) && m.progressIdle(ctx, t, targets, rows) {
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

// The shared-GPU fast-route preference is an admission capacity gate.
func progressFastRouteGate(blocker string) bool {
	return strings.Contains(blocker, "waiting for the faster route ") && strings.Contains(blocker, "which shares its GPUs")
}

func progressLatest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
