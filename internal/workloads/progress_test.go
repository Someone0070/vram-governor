package workloads

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func progressMeasuredFixture(t *testing.T, m *Manager, b *store.MemoryStore, target Target, model string, load, first time.Duration) time.Duration {
	t.Helper()
	ctx := context.Background()
	at := time.Now().Add(-4 * (load + first + runtimeFailureProbeCadence))
	end := at.Add(load)
	_, _, err := b.CreateResidencyTransition(ctx, &domain.ResidencyTransition{ID: newID("measured"), IdempotencyKey: newID("measured"), TargetID: target.ID, Model: model, ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionSucceeded, StartedAt: &at, FinishedAt: &end, CreatedAt: at})
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(map[string]string{"model": model})
	_, _, err = b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: newID("history"), Adapter: target.Adapter, Payload: payload}, Status: domain.WorkloadSucceeded, CreatedAt: at, StartedAt: &at, FinishedAt: &end, Execution: &domain.ExecutionHandle{StartedAt: end, Performance: &domain.ExecutionPerformance{TTFTMS: float64(first) / float64(time.Millisecond)}}})
	if err != nil {
		t.Fatal(err)
	}
	rows, _ := b.ListWorkloads(ctx)
	bound := m.progressBound(ctx, model, []Target{target}, rows)
	if want := load + first + runtimeFailureProbeCadence; bound != want {
		t.Fatalf("measured bound %s want %s", bound, want)
	}
	return bound
}
func progressTick(m *Manager, at time.Time) {
	m.checkProgress(context.Background(), at)
	m.asyncWG.Wait()
}
func TestProgressLostResidencyResultReplay(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	ctx := context.Background()
	bound := progressMeasuredFixture(t, m, b, target, "old", 7*time.Second, 2*time.Second)
	now := time.Now().UTC()
	_, _, err := b.AllocateResidencyTransition(ctx, &domain.ResidencyTransition{CapabilityVersion: target.CapabilityVersion, CapabilityRevision: target.CapabilityRevision, RuntimeIdentity: residencyCapacityIdentity(target), ID: "lost-result", IdempotencyKey: durableRequestKey("lost-result"), TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: "old", FromTier: domain.ResidencyHotVRAM, ToTier: domain.ResidencyColdDisk, Reason: "controller-adapter runtime=" + residencyCapacityIdentity(target) + " request=lost-result", Status: domain.ResidencyTransitionRunning, CreatedAt: now.Add(-bound), StartedAt: &now})
	if err != nil {
		t.Fatal(err)
	}
	m.initializeResidencyRecovery(ctx)
	m.SetNodeCommandAvailability(target.NodeID, []string{target.ID}, targetAccelerators(target))
	createEventWaiter(t, b, "resident-waiting", target.Adapter, "old")
	m.reconcile(ctx)
	if row, _ := b.GetWorkload(ctx, "resident-waiting"); row.StartedAt != nil {
		t.Fatal("incident fixture was not fenced")
	}
	refreshed := false
	m.ConfigureProgress("", func(context.Context, string, time.Duration) error {
		refreshed = true
		m.SetNodeCommandAvailability(target.NodeID, nil, nil)
		return nil
	}, nil)
	m.SetNodeControl(func(_ context.Context, _ string, _ string, args map[string]any, _ string) (map[string]any, error) {
		return eventCommandResult(args), nil
	})
	progressTick(m, now)
	progressTick(m, now.Add(bound))
	if !refreshed {
		t.Fatal("watchdog did not re-query authoritative node state")
	}
	transition, _ := b.GetResidencyTransition(ctx, "lost-result")
	if recoverableResidencyTransition(transition) {
		t.Fatalf("lost result remained fenced: %+v", transition)
	}
	m.reconcile(ctx)
	if row, _ := b.GetWorkload(ctx, "resident-waiting"); row.StartedAt == nil {
		t.Fatalf("watchdog did not restore progress within measured bound: %+v", row.Decision)
	}
}

func TestProgressSpeechAdvertisementReplayAndSafeModeDrain(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	// Gemma's measured footprint fits alongside the speech server's 170 MiB.
	m.ReconcileNodeTargets(target.NodeID, map[string]struct{}{})
	target.ID = "node-gemma"
	target.Models = []string{"gemma"}
	target.ResidentModels = nil
	target.StandaloneVRAMMB = 4096
	target.StandaloneVRAMVerified = true
	target.MaxResidentModels = 1
	m.RegisterTarget(target)
	target = m.targetByID(target.ID)
	speech := Target{ID: "node-speech", NodeID: target.NodeID, Adapter: "speech", AcceleratorID: target.AcceleratorID, Models: []string{"whisper"}, ResidentModels: []string{"whisper"}, StandaloneVRAMMB: 2048, StandaloneVRAMVerified: true, Enabled: true}
	m.RegisterTarget(speech)
	m.ObserveRuntimeVRAM(target.NodeID, []RuntimeVRAMObservation{{TargetID: speech.ID, AcceleratorID: speech.AcceleratorID, Model: "whisper", PID: 19, VRAMUsedMB: 170, SampledAt: time.Now().Add(-time.Millisecond)}})
	if m.residentOccupiesCard(context.Background(), speech, "whisper") {
		t.Fatal("170 MiB was treated as a measured 2048 MiB model")
	}
	if err := m.checkLoadCards(context.Background(), target, "gemma"); err != nil {
		t.Fatalf("whisper advertisement blocked gemma: %v", err)
	}
	bound := progressMeasuredFixture(t, m, b, target, "gemma", 5*time.Second, time.Second)
	waiter := createEventWaiter(t, b, "gemma-waiting", target.Adapter, "gemma")
	waiter.TargetRetryAfter = map[string]time.Time{target.ID: time.Now().Add(time.Hour)}
	if _, err := m.replaceWorkloadCAS(context.Background(), waiter, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	// A later advisory guard is deliberately stuck too: generic safe mode must
	// restore progress without adding another incident-specific exception.
	m.recordModelLoadFailure(target, "gemma", "advisory load refusal")
	now := time.Now().UTC()
	progressTick(m, now)
	progressTick(m, now.Add(bound))
	if m.progressSafe(target.Adapter, "gemma") {
		t.Fatal("skipped authoritative refresh stage")
	}
	progressTick(m, m.progress.entries[progressKey(target.Adapter, "gemma")].lastStep.Add(bound-time.Nanosecond))
	if m.progressSafe(target.Adapter, "gemma") {
		t.Fatal("escalated before previous step's bound")
	}
	progressTick(m, m.progress.entries[progressKey(target.Adapter, "gemma")].lastStep.Add(bound))
	if !m.progressSafe(target.Adapter, "gemma") {
		t.Fatal("safe mode not enabled")
	}
	m.SetNodeControl(func(_ context.Context, _ string, _ string, args map[string]any, _ string) (map[string]any, error) {
		return eventCommandResult(args), nil
	})
	m.reconcile(context.Background())
	row, _ := b.GetWorkload(context.Background(), "gemma-waiting")
	if row.StartedAt == nil {
		t.Fatalf("safe mode did not restore dispatch: %+v", row.Decision)
	}
	// A start ends safe mode even while the remaining queue is nonempty.
	createEventWaiter(t, b, "gemma-second", target.Adapter, "gemma")
	progressTick(m, now.Add(2*bound+runtimeFailureProbeCadence))
	if m.progressSafe(target.Adapter, "gemma") {
		t.Fatal("safe mode remained after progress with queued work")
	}
	second, _ := b.GetWorkload(context.Background(), "gemma-second")
	second.Status = domain.WorkloadCancelled
	if _, err := m.replaceWorkloadCAS(context.Background(), second, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	progressTick(m, now.Add(2*bound+2*runtimeFailureProbeCadence))
	if m.progressSafe(target.Adapter, "gemma") {
		t.Fatal("safe mode did not exit after progress and drain")
	}
}

func TestProgressNoEscalationWhileRunningOrCardsBusy(t *testing.T) {
	for _, kind := range []string{"running", "foreign_stream", "runtime_queue", "offline"} {
		t.Run(kind, func(t *testing.T) {
			m, b, target := eventTestManager(t)
			defer m.Close()
			bound := progressMeasuredFixture(t, m, b, target, "old", 3*time.Second, time.Second)
			createEventWaiter(t, b, "waiting", target.Adapter, "old")
			switch kind {
			case "running":
				_, _, err := b.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: "running", Adapter: target.Adapter, Payload: json.RawMessage("{\"model\":\"old\"}")}, Status: domain.WorkloadRunning, Plan: &domain.ExecutionPlan{TargetID: target.ID}})
				if err != nil {
					t.Fatal(err)
				}
			case "foreign_stream":
				peer := target
				peer.ID = "other-runtime"
				peer.Adapter = "speech"
				m.RegisterTarget(peer)
				m.placementMu.Lock()
				m.targetActive[peer.ID] = 1
				m.placementMu.Unlock()
			case "runtime_queue":
				target.QueueRunning = 1
				m.RegisterTarget(target)
			case "offline":
				if err := b.UpdateObserved(context.Background(), target.NodeID, func(o *domain.Observed, _ *[]domain.Accelerator) { o.Connectivity = domain.ConnectivityLost }); err != nil {
					t.Fatal(err)
				}
			}
			now := time.Now()
			progressTick(m, now)
			progressTick(m, now.Add(10*bound))
			for _, status := range m.ProgressStatus() {
				if status.Step != 0 {
					t.Fatalf("escalated with %s: %+v", kind, status)
				}
			}
		})
	}
}

type progressTransport func(*http.Request) (*http.Response, error)

func (f progressTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
func TestProgressWebhookPrivacyAndContentType(t *testing.T) {
	original := http.DefaultClient
	defer func() { http.DefaultClient = original }()
	for _, path := range []string{"/topic", "/topic.json"} {
		called := false
		http.DefaultClient = &http.Client{Transport: progressTransport(func(r *http.Request) (*http.Response, error) {
			called = true
			body, _ := io.ReadAll(r.Body)
			if strings.Contains(string(body), "PRIVATE_PROMPT") || strings.Contains(string(body), "PRIVATE_TOKEN") {
				t.Fatalf("alert leaked request data: %s", body)
			}
			var fields map[string]any
			if err := json.Unmarshal(body, &fields); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"severity", "model", "step", "blockers", "waiting", "since"} {
				if _, ok := fields[key]; !ok {
					t.Fatalf("missing %s", key)
				}
			}
			want := "text/plain; charset=utf-8"
			if strings.HasSuffix(path, ".json") {
				want = "application/json"
			}
			if r.Header.Get("Content-Type") != want {
				t.Fatal(r.Header)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("")), Header: http.Header{}}, nil
		})}
		if err := sendProgressAlert(context.Background(), "http://alerts.invalid"+path, ProgressStatus{Model: "gemma", Step: 2, Blockers: []string{"load guard: PRIVATE_PROMPT PRIVATE_TOKEN"}, Waiting: 1, Since: time.Now()}, "warning"); err != nil {
			t.Fatal(err)
		}
		if !called {
			t.Fatal("webhook not called")
		}
	}
}

func TestProgressEscalationTemporarilyDisablesPlannerThenExits(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Second, time.Second)
	createEventWaiter(t, b, "stuck", target.Adapter, "old")
	exits := 0
	m.ConfigureProgress("", nil, func(code int) {
		if code != 1 {
			t.Errorf("exit code %d", code)
		}
		exits++
	})
	now := time.Now()
	progressTick(m, now)
	now = m.ProgressStatus()[0].Since
	for step := 1; step <= 5; step++ {
		progressTick(m, m.progress.entries[progressKey(target.Adapter, "old")].lastStep.Add(bound-time.Nanosecond))
		if got := m.ProgressStatus()[0].Step; got != step-1 {
			t.Fatalf("early step: %d", got)
		}
		progressTick(m, m.progress.entries[progressKey(target.Adapter, "old")].lastStep.Add(bound))
		if got := m.ProgressStatus()[0].Step; got != step {
			t.Fatalf("step=%d want %d", got, step)
		}
	}
	runtime := m.PlannerRuntime()
	if runtime.Mode != "off" || !strings.Contains(runtime.ShadowModels["old"], "progress watchdog") {
		t.Fatalf("planner override missing: %+v", runtime)
	}
	if reason := plannerStatusBase(runtime)["mode_reason"].(string); !strings.Contains(reason, "progress watchdog") {
		t.Fatalf("planner omitted persisted reason: %s", reason)
	}
	restored := NewManager(quietLogger(), b, time.Minute)
	defer restored.Close()
	if restored.PlannerMode() == "off" {
		t.Fatal("temporary watchdog override survived restart")
	}
	if exits != 1 {
		t.Fatalf("last resort exits=%d", exits)
	}
	events, _ := b.ListAuditEvents(context.Background(), "progress-watchdog", 1000)
	if len(events) != 5 {
		t.Fatalf("missing escalation trace events: %d", len(events))
	}
}

func TestProgressMeasuredFreeMemoryKeepsPhysicalFacts(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	target.Models = []string{"next"}
	target.ResidentModels = nil
	target.Capacity = domain.CapacityBudget{VRAMTotalBytes: 16000 * bytesPerMiB, VRAMHardCapBytes: 16000 * bytesPerMiB, VRAMReserveBytes: 1000 * bytesPerMiB}
	target.StandaloneVRAMMB = 8000
	target.StandaloneVRAMVerified = true
	m.ReconcileNodeTargets(target.NodeID, map[string]struct{}{})
	target.ID = "node-gemma"
	m.RegisterTarget(target)
	m.progress.safe.Store(progressKey(target.Adapter, "next"), true)
	if err := m.checkLoadCards(context.Background(), target, "next"); err != nil {
		t.Fatal(err)
	}
	if err := b.UpdateObserved(context.Background(), target.NodeID, func(_ *domain.Observed, as *[]domain.Accelerator) { (*as)[0].VRAMFreeMB = 8500 }); err != nil {
		t.Fatal(err)
	}
	if err := m.checkLoadCards(context.Background(), target, "next"); err == nil {
		t.Fatal("safe mode bypassed insufficient measured free VRAM")
	}
	if err := b.UpdateObserved(context.Background(), target.NodeID, func(_ *domain.Observed, as *[]domain.Accelerator) { (*as)[0].VRAMFreeMB = 16000 }); err != nil {
		t.Fatal(err)
	}
	peer := target
	peer.ID = "peer"
	peer.Adapter = "speech"
	m.RegisterTarget(peer)
	m.placementMu.Lock()
	m.targetActive[peer.ID] = 1
	m.placementMu.Unlock()
	if err := m.checkLoadCards(context.Background(), target, "next"); err == nil {
		t.Fatal("safe mode bypassed active foreign stream")
	}
}

func TestProgressResidentTruthRequiresProcessAndCardEvidence(t *testing.T) {
	m, _, target := eventTestManager(t)
	defer m.Close()
	for _, adapter := range []string{"speech", "comfy"} {
		target.Adapter = adapter
		target.StandaloneVRAMMB = 2048
		target.StandaloneVRAMVerified = true
		target.CompanionAcceleratorIDs = []string{"node-gpu1"}
		now := time.Now().Add(-time.Millisecond)
		samples := []RuntimeVRAMObservation{{TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: "whisper", PID: 1, VRAMUsedMB: 2048, SampledAt: now}}
		m.ObserveRuntimeVRAM(target.NodeID, samples)
		if m.residentOccupiesCard(context.Background(), target, "whisper") {
			t.Fatal("missing companion-card process evidence accepted")
		}
		samples = append(samples, RuntimeVRAMObservation{TargetID: target.ID, AcceleratorID: "node-gpu1", Model: "whisper", PID: 1, VRAMUsedMB: 2048, SampledAt: now})
		m.ObserveRuntimeVRAM(target.NodeID, samples)
		if !m.residentOccupiesCard(context.Background(), target, "whisper") {
			t.Fatal("consistent per-card process observation discarded")
		}
		samples[0].TargetID = "foreign-runtime"
		m.ObserveRuntimeVRAM(target.NodeID, samples)
		if m.residentOccupiesCard(context.Background(), target, "whisper") {
			t.Fatal("foreign runtime's VRAM proved residency")
		}
	}
}

type progressReclaimer struct {
	*admissionLifecycleAdapter
	calls int
}

func (a *progressReclaimer) ReclaimAccelerator(context.Context, Target) error { a.calls++; return nil }
func (a *progressReclaimer) ReclaimAcceleratorObserved(_ context.Context, t Target, fence int64) (ResidencyObservation, error) {
	a.calls++
	return ResidencyObservation{TargetID: t.ID, Model: "runtime-cache", Tier: domain.ResidencyColdDisk, RuntimeIdentity: residencyCapacityIdentity(t), FencingToken: uint64(fence)}, nil
}
func TestProgressReclaimsEveryIdleRuntimeAndProtectsQueuedWork(t *testing.T) {
	for _, queued := range []bool{false, true} {
		t.Run(map[bool]string{false: "idle", true: "queued"}[queued], func(t *testing.T) {
			m, b, target := eventTestManager(t)
			defer m.Close()
			ctx := context.Background()
			m.SetNodeControl(func(_ context.Context, _ string, _ string, args map[string]any, _ string) (map[string]any, error) {
				return eventCommandResult(args), nil
			})
			// Llama's existing lifecycle path is exercised on the original target.
			for _, name := range []string{"speech", "comfy"} {
				adapter := &progressReclaimer{admissionLifecycleAdapter: newAdmissionLifecycleAdapter(name)}
				m.RegisterAdapter(adapter)
				peer := target
				peer.ID = "node-" + name
				peer.Adapter = name
				peer.Models = []string{name + "-model"}
				peer.ResidentModels = peer.Models
				peer.SupportsModelLifecycle = false
				peer.SupportsAcceleratorReclaim = true
				peer.RuntimeProtocol = managedComfyProtocol
				m.RegisterTarget(peer)
				if queued {
					createEventWaiter(t, b, "queued-"+name, name, name+"-model")
				}
			}
			if queued {
				createEventWaiter(t, b, "queued-old", target.Adapter, "old")
			}
			waiter := createEventWaiter(t, b, "next", target.Adapter, "next")
			if err := m.progressReclaim(ctx, target, waiter); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"speech", "comfy"} {
				m.mu.RLock()
				a := m.adapters[name].(*progressReclaimer)
				m.mu.RUnlock()
				want := 1
				if queued {
					want = 0
				}
				if a.calls != want {
					t.Fatalf("%s reclaim calls=%d want %d", name, a.calls, want)
				}
			}
			row, _ := b.GetModelResidency(ctx, target.ID, "old")
			if (row.ObservedTier == domain.ResidencyHotVRAM) != queued {
				t.Fatalf("llama resident protection queued=%t tier=%s", queued, row.ObservedTier)
			}
		})
	}
}

func TestProgressRecoveryAlertWaitsForDerivedRateLimit(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Millisecond, time.Millisecond)
	now := time.Now()
	key := progressKey(target.Adapter, "old")
	m.progress.entries = map[string]*progressEntry{key: {ProgressStatus: ProgressStatus{Adapter: target.Adapter, Model: "old", Step: 2, SafeMode: true, Bound: bound, Since: now}}}
	original := http.DefaultClient
	defer func() { http.DefaultClient = original }()
	received := make(chan time.Time, 2)
	severities := make(chan string, 2)
	http.DefaultClient = &http.Client{Transport: progressTransport(func(r *http.Request) (*http.Response, error) {
		var body struct{ Severity string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		received <- time.Now()
		severities <- body.Severity
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(""))}, nil
	})}
	m.ConfigureProgress("http://alerts.invalid/topic", nil, nil)
	status := m.ProgressStatus()[0]
	m.progressEvent(context.Background(), status, "escalation", now)
	m.progressEvent(context.Background(), status, "recovery", now)
	m.asyncWG.Wait()
	first, second := <-received, <-received
	if second.Before(now.Add(bound)) {
		t.Fatalf("alerts bypassed derived bound: %s < %s", second.Sub(first), bound)
	}
	if <-severities != "warning" || <-severities != "info" {
		t.Fatal("recovery notification lost or reordered")
	}
}
func TestProgressStaleLastResortCannotExitAfterRecovery(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	progressMeasuredFixture(t, m, b, target, "old", time.Second, time.Second)
	createEventWaiter(t, b, "wait", target.Adapter, "old")
	now := time.Now()
	progressTick(m, now)
	entry := m.progress.entries[progressKey(target.Adapter, "old")]
	entry.Step = 5
	entry.State = "escalating"
	exits := 0
	m.ConfigureProgress("", nil, func(int) { exits++ })
	w, _ := b.GetWorkload(context.Background(), "wait")
	started := time.Now()
	w.Status = domain.WorkloadRunning
	w.StartedAt = &started
	if _, err := m.replaceWorkloadCAS(context.Background(), w, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	m.progressAction(context.Background(), progressKey(target.Adapter, "old"), entry.ProgressStatus, []Target{target}, w)
	m.asyncWG.Wait()
	if exits != 0 {
		t.Fatal("stale last resort restarted a recovered core")
	}
}

func TestProgressModelAndAdapterIsolation(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	spare := target
	spare.ID = "node-spare"
	spare.AcceleratorID = "node-gpu1"
	spare.Models = []string{"next"}
	spare.ResidentModels = nil
	m.RegisterTarget(spare)
	bound := progressMeasuredFixture(t, m, b, spare, "next", 2*time.Second, time.Second)
	createEventWaiter(t, b, "waiting-next", target.Adapter, "next")
	for _, entry := range []struct{ id, adapter, model string }{{"running-old", target.Adapter, "old"}, {"running-speech", "speech", "next"}} {
		payload, _ := json.Marshal(map[string]string{"model": entry.model})
		_, _, err := b.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: entry.id, Adapter: entry.adapter, Payload: payload}, Status: domain.WorkloadRunning, Plan: &domain.ExecutionPlan{TargetID: target.ID}})
		if err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	progressTick(m, now)
	progressTick(m, now.Add(bound))
	progressTick(m, m.progress.entries[progressKey(target.Adapter, "next")].lastStep.Add(bound))
	if !m.progressSafe(target.Adapter, "next") {
		t.Fatal("unrelated model/adapter progress suppressed the idle spare's watchdog")
	}
	if m.progressSafe(target.Adapter, "old") || m.progressSafe("speech", "next") {
		t.Fatal("safe mode escaped the blocked model/adapter")
	}
}

func TestProgressShortCompletionBetweenSamplesStopsEscalation(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Second, time.Second)
	createEventWaiter(t, b, "waiting", target.Adapter, "old")
	progressTick(m, time.Now())
	e := m.progress.entries[progressKey(target.Adapter, "old")]
	e.Step = 5
	e.lastStep = time.Now()
	now := time.Now()
	_, _, err := b.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: "quick-completion", Adapter: target.Adapter, Payload: json.RawMessage("{\"model\":\"old\"}")}, Status: domain.WorkloadSucceeded, StartedAt: &now, FinishedAt: &now, CreatedAt: now, UpdatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	e.Bound = bound
	if m.progressStillBlocked(context.Background(), e.ProgressStatus) {
		t.Fatal("short completed execution was missed by destructive escalation")
	}
}
func TestProgressExistingQueueAgeRequiresFreshObservation(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Second, time.Second)
	w := createEventWaiter(t, b, "old-queue", target.Adapter, "old")
	w.CreatedAt = time.Now().Add(-2 * bound)
	if _, err := m.replaceWorkloadCAS(context.Background(), w, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	progressTick(m, now)
	if status := m.ProgressStatus()[0]; status.Step != 0 {
		t.Fatalf("fresh controller inherited old queue age: %+v", status)
	}
	progressTick(m, now.Add(bound))
	if status := m.ProgressStatus()[0]; status.Step != 1 {
		t.Fatalf("observed bound did not advance: %+v", status)
	}
}

func TestProgressComfyWeightsHaveIndependentClocksAndSafeMode(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	comfy := Target{ID: "comfy-spare", NodeID: target.NodeID, Adapter: "comfy", AcceleratorID: "node-gpu1", Models: []string{"a.safetensors"}, Enabled: true, Slots: 1}
	m.RegisterTarget(comfy)
	bound := progressMeasuredFixture(t, m, b, comfy, "a.safetensors", time.Second, time.Second)
	makeWorkflow := func(model string) json.RawMessage {
		body, _ := json.Marshal(map[string]any{"prompt": map[string]any{"1": map[string]any{"class_type": "CheckpointLoaderSimple", "inputs": map[string]any{"ckpt_name": model}}, "2": map[string]any{"class_type": "CLIPTextEncode", "inputs": map[string]any{"text": "PRIVATE_WORKFLOW_PROMPT"}}}})
		return body
	}
	now := time.Now()
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "comfy-a", Adapter: "comfy", Payload: makeWorkflow("a.safetensors"), QueuePolicy: domain.QueueWait}, Status: domain.WorkloadWaiting, CreatedAt: now, UpdatedAt: now}
	if _, _, err := b.CreateWorkload(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	other := &domain.Workload{Request: domain.WorkloadRequest{ID: "comfy-b", Adapter: "comfy", Payload: makeWorkflow("b.safetensors")}, Status: domain.WorkloadRunning, Plan: &domain.ExecutionPlan{TargetID: target.ID}, CreatedAt: now, UpdatedAt: now}
	if _, _, err := b.CreateWorkload(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	progressTick(m, now)
	progressTick(m, now.Add(bound))
	progressTick(m, m.progress.entries[progressKey("comfy", "a.safetensors")].lastStep.Add(bound))
	if status := m.ProgressStatus(); len(status) != 1 || status[0].Model != "a.safetensors" || !status[0].SafeMode {
		t.Fatalf("Comfy clocks conflated: %+v", status)
	}
	if !m.progressWorkloadSafe(w) || m.progressWorkloadSafe(other) {
		t.Fatal("Comfy safe mode affected an unrelated workflow")
	}
}

func TestProgressRefreshCoversOtherConnectedNodesWithoutSerialBlocking(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	ctx := context.Background()
	_, err := b.UpsertNode(ctx, &domain.Node{ID: "other-node", Observed: domain.Observed{Connectivity: domain.ConnectivityConnected, Ready: true}, Accelerators: []domain.Accelerator{{ID: "other-node-gpu0", VRAMTotalMB: 16000, VRAMFreeMB: 16000}}})
	if err != nil {
		t.Fatal(err)
	}
	peer := Target{ID: "other-node-runtime", NodeID: "other-node", Adapter: target.Adapter, AcceleratorID: "other-node-gpu0", Models: []string{"unrelated"}, Enabled: true, Slots: 1}
	m.RegisterTarget(peer)
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Second, time.Second)
	createEventWaiter(t, b, "waiting", target.Adapter, "old")
	otherQueried := make(chan struct{})
	m.ConfigureProgress("", func(ctx context.Context, node string, _ time.Duration) error {
		if node == "other-node" {
			close(otherQueried)
			return nil
		}
		select {
		case <-otherQueried:
			return nil
		case <-ctx.Done():
			t.Error("one node blocked authoritative refresh of another")
			return ctx.Err()
		}
	}, nil)
	now := time.Now()
	progressTick(m, now)
	progressTick(m, now.Add(bound))
	select {
	case <-otherQueried:
	default:
		t.Fatal("other connected node was not refreshed")
	}
}

func TestProgressSafeModeMissingOrStaleFootprintUsesExclusiveNodeLoad(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(map[bool]string{false: "missing", true: "stale"}[stale], func(t *testing.T) {
			m, b, target := eventTestManager(t)
			defer m.Close()
			ctx := context.Background()
			m.ReconcileNodeTargets(target.NodeID, map[string]struct{}{})
			target.ID = "node-unmeasured"
			target.Models = []string{"next"}
			target.ResidentModels = nil
			target.StandaloneVRAMVerified = false
			target.StandaloneVRAMMB = 0
			m.RegisterTarget(target)
			target = m.targetByID(target.ID)
			if stale {
				if _, err := b.UpsertModelCapacity(ctx, &store.ModelCapacity{TargetID: target.ID, Model: "next", ModelBytes: 1 << 40, Verified: false}); err != nil {
					t.Fatal(err)
				}
			}
			waiter := createEventWaiter(t, b, "unmeasured-job", target.Adapter, "next")
			m.progress.safe.Store(progressKey(target.Adapter, "next"), true)
			calls := 0
			m.SetNodeControl(func(ctx context.Context, _ string, command string, args map[string]any, key string) (map[string]any, error) {
				if command == "load_model" {
					// Exercise the same final guard used by API signed-command dispatch,
					// after admission has acquired its exclusive reservation.
					if err := m.ValidateModelLoadCommandCards(ctx, target.ID, "next", key); err != nil {
						return nil, err
					}
					calls++
				}
				return eventCommandResult(args), nil
			})
			m.reconcile(ctx)
			got, _ := b.GetWorkload(ctx, waiter.Request.ID)
			if calls != 1 || got.StartedAt == nil {
				t.Fatalf("safe mode invented a measurement/own-reservation block: calls=%d decision=%+v", calls, got.Decision)
			}
		})
	}
}
func TestProgressQueuedLoadReservationDoesNotHideIdleCapacity(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Second, time.Second)
	w := createEventWaiter(t, b, "loading", target.Adapter, "old")
	m.placementMu.Lock()
	m.targetActive[target.ID] = 1
	m.activePlacements[w.Request.ID] = activePlacement{workloadID: w.Request.ID, targetID: target.ID, model: "old", acceleratorID: target.AcceleratorID}
	m.placementMu.Unlock()
	now := time.Now()
	progressTick(m, now)
	progressTick(m, now.Add(bound))
	if m.ProgressStatus()[0].Step != 1 {
		t.Fatal("a queued load reservation hid a stalled idle card")
	}
}
