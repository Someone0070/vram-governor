package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestDispatchActorCompletionRefillsWithinEventAndEnforcesBudget(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	admitted := make(chan []string, 8)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{Enabled: true, EngineQueueFactor: 1}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, func(ids []string) { admitted <- ids })
	defer a.close()
	waiting := make([]JobArrived, 0, 6)
	for i := 0; i < 6; i++ {
		waiting = append(waiting, JobArrived{ID: string(rune('a' + i)), Model: "gemma"})
	}
	a.send(DispatchRebuild{Resident: "gemma", Waiting: waiting})
	a.send(MetricsSample{At: clock.read(), Model: "gemma", Slots: 2})
	first := receiveDispatch(t, admitted)
	if len(first) != 4 {
		t.Fatalf("first dispatch count=%d, want budget 4: %v", len(first), first)
	}
	a.send(JobCompleted{ID: first[0]})
	next := receiveDispatch(t, admitted)
	if len(next) != 1 || next[0] != "e" {
		t.Fatalf("completion did not refill next waiter immediately: %v", next)
	}
}

func TestDispatchActorQuarantineStopsFeedingAndWakesWaiters(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	admitted := make(chan []string, 4)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, func(ids []string) { admitted <- ids })
	defer a.close()
	a.send(DispatchRouteQuarantined{Quarantined: true})
	a.send(DispatchRebuild{Resident: "model", Waiting: []JobArrived{{ID: "waiter", Model: "model"}}})
	a.send(MetricsSample{At: clock.read(), Model: "model", Slots: 1})
	barrierDispatch(t, a)
	select {
	case got := <-admitted:
		t.Fatalf("quarantined route fed waiters: %v", got)
	default:
	}
	a.send(DispatchRouteQuarantined{Quarantined: false})
	got := receiveDispatch(t, admitted)
	if len(got) != 1 || got[0] != "waiter" {
		t.Fatalf("clearing quarantine did not wake waiter: %v", got)
	}
}

func TestDispatchTransitionQuarantineBoundAndOperatorClear(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	now := time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)
	transition := &domain.ResidencyTransition{ID: "transition-stuck", IdempotencyKey: "key", TargetID: "route-a", Model: "model", Status: domain.ResidencyTransitionRunning, CreatedAt: now}
	if _, created, err := backing.CreateResidencyTransition(ctx, transition); err != nil || !created {
		t.Fatalf("create unresolved transition: created=%v err=%v", created, err)
	}
	m := NewManager(nil, backing, time.Minute)
	clock := &fakeDispatchClock{now: now}
	m.SetDispatchClock(clock.read)
	m.mu.Lock()
	m.targets["route-a"] = Target{ID: "route-a", Models: []string{"model"}}
	m.mu.Unlock()
	m.ensureDispatchActor(Target{ID: "route-a"})
	defer m.stopDispatchActors()
	m.startDispatchTransitionReconcile("route-a", "model")
	for i := 0; i < dispatchReconcileLimit; i++ {
		clock.advance(dispatchReconcileEvery)
		m.reconcileDispatchRouteQuarantines()
	}
	m.mu.RLock()
	state := m.dispatchRouteQuarantines["route-a\x00model"]
	m.mu.RUnlock()
	if state.attempts != dispatchReconcileLimit || state.blocker == "" || !strings.Contains(state.blocker, "route quarantined: transition transition-stuck unresolved since "+now.Format(time.RFC3339)) {
		t.Fatalf("route did not quarantine at bound: %+v", state)
	}
	if !m.ClearDispatchRouteQuarantine("route-a", "model") {
		t.Fatal("explicit clear did not find quarantine")
	}
	m.mu.RLock()
	_, exists := m.dispatchRouteQuarantines["route-a\x00model"]
	m.mu.RUnlock()
	if exists {
		t.Fatal("operator clear retained quarantine")
	}
}

func TestDispatchActorStaleMetricsFreezeGrowthAndCancellationReturnsBudget(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	admitted := make(chan []string, 8)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{EngineQueueFactor: 1, MetricsStaleAfter: 1500 * time.Millisecond}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, func(ids []string) { admitted <- ids })
	defer a.close()
	a.send(DispatchRebuild{Resident: "qwen", Waiting: []JobArrived{{ID: "running", Model: "qwen"}, {ID: "second", Model: "qwen"}, {ID: "third", Model: "qwen"}}})
	a.send(MetricsSample{At: clock.read(), Model: "qwen", Slots: 1})
	if got := receiveDispatch(t, admitted); len(got) != 2 {
		t.Fatalf("budget=%d, want slots + Q*slots = 2", len(got))
	}
	a.send(JobLeaseGranted{ID: "running"})
	clock.advance(2 * time.Second)
	a.send(JobArrived{ID: "stale-waiter", Model: "qwen"})
	barrierDispatch(t, a)
	select {
	case got := <-admitted:
		t.Fatalf("stale sample allowed growth: %v", got)
	default:
	}
}

func TestDispatchActorCancellationReturnsBudget(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	admitted := make(chan []string, 8)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, func(ids []string) { admitted <- ids })
	defer a.close()
	a.send(DispatchRebuild{Resident: "m", Waiting: []JobArrived{{ID: "cancel", Model: "m"}, {ID: "next", Model: "m"}, {ID: "third", Model: "m"}}})
	a.send(MetricsSample{At: clock.read(), Model: "m", Slots: 1})
	if got := receiveDispatch(t, admitted); len(got) != 2 {
		t.Fatalf("initial budget=%d, want 2", len(got))
	}
	a.send(JobCancelled{ID: "cancel"})
	got := receiveDispatch(t, admitted)
	if len(got) != 1 || got[0] != "third" {
		t.Fatalf("cancellation did not return budget: %v", got)
	}
}

func TestDispatchActorRebuildRestoresResidentQueueAndLeaseState(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	admitted := make(chan []string, 8)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, func(ids []string) { admitted <- ids })
	defer a.close()
	a.send(DispatchRebuild{Resident: "llama", Waiting: []JobArrived{{ID: "queued", Model: "llama"}}, InFlight: []JobArrived{{ID: "leased", Model: "llama"}}})
	a.send(MetricsSample{At: clock.read(), Model: "llama", Slots: 1})
	got := receiveDispatch(t, admitted)
	if len(got) != 1 || got[0] != "queued" {
		t.Fatalf("rebuild did not restore queue and lease: %v", got)
	}
}

func TestDispatchRouteAdmissionBypassIsOptInAndActorOwnsWholeAllowlistedRoute(t *testing.T) {
	backing := store.NewMemoryStore()
	target := Target{ID: "route-a", Adapter: "llamacpp", AcceleratorID: "gpu-a", ResidentModels: []string{"resident"}}
	routes := []Target{target, {ID: "route-b", Adapter: "llamacpp", AcceleratorID: "gpu-b", ResidentModels: []string{"resident"}}}

	legacy := NewManager(nil, backing, time.Minute)
	if got := legacy.dispatchAdmissionTargets(append([]Target(nil), routes...), "resident", ""); len(got) != 2 {
		t.Fatalf("flag-off path removed legacy routes: %v", got)
	}

	enabled := NewManager(nil, backing, time.Minute)
	enabled.SetDispatchActorV1(DispatchActorConfig{Enabled: true, Routes: []string{"route-a"}})
	enabled.ensureDispatchActor(target)
	defer enabled.stopDispatchActors()
	if got := enabled.dispatchAdmissionTargets(append([]Target(nil), routes...), "resident", ""); len(got) != 1 || got[0].ID != "route-b" {
		t.Fatalf("resident actor route bypass mismatch: %+v", got)
	}
	if got := enabled.dispatchAdmissionTargets(append([]Target(nil), routes...), "other-model", ""); len(got) != 1 || got[0].ID != "route-b" {
		t.Fatalf("nonresident request bypassed actor ownership on enabled route: %+v", got)
	}
	if got := enabled.dispatchAdmissionTargets(append([]Target(nil), routes...), "resident", "route-a"); len(got) != 1 || got[0].ID != "route-a" {
		t.Fatalf("actor admission was not restricted to its route: %+v", got)
	}
}

func TestDispatchActorLeaseWindowIsForcedAndAllowlisted(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(nil, backing, time.Minute)
	forced := context.WithValue(context.Background(), dispatchTargetContextKey{}, "route-a")
	if got := m.dispatchLeaseLimit(forced, "route-a", 2); got != 2 {
		t.Fatalf("flag-off forced path changed legacy cap: %d", got)
	}
	m.SetDispatchActorV1(DispatchActorConfig{Enabled: true, Routes: []string{"route-a"}, EngineQueueFactor: 1})
	if got := m.dispatchLeaseLimit(context.Background(), "route-a", 2); got != 2 {
		t.Fatalf("unforced reconciliation got actor queue leases: %d", got)
	}
	if got := m.dispatchLeaseLimit(forced, "route-b", 2); got != 2 {
		t.Fatalf("non-allowlisted target got actor queue leases: %d", got)
	}
	if got := m.dispatchLeaseLimit(forced, "route-a", 2); got != 4 {
		t.Fatalf("actor route lease window=%d, want 2 slots plus 2 queued", got)
	}
}

func TestDispatchActorRebuildsFromMemoryStoreAndActiveLease(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	now := time.Now().UTC()
	makeRow := func(id string, status domain.WorkloadStatus, target string, admitted bool) *domain.Workload {
		row := &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: "owner", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"resident"}`)}, Status: status, CreatedAt: now, UpdatedAt: now}
		if target != "" {
			row.Plan = &domain.ExecutionPlan{TargetID: target, Model: "resident", AcceleratorID: "gpu-a"}
			row.Decision = domain.AdmissionDecision{Admitted: admitted, TargetID: target, AcceleratorID: "gpu-a"}
		}
		return row
	}
	active := makeRow("active", domain.WorkloadRunning, "route-a", true)
	queuedA := makeRow("queued-a", domain.WorkloadQueued, "", false)
	queuedB := makeRow("queued-b", domain.WorkloadQueued, "", false)
	// equal enqueue times left FIFO order to the store's listing order (flaky)
	queuedB.CreatedAt = now.Add(time.Second)
	for _, row := range []*domain.Workload{active, queuedA, queuedB} {
		if _, _, err := backing.CreateWorkload(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := backing.AcquireAcceleratorLease(ctx, "gpu-a", "active", time.Minute); err != nil {
		t.Fatal(err)
	}
	m := NewManager(nil, backing, time.Minute)
	m.SetDispatchActorV1(DispatchActorConfig{Enabled: true, Routes: []string{"route-a"}, EngineQueueFactor: 1})
	target := Target{ID: "route-a", Adapter: "llamacpp", AcceleratorID: "gpu-a", ResidentModels: []string{"resident"}}
	m.mu.Lock()
	m.targets[target.ID] = target
	m.mu.Unlock()
	m.ensureDispatchActor(target)
	defer m.stopDispatchActors()
	got := make(chan []string, 4)
	m.mu.RLock()
	actor := m.dispatchActors[target.ID]
	m.mu.RUnlock()
	actor.onAdmit = func(ids []string) { got <- ids }
	rows, err := backing.ListControllerWorkloads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m.syncDispatchActor(ctx, target.ID, rows)
	actor.send(MetricsSample{At: now, Model: "resident", Slots: 1}) // fake /slots source: one engine slot
	select {
	case ids := <-got:
		if len(ids) != 1 || ids[0] != "queued-a" {
			t.Fatalf("active lease was not included in rebuilt in-flight budget: %v", ids)
		}
	case <-time.After(time.Second):
		t.Fatal("actor did not dispatch rebuilt resident queue")
	}
}

func TestDispatchActorCommitsAgeBoundSwitchAfterDrainAndFeedsBatch(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	admitted := make(chan []string, 8)
	switched := make(chan [2]string, 4)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{EngineQueueFactor: 1, MaxWaitSeconds: 120}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, func(ids []string) { admitted <- ids })
	a.onSwitch = func(model, id string, _ uint64) { switched <- [2]string{model, id} }
	defer a.close()
	a.send(DispatchRebuild{Resident: "qwen", Waiting: []JobArrived{{ID: "resident-1", Model: "qwen"}}})
	a.send(MetricsSample{At: clock.read(), Model: "qwen", Slots: 1})
	first := receiveDispatch(t, admitted)
	if len(first) != 1 || first[0] != "resident-1" {
		t.Fatalf("resident feed=%v, want resident-1", first)
	}
	challengers := make([]JobArrived, 50)
	for i := range challengers {
		challengers[i] = JobArrived{ID: fmt.Sprintf("gemma-%02d", i+1), Model: "gemma", EnqueuedAt: clock.read()}
	}
	for _, job := range challengers {
		a.send(job)
	}
	clock.advance(120 * time.Second)
	a.send(DispatchTimer{At: clock.read()})
	barrierDispatch(t, a)
	select {
	case got := <-admitted:
		t.Fatalf("resident model admitted after challenger reached age bound: %v", got)
	default:
	}
	a.send(JobCompleted{ID: "resident-1"})
	select {
	case got := <-switched:
		if got != [2]string{"gemma", "gemma-01"} {
			t.Fatalf("switch selected %v, want oldest gemma job", got)
		}
	case <-time.After(time.Second):
		t.Fatal("switch did not begin after the resident drained")
	}
	barrierDispatch(t, a)
	select {
	case got := <-switched:
		t.Fatalf("switch was issued more than once before completion: %v", got)
	default:
	}
	a.send(DispatchSwitchDone{Model: "gemma", OK: true})
	got := receiveDispatch(t, admitted)
	if len(got) != 2 || got[0] != "gemma-01" || got[1] != "gemma-02" {
		t.Fatalf("challenger batch after switch=%v, want first two gemma jobs", got)
	}
}

func TestDispatchActorSwitchEconomicsAvoidsSingleJobAndSwitchesBatch(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{MaxWaitSeconds: 120, SwitchCostSeconds: 10}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, nil)
	defer a.close()
	got := make(chan [2]string, 2)
	a.onSwitch = func(model, id string, _ uint64) { got <- [2]string{model, id} }
	a.send(DispatchRebuild{Resident: "qwen", Waiting: []JobArrived{{ID: "challenger-01", Model: "gemma"}}})
	a.send(MetricsSample{At: clock.read(), Model: "qwen", Slots: 1})
	barrierDispatch(t, a)
	select {
	case v := <-got:
		t.Fatalf("single challenger switched economically: %v", v)
	default:
	}
	for i := 2; i <= 50; i++ {
		a.send(JobArrived{ID: fmt.Sprintf("challenger-%02d", i), Model: "gemma"})
	}
	select {
	case v := <-got:
		if v != [2]string{"gemma", "challenger-01"} {
			t.Fatalf("economic winner=%v", v)
		}
	case <-time.After(time.Second):
		t.Fatal("economic batch did not commit a switch")
	}
}

func TestDispatchActorIgnoresLateGenerationAndAppliesExponentialBackoff(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	switched := make(chan uint64, 4)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{MaxWaitSeconds: 1}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, nil)
	a.onSwitch = func(_, _ string, generation uint64) { switched <- generation }
	defer a.close()
	a.send(DispatchRebuild{Resident: "resident", Waiting: []JobArrived{{ID: "challenger", Model: "model"}}})
	barrierDispatch(t, a)
	clock.advance(time.Second)
	a.send(DispatchTimer{At: clock.read()})
	generation := receiveGeneration(t, switched)
	a.send(DispatchSwitchDone{Model: "model", OK: true, Generation: generation + 1})
	barrierDispatch(t, a)
	select {
	case <-switched:
		t.Fatal("late callback caused a second switch")
	default:
	}
	a.send(DispatchSwitchDone{Model: "model", OK: false, Generation: generation, Err: "out of memory"})
	barrierDispatch(t, a)
	clock.advance(35 * time.Second)
	a.send(DispatchTimer{At: clock.read()})
	if got := receiveGeneration(t, switched); got <= generation {
		t.Fatalf("retry reused generation %d after %d", got, generation)
	}
	if got := dispatchFailureBackoff("route-a", "model", 1); got < 27*time.Second || got > 33*time.Second {
		t.Fatalf("first backoff=%s, want jittered 30s", got)
	}
	if got := dispatchFailureBackoff("route-a", "model", 2); got < 54*time.Second || got > 66*time.Second {
		t.Fatalf("second backoff=%s, want jittered 60s", got)
	}
	if got := dispatchFailureBackoff("route-a", "model", 99); got > 15*time.Minute {
		t.Fatalf("backoff exceeded cap: %s", got)
	}
}

func TestDispatchActorRebuildRestoresUnfitBackoff(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	switched := make(chan uint64, 2)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{MaxWaitSeconds: 1}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, nil)
	a.onSwitch = func(_, _ string, generation uint64) { switched <- generation }
	defer a.close()
	a.send(DispatchRebuild{Resident: "resident", Waiting: []JobArrived{{ID: "challenger", Model: "model"}}, FailedUntil: map[string]time.Time{"model": clock.read().Add(30 * time.Second)}, FailedReason: map[string]string{"model": "out of memory"}, FailureCount: map[string]int{"model": 1}})
	clock.advance(2 * time.Second)
	a.send(DispatchTimer{At: clock.read()})
	barrierDispatch(t, a)
	select {
	case <-switched:
		t.Fatal("rebuild retried a model before persisted backoff elapsed")
	default:
	}
	clock.advance(29 * time.Second)
	a.send(DispatchTimer{At: clock.read()})
	if receiveGeneration(t, switched) == 0 {
		t.Fatal("actor did not retry once persisted backoff elapsed")
	}
}

func TestDispatchLoadFailurePersistsFingerprintScopedBackoff(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	target := Target{ID: "route-a", Adapter: "llamacpp", AcceleratorID: "gpu-a", RuntimeIdentity: "runtime-a", ModelFingerprint: "model-rev-1"}
	m := NewManager(nil, backing, time.Minute)
	m.mu.Lock()
	m.targets[target.ID] = target
	m.mu.Unlock()
	if _, err := backing.UpsertModelResidency(ctx, &domain.ModelResidency{TargetID: target.ID, Model: "model", TargetGeneration: 1, ExecutionFingerprint: targetExecutionFingerprint(target), DesiredTier: domain.ResidencyHotVRAM, ObservedTier: domain.ResidencyColdDisk, Policy: domain.ResidencyAuto, UpdatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	retryAt := time.Now().UTC().Add(time.Minute)
	m.persistDispatchUnfit(target.ID, "model", retryAt, "out of memory")
	stored, err := backing.GetModelResidency(ctx, target.ID, "model")
	if err != nil {
		t.Fatal(err)
	}
	if stored.DispatchUnfitUntil == nil || !stored.DispatchUnfitUntil.Equal(retryAt) || stored.DispatchUnfitFingerprint != targetExecutionFingerprint(target) || stored.DispatchUnfitCount != 1 || stored.DispatchUnfitError != "out of memory" {
		t.Fatalf("durable unfit state mismatch: %+v", stored)
	}
	// A replacement manager reads the same row, so the retry fence survives
	// controller memory being discarded.
	restarted := NewManager(nil, backing, time.Minute)
	restarted.mu.Lock()
	restarted.targets[target.ID] = target
	restarted.mu.Unlock()
	reloaded, err := backing.GetModelResidency(ctx, target.ID, "model")
	if err != nil || reloaded.DispatchUnfitUntil == nil || !reloaded.DispatchUnfitUntil.Equal(retryAt) {
		t.Fatalf("restart lost unfit state: row=%+v err=%v", reloaded, err)
	}
	target.ModelFingerprint = "model-rev-2"
	restarted.mu.Lock()
	restarted.targets[target.ID] = target
	restarted.mu.Unlock()
	restarted.clearDispatchLoadFailure(target.ID, "model")
	reloaded, err = backing.GetModelResidency(ctx, target.ID, "model")
	if err != nil || reloaded.DispatchUnfitUntil != nil || reloaded.DispatchUnfitFingerprint != "" {
		t.Fatalf("fingerprint change did not clear unfit state: row=%+v err=%v", reloaded, err)
	}
}

func receiveGeneration(t *testing.T, ch <-chan uint64) uint64 {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for switch generation")
		return 0
	}
}

type fakeDispatchClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeDispatchClock) read() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *fakeDispatchClock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func receiveDispatch(t *testing.T, ch <-chan []string) []string {
	t.Helper()
	select {
	case got := <-ch:
		return got
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for actor dispatch")
		return nil
	}
}

func barrierDispatch(t *testing.T, a *acceleratorDispatcher) {
	t.Helper()
	done := make(chan struct{})
	if !a.send(dispatchBarrier{done: done}) {
		t.Fatal("actor closed")
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("actor barrier timed out")
	}
}

func TestDispatchActorWildcardCoversEveryRouterRouteButNotInstances(t *testing.T) {
	m := NewManager(nil, store.NewMemoryStore(), time.Minute)
	m.SetDispatchActorV1(DispatchActorConfig{Enabled: true, Routes: []string{"*"}, EngineQueueFactor: 1})
	defer m.stopDispatchActors()
	for _, target := range []Target{
		{ID: "cmp170-node-cmp170-llm-gpu4", Adapter: "llamacpp"},
		{ID: "780m-node-qwen-8095", Adapter: "llamacpp"},
		{ID: "cmp170-node-inst-abc-24", Adapter: "llamacpp"},
		{ID: "cmp170-speech", Adapter: "speech"},
		{ID: "cmp170-comfy-ui", Adapter: "comfy"},
	} {
		m.mu.Lock()
		m.targets[target.ID] = target
		m.mu.Unlock()
		m.ensureDispatchActor(target)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	for id, want := range map[string]bool{
		"cmp170-node-cmp170-llm-gpu4": true, "780m-node-qwen-8095": true,
		"cmp170-node-inst-abc-24": false, "cmp170-speech": false, "cmp170-comfy-ui": false,
	} {
		if got := m.dispatchActors[id] != nil; got != want {
			t.Errorf("%s: actor=%v, want %v", id, got, want)
		}
	}
}
