package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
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

func TestDispatchActorRecoveryEndToEndAcrossRestart(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	_, err := backing.UpsertNode(ctx, &domain.Node{ID: "node-dispatch", SchedulingState: domain.SchedulingEnabled, Desired: domain.Desired{SchedulingEnabled: true}, Observed: domain.Observed{Connectivity: domain.ConnectivityConnected, Ready: true}, Accelerators: []domain.Accelerator{{ID: "node-dispatch-gpu0", VRAMTotalMB: 16_000, VRAMFreeMB: 16_000}}})
	if err != nil {
		t.Fatal(err)
	}
	target := Target{ID: "node-dispatch-ollama", NodeID: "node-dispatch", Adapter: "llamacpp", AcceleratorID: "node-dispatch-gpu0", Models: []string{"resident", "challenger"}, RuntimeIdentity: "node-dispatch-ollama|llamacpp||runtime-v1|", CapabilityVersion: "runtime-v1", CapabilityRevision: domain.CapabilityContractVersion, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsModelLifecycle: true, MaxAcceleratorsPerWorkload: 1}, SupportsModelLifecycle: true, Enabled: true}
	if _, err := backing.UpsertModelResidency(ctx, &domain.ModelResidency{TargetID: target.ID, Model: "challenger", AcceleratorID: target.AcceleratorID, DesiredTier: domain.ResidencyColdDisk, ObservedTier: domain.ResidencyColdDisk, Policy: domain.ResidencyAuto, UpdatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	uncertain := true
	queryLoaded := false
	var loadAttempts, successfulLoads int
	var loadKeys []string
	control := func(_ context.Context, _ string, command string, args map[string]any, key string) (map[string]any, error) {
		mu.Lock()
		defer mu.Unlock()
		if command == "load_model" {
			loadAttempts++
			loadKeys = append(loadKeys, key+"/"+fmt.Sprint(args["model"]))
			if uncertain {
				return nil, errors.New("unresolved node command")
			}
			successfulLoads++
			return map[string]any{"target_id": target.ID, "model": "challenger", "runtime_identity": target.RuntimeIdentity, "fencing_token": args["fencing_token"], "tier": "hot_vram", "resident": true, "warm_ram": false}, nil
		}
		if command == "query_model_state" {
			if queryLoaded {
				return map[string]any{"target_id": target.ID, "model": "challenger", "runtime_identity": target.RuntimeIdentity, "fencing_token": args["expected_fence"], "observed_after_fence": args["observed_after_fence"], "tier": "hot_vram", "resident": true, "warm_ram": false, "changed": false}, nil
			}
			return nil, errors.New("unresolved observation")
		}
		return nil, fmt.Errorf("unexpected command %s (%s)", command, key)
	}

	first := NewManager(quietLogger(), backing, time.Second)
	first.SetNodeStore(backing)
	first.SetGPUPerformanceControl(nil)
	first.SetResidencyOptions(ResidencyOptions{Enabled: true, DefaultMinResidency: 0, TransitionTimeout: 50 * time.Millisecond})
	first.RegisterTarget(target)
	first.SetNodeControl(control)
	first.mu.RLock()
	lifecycle := first.controllerResidency
	first.mu.RUnlock()
	if lifecycle == nil {
		t.Fatal("controller lifecycle adapter was not installed")
	}
	transition, err := first.transitionModel(ctx, lifecycle, first.targetByID(target.ID), "challenger", domain.ResidencyHotVRAM, "workload_demand", "owner", "queued-job", "queued-job-load-key", nil)
	if err == nil || transition == nil || transition.Status != domain.ResidencyTransitionRunning {
		t.Fatalf("uncertain load did not stay running: transition=%+v err=%v", transition, err)
	}
	if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "queued-job", OwnerID: "owner", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"challenger"}`)}, Status: domain.WorkloadQueued, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	first.stopDispatchActors()

	// Rebuild the controller over the same durable store while the node command
	// and its residency transition are still uncertain.
	restarted := NewManager(quietLogger(), backing, time.Second)
	restarted.SetNodeStore(backing)
	restarted.SetGPUPerformanceControl(nil)
	restarted.SetResidencyOptions(ResidencyOptions{Enabled: true, DefaultMinResidency: 0, TransitionTimeout: 50 * time.Millisecond})
	restarted.RegisterTarget(target)
	restarted.SetNodeControl(control)
	restarted.SetDispatchActorV1(DispatchActorConfig{Enabled: true, Routes: []string{target.ID}, EngineQueueFactor: 1})
	defer restarted.stopDispatchActors()
	restarted.initializeResidencyRecovery(ctx)
	if got, err := backing.GetResidencyTransition(ctx, transition.ID); err != nil || got.Status != domain.ResidencyTransitionRunning {
		t.Fatalf("restart lost pending transition: row=%+v err=%v", got, err)
	} else if !restarted.dispatchActorOwnsDemandLoad(got) {
		t.Fatalf("actor route did not claim demand transition: row=%+v target=%+v", got, restarted.targetByID(target.ID))
	}
	mu.Lock()
	initialLoads := loadAttempts
	mu.Unlock()
	restarted.recoverResidencyTransitionRows(ctx, target.ID, []*domain.ResidencyTransition{transition})
	mu.Lock()
	if loadAttempts != initialLoads {
		t.Fatalf("general recovery retried actor-managed load after restart: attempts=%d want=%d keys=%v", loadAttempts, initialLoads, loadKeys)
	}
	mu.Unlock()
	// the general pass hands the pending actor load to dispatcher recovery;
	// nothing else registers it after a restart
	restarted.mu.RLock()
	_, handed := restarted.dispatchRouteQuarantines[target.ID+"\x00challenger"]
	restarted.mu.RUnlock()
	if !handed {
		t.Fatal("general recovery skipped the actor load without registering it for dispatcher recovery")
	}

	clock := &fakeDispatchClock{now: time.Now().UTC().Add(dispatchReconcileEvery)}
	restarted.SetDispatchClock(clock.read)
	for i := 0; i < dispatchReconcileLimit; i++ {
		clock.advance(dispatchReconcileEvery)
		restarted.reconcileDispatchRouteQuarantines()
	}
	restarted.mu.RLock()
	state := restarted.dispatchRouteQuarantines[target.ID+"\x00challenger"]
	restarted.mu.RUnlock()
	if state.blocker == "" || state.attempts != dispatchReconcileLimit {
		t.Fatalf("unanswered actor reconciles did not quarantine route: %+v", state)
	}

	admitted := make(chan []string, 1)
	restarted.mu.RLock()
	actor := restarted.dispatchActors[target.ID]
	restarted.mu.RUnlock()
	actor.onAdmit = func(ids []string) { admitted <- ids }
	actor.send(DispatchRouteQuarantined{Quarantined: true})
	actor.send(DispatchRebuild{Resident: "challenger", Waiting: []JobArrived{{ID: "queued-job", Model: "challenger"}}})
	actor.send(MetricsSample{At: clock.read(), Model: "challenger", Slots: 1})
	barrierDispatch(t, actor)
	select {
	case ids := <-admitted:
		t.Fatalf("quarantined route dispatched queued job: %v", ids)
	default:
	}

	mu.Lock()
	queryLoaded = true // the router's correlated query authoritatively says loaded
	mu.Unlock()
	restarted.recoverActorManagedResidencyTransitionsForTarget(ctx, target.ID)
	mu.Lock()
	if successfulLoads != 0 {
		row, _ := backing.GetResidencyTransition(ctx, transition.ID)
		t.Fatalf("authoritative query caused %d duplicate successful loads, want none (attempts=%d transition=%+v)", successfulLoads, loadAttempts, row)
	}
	mu.Unlock()
	if got, err := backing.GetResidencyTransition(ctx, transition.ID); err != nil || got.Status != domain.ResidencyTransitionSucceeded || got.ObservedFence == 0 {
		t.Fatalf("authoritative load did not settle durable transition: row=%+v err=%v", got, err)
	}
	restarted.mu.RLock()
	_, quarantined := restarted.dispatchRouteQuarantines[target.ID+"\x00challenger"]
	restarted.mu.RUnlock()
	if quarantined {
		t.Fatal("authoritative loaded observation left route quarantined")
	}
	actor.send(MetricsSample{At: clock.read(), Model: "challenger", Slots: 1})
	barrierDispatch(t, actor)
	select {
	case ids := <-admitted:
		if len(ids) != 1 || ids[0] != "queued-job" {
			t.Fatalf("queued work resumed incorrectly: %v", ids)
		}
	case <-time.After(time.Second):
		t.Fatal("authoritative recovery did not resume queued dispatch")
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
	if len(got) != 1 || got[0] != "gemma-01" {
		t.Fatalf("challenger fallback after switch=%v, want one calibrated slot until fresh metrics", got)
	}
}

func TestDispatchActorSwitchEconomicsAvoidsSingleJobAndSwitchesBatch(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)}
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{MaxWaitSeconds: 120, SwitchCostSeconds: 10}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, nil)
	defer a.close()
	got := make(chan [2]string, 2)
	a.onSwitch = func(model, id string, _ uint64) { got <- [2]string{model, id} }
	a.send(DispatchRebuild{Resident: "qwen", Waiting: []JobArrived{{ID: "challenger-01", Model: "gemma"}}, InFlight: []JobArrived{{ID: "resident", Model: "qwen"}}})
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
	barrierDispatch(t, a)
	select {
	case v := <-got:
		t.Fatalf("economic winner switched before resident work drained: %v", v)
	default:
	}
	a.send(JobCompleted{ID: "resident"})
	select {
	case v := <-got:
		if v != [2]string{"gemma", "challenger-01"} {
			t.Fatalf("economic winner=%v", v)
		}
	case <-time.After(time.Second):
		t.Fatal("economic batch did not commit a switch")
	}
}

func TestDispatchActorIdleResidentRouteSwitchesSingleJobImmediately(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)}
	switched := make(chan [2]string, 1)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{MaxWaitSeconds: 120, SwitchCostSeconds: 30}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, nil)
	a.onSwitch = func(model, id string, _ uint64) { switched <- [2]string{model, id} }
	defer a.close()
	a.send(DispatchRebuild{Resident: "qwen", Waiting: []JobArrived{{ID: "challenger", Model: "gemma"}}})
	select {
	case got := <-switched:
		if got != [2]string{"gemma", "challenger"} {
			t.Fatalf("idle resident switch=%v", got)
		}
	case <-time.After(time.Second):
		t.Fatal("idle resident route weighed switch economics instead of loading immediately")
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
	a.send(DispatchSwitchDone{Model: "model", OK: false, LoadFailed: true, Generation: generation, Err: "out of memory"})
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

func TestDispatchActorDoesNotBackOffAdmissionRejection(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)}
	switched := make(chan uint64, 2)
	failures := make(chan string, 1)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{MaxWaitSeconds: 1}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, nil)
	a.onSwitch = func(_, _ string, generation uint64) { switched <- generation }
	a.onSwitchFailure = func(_ string, _ time.Time, reason string) { failures <- reason }
	defer a.close()
	a.send(DispatchRebuild{Resident: "resident", Waiting: []JobArrived{{ID: "challenger", Model: "model"}}})
	barrierDispatch(t, a)
	clock.advance(time.Second)
	a.send(DispatchTimer{At: clock.read()})
	first := receiveGeneration(t, switched)
	a.send(DispatchSwitchDone{Model: "model", OK: false, Generation: first, Err: "no eligible capacity"})
	second := receiveGeneration(t, switched)
	if second <= first {
		t.Fatalf("admission retry generation=%d, want greater than %d", second, first)
	}
	select {
	case reason := <-failures:
		t.Fatalf("admission rejection opened the model-load breaker: %q", reason)
	default:
	}
}

func TestDispatchActorRebuildPreservesCommittedSwitch(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 11, 13, 12, 0, 0, 0, time.UTC)}
	admitted := make(chan []string, 2)
	switched := make(chan uint64, 2)
	settled := make(chan uint64, 2)
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{}, slog.New(slog.NewTextHandler(io.Discard, nil)), clock.read, func(ids []string) { admitted <- ids })
	a.onSwitch = func(_, _ string, generation uint64) { switched <- generation }
	a.onSwitchSettled = func(generation uint64) { settled <- generation }
	defer a.close()
	waiting := []JobArrived{{ID: "cold", Model: "model", EnqueuedAt: clock.read()}}
	a.send(DispatchRebuild{Waiting: waiting})
	generation := receiveGeneration(t, switched)
	// This is the poll/onSwitch race: a poll can decide no switch is committed,
	// then enqueue its rebuild immediately before onSwitch records the commit.
	a.send(DispatchRebuild{Waiting: waiting})
	barrierDispatch(t, a)
	select {
	case duplicate := <-switched:
		t.Fatalf("rebuild discarded the committed switch and issued generation %d", duplicate)
	default:
	}
	a.send(DispatchSwitchDone{Model: "model", OK: true, Generation: generation})
	if got := receiveGeneration(t, settled); got != generation {
		t.Fatalf("settled generation=%d, want %d", got, generation)
	}
	clock.advance(time.Millisecond)
	a.send(MetricsSample{At: clock.read(), Model: "model", Slots: 1})
	got := receiveDispatch(t, admitted)
	if len(got) != 1 || got[0] != "cold" {
		t.Fatalf("completed switch did not admit its waiter: %v", got)
	}
}

func TestDispatchLoadFailureClassificationIsRouteLocal(t *testing.T) {
	row := &domain.Workload{Decision: domain.AdmissionDecision{
		Blocker:      "route-a: model load failed: out of memory",
		Alternatives: []string{"route-a: model load failed: out of memory", "route-b: all execution slots are busy"},
	}}
	if reason, failed := dispatchLoadFailureForTarget(row, "route-a"); !failed || reason != row.Decision.Blocker {
		t.Fatalf("failing route was not recognized: failed=%t reason=%q", failed, reason)
	}
	if reason, failed := dispatchLoadFailureForTarget(row, "route-b"); failed || reason != "" {
		t.Fatalf("another route inherited the load failure: failed=%t reason=%q", failed, reason)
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
	if stored.DispatchUnfitUntil == nil || !stored.DispatchUnfitUntil.Equal(retryAt) || stored.DispatchUnfitFingerprint != targetExecutionFingerprint(target) || stored.DispatchUnfitKind != dispatchUnfitLoadKind || stored.DispatchUnfitCount != 1 || stored.DispatchUnfitError != "out of memory" {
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
	if got := restarted.dispatchLoadAttemptID(target, "model", 1); got != "actor-route-a-2" {
		t.Fatalf("restart reused a prior actor load key: %q", got)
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

func TestDispatchLoadFailureDoesNotPoisonAnotherRouteOrSharedWorkload(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := newStreamAttachmentManager(t, backing)
	routeA := m.targetByID("llm")
	routeA.ID = "node-llm-gpu0"
	routeA.NodeID = "node"
	routeA.AcceleratorID = "node-gpu0"
	routeA.ModelFingerprint = "gpu0-models"
	routeB := routeA
	routeB.ID = "node-llm-gpu3"
	routeB.AcceleratorID = "node-gpu3"
	routeB.ModelFingerprint = "gpu3-models"
	m.RegisterTarget(routeA)
	m.RegisterTarget(routeB)
	for _, target := range []Target{m.targetByID(routeA.ID), m.targetByID(routeB.ID)} {
		if _, err := m.SetModelCapacity(ctx, measuredCapacityWithProfile(target, "model", 2<<30, 1<<30)); err != nil {
			t.Fatal(err)
		}
		if _, err := backing.UpsertModelResidency(ctx, &domain.ModelResidency{
			TargetID: target.ID, Model: "model", AcceleratorID: target.AcceleratorID,
			TargetGeneration: m.targetGeneration(target.ID), ExecutionFingerprint: targetExecutionFingerprint(target),
			DesiredTier: domain.ResidencyHotVRAM, ObservedTier: domain.ResidencyHotVRAM,
			Policy: domain.ResidencyAuto, UpdatedAt: time.Now().UTC(),
		}); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now().UTC()
	queued := &domain.Workload{
		Request: domain.WorkloadRequest{
			ID: "cross-route", OwnerID: "owner", Adapter: "llamacpp", InteractiveStream: true,
			QoS: domain.QoSInteractive, Disruption: domain.DisruptionLocked, PlacementPolicy: domain.PlacementBestFit,
			Payload: json.RawMessage(`{"model":"model","messages":[{"role":"user","content":"hi"}],"stream":true}`),
		},
		Status: domain.WorkloadWaiting, Decision: domain.AdmissionDecision{Blocker: routeB.ID + ": waiting for a slot"},
		CreatedAt: now, UpdatedAt: now,
	}
	if _, _, err := backing.CreateWorkload(ctx, queued); err != nil {
		t.Fatal(err)
	}
	retryAt := now.Add(time.Minute)
	m.recordDispatchLoadFailure(routeA.ID, "model", retryAt, "gpu0 load failed")

	saved, err := backing.GetWorkload(ctx, queued.Request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Decision.Blocker != routeB.ID+": waiting for a slot" || saved.Decision.RetryAfter != nil {
		t.Fatalf("route-local failure rewrote shared workload: %+v", saved.Decision)
	}
	failedA, err := backing.GetModelResidency(ctx, routeA.ID, "model")
	if err != nil || failedA.DispatchUnfitUntil == nil || failedA.DispatchUnfitError != "gpu0 load failed" {
		t.Fatalf("failed route did not retain its own fence: row=%+v err=%v", failedA, err)
	}
	healthyB, err := backing.GetModelResidency(ctx, routeB.ID, "model")
	if err != nil || healthyB.DispatchUnfitUntil != nil || healthyB.DispatchUnfitError != "" {
		t.Fatalf("healthy route inherited another route's fence: row=%+v err=%v", healthyB, err)
	}

	m.tryAdmit(context.WithValue(ctx, dispatchTargetContextKey{}, routeB.ID), saved)
	saved, err = backing.GetWorkload(ctx, queued.Request.ID)
	if err != nil || !saved.Decision.Admitted || saved.Decision.TargetID != routeB.ID || saved.Status != domain.WorkloadRunning {
		t.Fatalf("idle calibrated route did not admit locked interactive work: row=%+v err=%v", saved, err)
	}
}

type coldDispatchHarness struct {
	manager  *Manager
	store    *store.MemoryStore
	mu       sync.Mutex
	loads    []string
	loaded   chan time.Time
	loadGate <-chan struct{}
	logs     bytes.Buffer
}

func newColdDispatchHarness(t *testing.T) *coldDispatchHarness {
	t.Helper()
	ctx := context.Background()
	backing := store.NewMemoryStore()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(backend.Close)
	accelerators := make([]domain.Accelerator, 4)
	for i := range accelerators {
		accelerators[i] = domain.Accelerator{ID: fmt.Sprintf("usb-worker-70b54c-gpu%d", i), VRAMTotalMB: 16_000, VRAMFreeMB: 16_000}
	}
	if _, err := backing.UpsertNode(ctx, &domain.Node{ID: "usb-worker-70b54c", SchedulingState: domain.SchedulingEnabled, Desired: domain.Desired{SchedulingEnabled: true}, Observed: domain.Observed{Connectivity: domain.ConnectivityConnected, Ready: true}, Accelerators: accelerators}); err != nil {
		t.Fatal(err)
	}
	h := &coldDispatchHarness{store: backing, loaded: make(chan time.Time, 4)}
	m := NewManager(slog.New(slog.NewTextHandler(&h.logs, nil)), backing, time.Minute)
	h.manager = m
	m.SetNodeStore(backing)
	m.SetGPUPerformanceControl(nil)
	m.SetResidencyOptions(ResidencyOptions{Enabled: true, DefaultMinResidency: 0, TransitionTimeout: time.Second})
	m.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", backend.Client()))
	m.SetNodeControl(func(commandCtx context.Context, _ string, command string, args map[string]any, _ string) (map[string]any, error) {
		if command != "load_model" {
			return nil, fmt.Errorf("unexpected command %s", command)
		}
		targetID := fmt.Sprint(args["target_id"])
		h.mu.Lock()
		h.loads = append(h.loads, targetID)
		h.mu.Unlock()
		h.loaded <- time.Now()
		if h.loadGate != nil {
			select {
			case <-h.loadGate:
			case <-commandCtx.Done():
				return nil, commandCtx.Err()
			}
		}
		return map[string]any{
			"action": command, "target_id": targetID, "model": args["model"],
			"runtime_identity": args["runtime_identity"], "fencing_token": args["fencing_token"],
			"tier": "hot_vram", "resident": true, "warm_ram": false,
		}, nil
	})
	routes := []Target{
		{ID: "usb-worker-70b54c-llm-gpu0", AcceleratorID: accelerators[0].ID},
		{ID: "usb-worker-70b54c-llm-gpu3", AcceleratorID: accelerators[3].ID},
		{ID: "usb-worker-70b54c-llm-gpus0-3", AcceleratorID: accelerators[0].ID, CompanionAcceleratorIDs: []string{accelerators[1].ID, accelerators[2].ID, accelerators[3].ID}},
	}
	for i := range routes {
		routes[i].NodeID = "usb-worker-70b54c"
		routes[i].Adapter = "llamacpp"
		routes[i].Endpoint = backend.URL
		routes[i].Models = []string{"qwen3.8_4b"}
		routes[i].ContextLimit = 8192
		routes[i].Slots = 2
		routes[i].ActiveRuntimeProfile = "test-profile"
		routes[i].RuntimeProfiles = []RuntimeCapacityProfile{{ID: "test-profile", ContextLimit: 8192, Slots: 2}}
		routes[i].CapabilityVersion = "runtime-v1"
		routes[i].CapabilityRevision = domain.CapabilityContractVersion
		routes[i].RuntimeIdentity = routes[i].ID + "|runtime-v1"
		routes[i].ModelFingerprint = routes[i].ID + "|models-v1"
		routes[i].Capacity = domain.CapacityBudget{VRAMTotalBytes: 16 << 30, VRAMReserveBytes: 1 << 30, VRAMHardCapBytes: 16 << 30}
		routes[i].CapacityVerified = true
		routes[i].CapacitySource = "runtime:/slots"
		routes[i].SupportsModelLifecycle = true
		routes[i].MaxResidentModels = 1
		routes[i].Enabled = true
		routes[i].Capabilities = domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsModelLifecycle: true, MaxResidentModels: 1, MaxAcceleratorsPerWorkload: acceleratorCount(routes[i])}
		m.RegisterTarget(routes[i])
		target := m.targetByID(routes[i].ID)
		if _, err := m.SetModelCapacity(ctx, measuredCapacityWithProfile(target, "qwen3.8_4b", 2<<30, 1<<30)); err != nil {
			t.Fatal(err)
		}
		if _, err := backing.UpsertModelResidency(ctx, &domain.ModelResidency{TargetID: target.ID, Model: "qwen3.8_4b", AcceleratorID: target.AcceleratorID, TargetGeneration: m.targetGeneration(target.ID), ExecutionFingerprint: targetExecutionFingerprint(target), DesiredTier: domain.ResidencyColdDisk, ObservedTier: domain.ResidencyColdDisk, Policy: domain.ResidencyAuto, UpdatedAt: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
	}
	m.SetDispatchActorV1(DispatchActorConfig{Enabled: true, Routes: []string{"*"}, EngineQueueFactor: 1, MaxWaitSeconds: 120, SwitchCostSeconds: 30})
	t.Cleanup(m.Close)
	return h
}

func (h *coldDispatchHarness) loadTargets() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.loads...)
}

func runColdDispatchChat(t *testing.T, h *coldDispatchHarness, id string) *domain.Workload {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	h.manager.Start(ctx)
	started := time.Now()
	row, _, err := h.manager.Submit(ctx, domain.WorkloadRequest{ID: id, OwnerID: "owner", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, PlacementPolicy: domain.PlacementBestFit, Bounds: domain.WorkloadBounds{ContextTokens: 1024, MaxOutput: 64}, Payload: json.RawMessage(`{"model":"qwen3.8_4b","messages":[{"role":"user","content":"hi"}],"stream":true}`)})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case loadedAt := <-h.loaded:
		if delay := loadedAt.Sub(started); delay > time.Second {
			t.Fatalf("cold load started after %s, want <=1s", delay)
		}
	case <-ctx.Done():
		t.Fatalf("cold load never started: row=%+v err=%v", row, ctx.Err())
	}
	var output strings.Builder
	completed, err := h.manager.RunStream(ctx, id, func(chunk []byte) error { _, writeErr := output.Write(chunk); return writeErr })
	if err != nil {
		latest, _ := h.store.GetWorkload(context.Background(), id)
		t.Fatalf("run stream: %v latest=%+v loads=%v logs=%s", err, latest, h.loadTargets(), h.logs.String())
	}
	if completed == nil || completed.Status != domain.WorkloadSucceeded || !strings.Contains(output.String(), "[DONE]") {
		t.Fatalf("cold chat did not complete: row=%+v output=%q", completed, output.String())
	}
	return completed
}

func TestDispatchActorIdleRoutesSingleColdLoadCompletes(t *testing.T) {
	h := newColdDispatchHarness(t)
	completed := runColdDispatchChat(t, h, "cold-chat")
	loads := h.loadTargets()
	if len(loads) != 1 {
		t.Fatalf("load_model calls=%v, want exactly one", loads)
	}
	if loads[0] == "usb-worker-70b54c-llm-gpus0-3" || completed.Decision.TargetID != loads[0] {
		t.Fatalf("cold chat placement=%s loads=%v, want one single-card route", completed.Decision.TargetID, loads)
	}
}

func TestDispatchBacklogLoadsEveryIndependentRouteConcurrently(t *testing.T) {
	h := newColdDispatchHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	gate := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(gate) }) }
	t.Cleanup(release)
	h.loadGate = gate
	h.manager.SetResidencyOptions(ResidencyOptions{Enabled: true, DefaultMinResidency: 0, TransitionTimeout: 5 * time.Second})
	now := time.Now().UTC()
	for i := 0; i < 64; i++ {
		id := fmt.Sprintf("backlog-%02d", i)
		_, _, err := h.store.CreateWorkload(ctx, &domain.Workload{
			Request: domain.WorkloadRequest{ID: id, OwnerID: "owner", Adapter: "llamacpp", QueuePolicy: domain.QueueWait, Bounds: domain.WorkloadBounds{ContextTokens: 1024, MaxOutput: 64}, Payload: json.RawMessage(`{"model":"qwen3.8_4b","messages":[{"role":"user","content":"hi"}]}`)},
			Status:  domain.WorkloadQueued, CreatedAt: now.Add(time.Duration(i) * time.Microsecond), UpdatedAt: now,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	rows, err := h.store.ListControllerWorkloads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assignments := h.manager.dispatchAssignments(ctx, rows)
	assignedCounts := map[string]int{}
	for _, targetID := range assignments {
		assignedCounts[targetID]++
	}
	if assignedCounts["usb-worker-70b54c-llm-gpu0"] == 0 || assignedCounts["usb-worker-70b54c-llm-gpu3"] == 0 || assignedCounts["usb-worker-70b54c-llm-gpus0-3"] != 0 {
		t.Fatalf("64-job backlog was not spread across independent calibrated routes: %v", assignedCounts)
	}
	if limit := h.manager.MaxAcceleratorsForModel("qwen3.8_4b"); limit != 2 {
		t.Fatalf("dispatch replicas retained the legacy one-card model limit: got %d, want 2", limit)
	}
	h.manager.Start(ctx)
	for i := 0; i < 2; i++ {
		select {
		case <-h.loaded:
		case <-ctx.Done():
			t.Fatalf("only %d independent routes began loading: loads=%v logs=%s", i, h.loadTargets(), h.logs.String())
		}
	}
	loads := h.loadTargets()
	if len(loads) < 2 || loads[0] == loads[1] {
		t.Fatalf("backlog did not load two routes concurrently: %v assignments=%v logs=%s", loads, assignedCounts, h.logs.String())
	}
	for _, targetID := range loads[:2] {
		if strings.Contains(targetID, "gpus0-3") {
			t.Fatalf("overlapping split route was treated as additive capacity: %v", loads)
		}
	}
	release()
	deadline := time.Now().Add(4 * time.Second)
	for {
		h.manager.placementMu.Lock()
		active := map[string]int{}
		for _, placement := range h.manager.activePlacements {
			active[placement.targetID]++
		}
		h.manager.placementMu.Unlock()
		if active["usb-worker-70b54c-llm-gpu0"] >= 2 && active["usb-worker-70b54c-llm-gpu3"] >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("both routes did not fill their two calibrated slots concurrently: active=%v assignments=%v loads=%v logs=%s", active, assignedCounts, h.loadTargets(), h.logs.String())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestDispatchActorStaleMetricsFillsCalibratedSlotsAndReportsOffersSeparately(t *testing.T) {
	clock := &fakeDispatchClock{now: time.Date(2026, 11, 14, 5, 40, 0, 0, time.UTC)}
	admitted := make(chan []string, 1)
	var logs bytes.Buffer
	a := newAcceleratorDispatcher("route-a", DispatchActorConfig{MetricsStaleAfter: time.Second}, slog.New(slog.NewTextHandler(&logs, nil)), clock.read, func(ids []string) { admitted <- ids })
	defer a.close()
	a.send(DispatchRebuild{Resident: "gemma", CalibratedSlots: map[string]int{"gemma": 2}, Waiting: []JobArrived{{ID: "a", Model: "gemma"}, {ID: "b", Model: "gemma"}, {ID: "c", Model: "gemma"}}})
	got := receiveDispatch(t, admitted)
	if len(got) != 2 {
		t.Fatalf("stale metrics fallback dispatched %d jobs, want two calibrated slots: %v", len(got), got)
	}
	barrierDispatch(t, a)
	text := logs.String()
	if !strings.Contains(text, "reason=dispatch_calibrated_slots_fallback") || !strings.Contains(text, "inflight=0") || !strings.Contains(text, "offered=0") {
		t.Fatalf("decision log did not separate durable inflight from offers or name fallback: %s", text)
	}
}

func TestStaleTerminalWorkloadTransitionExpiresAndNextLoadProceeds(t *testing.T) {
	h := newColdDispatchHarness(t)
	ctx := context.Background()
	target := h.manager.targetByID("usb-worker-70b54c-llm-gpu0")
	finished := time.Now().UTC().Add(-10 * time.Minute)
	if _, _, err := h.store.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "old-job", Adapter: "llamacpp"}, Status: domain.WorkloadSucceeded, CreatedAt: finished, FinishedAt: &finished}); err != nil {
		t.Fatal(err)
	}
	stale := &domain.ResidencyTransition{ID: "rtr-stale", IdempotencyKey: "old-key", TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: "qwen3.8_4b", FromTier: domain.ResidencyColdDisk, ToTier: domain.ResidencyHotVRAM, Reason: "workload_demand runtime=" + target.RuntimeIdentity, WorkloadID: "old-job", Status: domain.ResidencyTransitionRunning, CreatedAt: finished}
	if _, created, err := h.store.CreateResidencyTransition(ctx, stale); err != nil || !created {
		t.Fatalf("create stale transition: created=%v err=%v", created, err)
	}
	h.manager.mu.Lock()
	h.manager.recoveryTransitions[stale.ID] = struct{}{}
	h.manager.mu.Unlock()
	h.manager.expireUnresolvedResidencyTransitions(ctx, time.Now().UTC())
	expired, err := h.store.GetResidencyTransition(ctx, stale.ID)
	if err != nil || expired.Status != domain.ResidencyTransitionFailed || expired.FinishedAt == nil {
		t.Fatalf("stale transition was not terminalized: row=%+v err=%v", expired, err)
	}
	lifecycle, ok := h.manager.adapterLifecycle(target.Adapter)
	if !ok {
		t.Fatal("missing lifecycle adapter")
	}
	loaded, err := h.manager.transitionModel(ctx, lifecycle, target, "qwen3.8_4b", domain.ResidencyHotVRAM, "workload_demand", "owner", "new-job", "new-key", nil)
	if err != nil || loaded == nil || loaded.Status != domain.ResidencyTransitionSucceeded {
		t.Fatalf("new load remained blocked after stale transition expiry: row=%+v err=%v", loaded, err)
	}
}

func TestOverlappingRoutesHaveOneCardOwnerAndPlannerPreservesDispatchLoad(t *testing.T) {
	h := newColdDispatchHarness(t)
	ctx := context.Background()
	split := h.manager.targetByID("usb-worker-70b54c-llm-gpus0-3")
	single := h.manager.targetByID("usb-worker-70b54c-llm-gpu3")
	if !h.manager.beginTargetResidencyTransition(split) {
		t.Fatal("split route could not claim its cards")
	}
	if h.manager.beginTargetResidencyTransition(single) {
		t.Fatal("single-card route claimed a card already owned by overlapping split route")
	}
	h.manager.endTargetResidencyTransition(split)
	queued, _, err := h.store.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "planner-guard", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"qwen3.8_4b"}`)}, Status: domain.WorkloadQueued, CreatedAt: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	h.manager.mu.Lock()
	h.manager.dispatchJobRoutes[queued.Request.ID] = single.ID
	h.manager.mu.Unlock()
	single.ResidentModels = []string{"qwen3.8_4b"}
	if !h.manager.dispatchDemandProtectsPlacement(ctx, single, "qwen3.8_4b") {
		t.Fatal("queued dispatcher demand did not protect its newly loaded placement from planner unload")
	}
	h.manager.mu.Lock()
	registered := h.manager.targets[single.ID]
	registered.ResidentModels = []string{"qwen3.8_4b"}
	h.manager.targets[single.ID] = registered
	h.manager.mu.Unlock()
	action := &store.PlannerAction{ID: "planner-unload", Action: planner.Action{Kind: "unload", Model: "qwen3.8_4b", From: single.ID}, Steps: []store.PlannerStep{{Kind: "unload", Placement: planner.Placement{ID: single.ID, NodeID: single.NodeID, Model: "qwen3.8_4b", Cards: targetAccelerators(single)}}}}
	done, err := h.manager.plannerResidencyStep(ctx, action, action.Steps[0].Placement, false)
	if err != nil || !done {
		t.Fatalf("planner did not abandon conflicting unload cleanly: done=%v err=%v", done, err)
	}
	if loads := h.loadTargets(); len(loads) != 0 {
		t.Fatalf("planner guard crossed the node command boundary: %v", loads)
	}
}

func TestDispatchSwitchRetargetsWhenOriginalWorkloadFinishedElsewhere(t *testing.T) {
	h := newColdDispatchHarness(t)
	ctx := context.Background()
	target := h.manager.targetByID("usb-worker-70b54c-llm-gpu0")
	now := time.Now().UTC()
	finished := now
	if _, _, err := h.store.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "served-elsewhere", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"qwen3.8_4b"}`)}, Status: domain.WorkloadSucceeded, CreatedAt: now.Add(-time.Second), FinishedAt: &finished}); err != nil {
		t.Fatal(err)
	}
	waiting, _, err := h.store.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "still-waiting", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"qwen3.8_4b"}`)}, Status: domain.WorkloadQueued, CreatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := h.manager.nextDispatchSwitchWorkload(ctx, target, "qwen3.8_4b", "served-elsewhere")
	if err != nil || replacement == nil || replacement.Request.ID != waiting.Request.ID {
		t.Fatalf("switch abandoned model backlog with a replacement waiting: row=%+v err=%v", replacement, err)
	}
}

func TestDispatchActorNonLoadFailureStateDoesNotReject(t *testing.T) {
	h := newColdDispatchHarness(t)
	target := h.manager.targetByID("usb-worker-70b54c-llm-gpu0")
	row, err := h.store.GetModelResidency(context.Background(), target.ID, "qwen3.8_4b")
	if err != nil {
		t.Fatal(err)
	}
	retry := time.Now().Add(time.Hour)
	row.DispatchUnfitUntil = &retry
	row.DispatchUnfitFingerprint = targetExecutionFingerprint(target)
	row.DispatchUnfitCount = modelLoadFailFastAfter + 10
	row.DispatchUnfitError = "command envelope identity mismatch"
	// Legacy rows have no kind. They are evidence of a dispatch failure, not
	// evidence that load_model genuinely failed on this route.
	if _, err = h.store.UpsertModelResidency(context.Background(), row); err != nil {
		t.Fatal(err)
	}
	completed := runColdDispatchChat(t, h, "stale-failure-chat")
	if completed.Status != domain.WorkloadSucceeded {
		t.Fatalf("stale non-load failure rejected work: %+v", completed)
	}
	loads := h.loadTargets()
	if len(loads) != 1 || loads[0] != target.ID {
		t.Fatalf("stale non-load state changed placement or duplicated load: %v", loads)
	}
	cleared, err := h.store.GetModelResidency(context.Background(), target.ID, "qwen3.8_4b")
	if err != nil || cleared.DispatchUnfitFingerprint != "" || cleared.DispatchUnfitCount != 0 || cleared.DispatchUnfitUntil != nil {
		t.Fatalf("stale non-load dispatch state was not cleared: row=%+v err=%v", cleared, err)
	}
}

func TestReconcileNodeTargetsStopsRemovedDispatchActorAndExplainsForcedAdmission(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := newStreamAttachmentManager(t, backing)
	target := m.targetByID("llm")
	target.ID = "node-llm-gpus0-3"
	target.NodeID = "node"
	target.AcceleratorID = "node-gpus0-3"
	target.ModelFingerprint = "split-models"
	m.RegisterTarget(target)
	m.SetDispatchActorV1(DispatchActorConfig{Enabled: true, Routes: []string{target.ID}, EngineQueueFactor: 1})
	m.mu.RLock()
	actor := m.dispatchActors[target.ID]
	m.mu.RUnlock()
	if actor == nil {
		t.Fatal("dispatch actor was not created for advertised route")
	}

	m.ReconcileNodeTargets("node", map[string]struct{}{})
	m.mu.RLock()
	_, stillRegistered := m.targets[target.ID]
	retired := m.retiredTargets[target.ID]
	_, actorStillRegistered := m.dispatchActors[target.ID]
	m.mu.RUnlock()
	if stillRegistered || retired.ID != target.ID || actorStillRegistered {
		t.Fatalf("removed route lifecycle mismatch: registered=%t retired=%+v actor=%t", stillRegistered, retired, actorStillRegistered)
	}
	if actor.send(DispatchTimer{At: time.Now()}) {
		t.Fatal("removed route actor still accepted dispatch work")
	}

	now := time.Now().UTC()
	queued := &domain.Workload{
		Request: domain.WorkloadRequest{ID: "removed-route", OwnerID: "owner", Adapter: "llamacpp", Disruption: domain.DisruptionLocked, Payload: json.RawMessage(`{"model":"model"}`)},
		Status:  domain.WorkloadQueued, CreatedAt: now, UpdatedAt: now,
	}
	if _, _, err := backing.CreateWorkload(ctx, queued); err != nil {
		t.Fatal(err)
	}
	queued, err := backing.GetWorkload(ctx, queued.Request.ID)
	if err != nil {
		t.Fatal(err)
	}
	m.tryAdmit(context.WithValue(ctx, dispatchTargetContextKey{}, target.ID), queued)
	saved, err := backing.GetWorkload(ctx, queued.Request.ID)
	if err != nil {
		t.Fatal(err)
	}
	want := target.ID + ": dispatch target is no longer registered"
	if saved.Status != domain.WorkloadWaiting || saved.Decision.Blocker != want || saved.Decision.BlockerCode != domain.BlockerNodeOffline {
		t.Fatalf("removed dispatch route blocker=%+v status=%s, want %q/node_offline", saved.Decision, saved.Status, want)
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
