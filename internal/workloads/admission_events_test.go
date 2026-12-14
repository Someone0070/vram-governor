package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// runAdmissionSignals deliberately has no dispatch ticker. These tests require
// the event itself to wake a pass, even when retry hints are far away.
func runAdmissionSignals(t *testing.T, m *Manager) {
	t.Helper()
	for {
		select {
		case <-m.kick:
		default:
			goto drained
		}
	}
drained:
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-m.kick:
				m.reconcile(ctx)
			}
		}
	}()
	t.Cleanup(func() { cancel(); <-done; m.Close() })
}

func eventTestManager(t *testing.T) (*Manager, *store.MemoryStore, Target) {
	t.Helper()
	ctx := context.Background()
	backing := store.NewMemoryStore()
	_, err := backing.UpsertNode(ctx, &domain.Node{ID: "node", SchedulingState: domain.SchedulingEnabled, Desired: domain.Desired{SchedulingEnabled: true}, Observed: domain.Observed{Connectivity: domain.ConnectivityConnected, Ready: true}, Accelerators: []domain.Accelerator{{ID: "node-gpu0", VRAMTotalMB: 16000, VRAMFreeMB: 16000}, {ID: "node-gpu1", VRAMTotalMB: 16000, VRAMFreeMB: 16000}}})
	if err != nil {
		t.Fatal(err)
	}
	m := NewManager(quietLogger(), backing, time.Minute)
	m.SetNodeStore(backing)
	m.SetResidencyOptions(ResidencyOptions{Enabled: true, DefaultMinResidency: time.Hour, TransitionTimeout: 5 * time.Second})
	m.RegisterAdapter(newAdmissionLifecycleAdapter("events"))
	target := Target{ID: "node-router", NodeID: "node", Adapter: "events", AcceleratorID: "node-gpu0", Models: []string{"old", "next"}, ResidentModels: []string{"old"}, SupportsModelLifecycle: true, MaxResidentModels: 1, Slots: 2, Enabled: true, CapabilityVersion: "v1", CapabilityRevision: domain.CapabilityContractVersion, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsModelLifecycle: true, MaxResidentModels: 1, MaxAcceleratorsPerWorkload: 1}}
	m.RegisterTarget(target)
	return m, backing, m.targetByID(target.ID)
}

func eventCommandResult(args map[string]any) map[string]any {
	tier := args["expected_tier"]
	return map[string]any{"target_id": args["target_id"], "model": args["model"], "runtime_identity": args["runtime_identity"], "fencing_token": args["fencing_token"], "tier": tier, "resident": tier == "hot_vram", "warm_ram": false}
}

func createEventWaiter(t *testing.T, backing *store.MemoryStore, id, adapter, model string) *domain.Workload {
	t.Helper()
	now := time.Now().UTC()
	retry := now.Add(time.Hour)
	payload, _ := json.Marshal(map[string]string{"model": model})
	row, _, err := backing.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: "owner", Adapter: adapter, Payload: payload, QueuePolicy: domain.QueueWait}, Status: domain.WorkloadWaiting, CreatedAt: now, UpdatedAt: now, Decision: domain.AdmissionDecision{RetryAfter: &retry}})
	if err != nil {
		t.Fatal(err)
	}
	return row
}

func TestUnloadCompletionSignalsNextLoad(t *testing.T) {
	m, backing, target := eventTestManager(t)
	waiter := createEventWaiter(t, backing, "waiting", target.Adapter, "next")
	waiter.TargetRetryAfter = map[string]time.Time{target.ID: time.Now().Add(time.Hour)}
	if _, err := m.replaceWorkloadCAS(context.Background(), waiter, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	loaded := make(chan time.Time, 1)
	m.SetNodeControl(func(_ context.Context, _ string, command string, args map[string]any, _ string) (map[string]any, error) {
		if command == "load_model" {
			loaded <- time.Now()
		}
		return eventCommandResult(args), nil
	})
	runAdmissionSignals(t, m)
	if _, _, err := m.ConfigureResidency(context.Background(), target.ID, "old", domain.ResidencyColdDisk, domain.ResidencyAuto, "operator", "unload-old"); err != nil {
		t.Fatal(err)
	}
	finished := time.Now()
	select {
	case at := <-loaded:
		if at.Sub(finished) > time.Second {
			t.Fatalf("load was delayed by %s", at.Sub(finished))
		}
	case <-time.After(1500 * time.Millisecond):
		row, _ := backing.GetWorkload(context.Background(), "waiting")
		t.Fatalf("unload did not wake the next load: %+v", row.Decision)
	}
}

func TestFailedLoadBackoffDoesNotDelayOtherTarget(t *testing.T) {
	m, backing, target := eventTestManager(t)
	target.Models, target.ResidentModels = []string{"broken"}, nil
	m.RegisterTarget(target)
	// This fixture starts empty on both the advertisement and durable projection.
	old, err := backing.GetModelResidency(context.Background(), target.ID, "old")
	if err != nil {
		t.Fatal(err)
	}
	old.ObservedTier, old.DesiredTier = domain.ResidencyColdDisk, domain.ResidencyColdDisk
	if _, err := backing.UpsertModelResidency(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	other := target
	other.ID, other.Models = "node-other", []string{"next"}
	m.RegisterTarget(other)
	loaded := make(chan struct{}, 1)
	m.SetNodeControl(func(_ context.Context, _ string, command string, args map[string]any, _ string) (map[string]any, error) {
		if args["model"] == "broken" {
			return nil, fmt.Errorf("uncertain node command settled as failed: model failed to load in the runtime")
		}
		if command == "load_model" {
			loaded <- struct{}{}
		}
		return eventCommandResult(args), nil
	})
	createEventWaiter(t, backing, "broken-job", target.Adapter, "broken")
	m.reconcile(context.Background())
	if _, _, fenced := m.modelLoadFenced(m.targetByID(target.ID), "broken"); !fenced {
		t.Fatal("failed model lost its own backoff")
	}
	createEventWaiter(t, backing, "next-job", target.Adapter, "next")
	runAdmissionSignals(t, m)
	m.signal()
	select {
	case <-loaded:
	case <-time.After(1500 * time.Millisecond):
		row, _ := backing.GetWorkload(context.Background(), "next-job")
		t.Fatalf("unrelated load waited for failed model backoff: %+v", row.Decision)
	}
}

func TestUncertainLoadRecoveryDoesNotFenceOtherGPU(t *testing.T) {
	m, backing, target := eventTestManager(t)
	target.Models, target.ResidentModels = []string{"broken"}, nil
	m.RegisterTarget(target)
	other := target
	other.ID, other.AcceleratorID, other.Models = "node-other", "node-gpu1", []string{"next"}
	m.RegisterTarget(other)
	_, _, err := backing.AllocateResidencyTransition(context.Background(), &domain.ResidencyTransition{ID: "uncertain", IdempotencyKey: durableRequestKey("uncertain-key"), TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: "broken", FromTier: domain.ResidencyColdDisk, ToTier: domain.ResidencyHotVRAM, Reason: "controller-adapter runtime=" + residencyCapacityIdentity(target) + " request=uncertain-key", Status: domain.ResidencyTransitionRunning, CreatedAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	loaded := make(chan struct{}, 1)
	var once sync.Once
	m.SetNodeControl(func(ctx context.Context, _ string, command string, args map[string]any, _ string) (map[string]any, error) {
		if args["model"] == "broken" {
			once.Do(func() { close(entered) })
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil, fmt.Errorf("unresolved: query still pending")
		}
		if command == "load_model" {
			loaded <- struct{}{}
		}
		return eventCommandResult(args), nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	m.recoveryWG.Add(1)
	go func() { defer close(done); m.residencyRecoveryLoop(ctx) }()
	defer func() { close(release); cancel(); <-done }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("recovery did not enter its node wait")
	}
	if reason := m.unresolvedResidencyBlocker(context.Background(), m.targetByID(target.ID)); reason == "" {
		t.Fatal("uncertain transition was not fenced")
	}
	createEventWaiter(t, backing, "next-job", target.Adapter, "next")
	runAdmissionSignals(t, m)
	m.signal()
	select {
	case <-loaded:
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("recovery on GPU 0 blocked admission on GPU 1")
	}
}

func TestSlotReleaseSignalsWaitingJobPastRetryAfter(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Minute)
	m.RegisterAdapter(gatedAdapter{name: "events", done: &sync.Map{}})
	target := Target{ID: "slots", Adapter: "events", AcceleratorID: "gpu", Slots: 2, Enabled: true}
	m.RegisterTarget(target)
	var reservations []*targetReservation
	for _, id := range []string{"first", "second"} {
		reservation, ok, reason, err := m.reserveTarget(context.Background(), target, &domain.Workload{Request: domain.WorkloadRequest{ID: id}}, Requirements{})
		if err != nil || !ok {
			t.Fatalf("reserve: %v %s", err, reason)
		}
		reservations = append(reservations, reservation)
	}
	waiter := createEventWaiter(t, backing, "waiting", target.Adapter, "")
	waiter.TargetRetryAfter = map[string]time.Time{target.ID: time.Now().Add(time.Hour)}
	if _, err := m.replaceWorkloadCAS(context.Background(), waiter, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	runAdmissionSignals(t, m)
	m.confirmReservationBackendStopped(reservations[0])
	if err := m.releaseTarget(context.Background(), reservations[0]); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(750 * time.Millisecond)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		row, _ := backing.GetWorkload(context.Background(), waiter.Request.ID)
		if row.Status == domain.WorkloadRunning {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("slot release did not admit waiting work: %+v released=%s updated=%s active=%d", row.Decision, m.targetReleasedAt[target.ID], row.UpdatedAt, m.targetActiveCount(target.ID))
		case <-ticker.C:
		}
	}
	if m.targetActiveCount(target.ID) != 2 {
		t.Fatal("slot accounting did not retain the other run")
	}
}

func TestCompanionCompletionReleasesWithoutGrace(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Minute)
	defer m.Close()
	target := Target{ID: "split", AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1"}, Slots: 1, Enabled: true}
	m.RegisterTarget(target)
	reservation, ok, reason, err := m.reserveTarget(context.Background(), target, &domain.Workload{Request: domain.WorkloadRequest{ID: "run"}}, Requirements{})
	if err != nil || !ok {
		t.Fatalf("reserve: %v %s", err, reason)
	}
	m.confirmReservationBackendStopped(reservation)
	if err := m.releaseTarget(context.Background(), reservation); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := m.store.AcquireAcceleratorLease(context.Background(), "gpu1", "next", time.Minute); err != nil || !ok {
		t.Fatalf("companion still held after completion: acquired=%t err=%v", ok, err)
	}
}

func TestRunEndingSignalsNextJobWithoutDispatchTick(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Minute)
	completed := &sync.Map{}
	m.RegisterAdapter(gatedAdapter{name: "events", done: completed})
	target := Target{ID: "slots", Adapter: "events", AcceleratorID: "gpu", Slots: 2, Enabled: true}
	m.RegisterTarget(target)
	var running []*domain.Workload
	for _, id := range []string{"first", "second"} {
		row, _, err := m.Submit(context.Background(), domain.WorkloadRequest{ID: id, OwnerID: "owner", Adapter: "events", Payload: json.RawMessage("{}")})
		if err != nil || row.Status != domain.WorkloadRunning {
			t.Fatalf("start: row=%+v err=%v", row, err)
		}
		running = append(running, row)
	}
	waiter := createEventWaiter(t, backing, "waiting", target.Adapter, "")
	waiter.TargetRetryAfter = map[string]time.Time{target.ID: time.Now().Add(time.Hour)}
	if _, err := m.replaceWorkloadCAS(context.Background(), waiter, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	runAdmissionSignals(t, m)
	completed.Store(running[0].Request.ID, true)
	deadline := time.After(900 * time.Millisecond)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		row, _ := backing.GetWorkload(context.Background(), waiter.Request.ID)
		if row.Status == domain.WorkloadRunning {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("finished run did not wake admission: %+v", row.Decision)
		case <-ticker.C:
		}
	}
	if m.targetActiveCount(target.ID) != 2 {
		t.Fatal("the other run or the replacement lost its slot")
	}
}

func TestRecoveredUnloadPublishesCapacityAndSignalsNextLoad(t *testing.T) {
	m, backing, target := eventTestManager(t)
	now := time.Now().UTC()
	transition := &domain.ResidencyTransition{ID: "recovered-unload", IdempotencyKey: "recovered-unload", TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: "old", FromTier: domain.ResidencyHotVRAM, ToTier: domain.ResidencyColdDisk, ObservedTier: domain.ResidencyColdDisk, Status: domain.ResidencyTransitionSucceeded, ProjectionRepairPending: true, CapabilityVersion: target.CapabilityVersion, CapabilityRevision: target.CapabilityRevision, RuntimeIdentity: residencyCapacityIdentity(target), FencingToken: 1, ObservedFence: 1, CreatedAt: now, FinishedAt: &now}
	if _, _, err := backing.CreateResidencyTransition(context.Background(), transition); err != nil {
		t.Fatal(err)
	}
	m.initializeResidencyRecovery(context.Background())
	createEventWaiter(t, backing, "waiting", target.Adapter, "next")
	loaded := make(chan struct{}, 1)
	m.SetNodeControl(func(_ context.Context, _ string, command string, args map[string]any, _ string) (map[string]any, error) {
		if command == "load_model" {
			loaded <- struct{}{}
		}
		return eventCommandResult(args), nil
	})
	runAdmissionSignals(t, m)
	m.recoverRegisteredResidencyTransitions(context.Background())
	select {
	case <-loaded:
	case <-time.After(1500 * time.Millisecond):
		row, _ := backing.GetWorkload(context.Background(), "waiting")
		t.Fatalf("recovered unload did not release live capacity: %+v", row.Decision)
	}
}

func TestConfirmedReleaseSignalsBeforeIdlePowerWait(t *testing.T) {
	m, _, target := eventTestManager(t)
	defer m.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	m.managedGPUPerformance[target.AcceleratorID] = struct{}{}
	m.gpuAppliedProfile[target.AcceleratorID] = "active"
	m.gpuPowerControl = func(ctx context.Context, _ string, _ string, args map[string]any, _ string) (map[string]any, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return map[string]any{"managed": true, "accelerator_id": args["accelerator_id"]}, nil
	}
	m.nodeControl = m.gpuPowerControl
	reservation, ok, reason, err := m.reserveTarget(context.Background(), target, &domain.Workload{Request: domain.WorkloadRequest{ID: "finished"}}, Requirements{})
	if err != nil || !ok {
		t.Fatalf("reserve: %s %v", reason, err)
	}
	for {
		select {
		case <-m.kick:
		default:
			goto drained
		}
	}
drained:
	m.confirmReservationBackendStopped(reservation)
	finished := make(chan error, 1)
	go func() { finished <- m.releaseTarget(context.Background(), reservation) }()
	defer func() {
		close(release)
		if err := <-finished; err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("idle control did not start")
	}
	select {
	case <-m.kick:
	case <-time.After(250 * time.Millisecond):
		t.Fatal("capacity wakeup waited behind idle power control")
	}
}

func TestCompanionClaimProtectsAdmissionPublication(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Minute)
	defer m.Close()
	ctx := context.Background()
	target := Target{ID: "split", AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1"}}
	finish := m.beginCompanionClaim(ctx, target.ID)
	if reason, err := m.holdCompanionLeases(ctx, target); reason != "" || err != nil {
		t.Fatalf("claim: %s %v", reason, err)
	}
	m.dropIdleCompanionHold(ctx, target.ID)
	if _, ok, err := m.store.AcquireAcceleratorLease(ctx, "gpu1", "other", time.Minute); err != nil || ok {
		t.Fatalf("unpublished claim was released: %t %v", ok, err)
	}
	finish()
	if _, ok, err := m.store.AcquireAcceleratorLease(ctx, "gpu1", "other", time.Minute); err != nil || !ok {
		t.Fatalf("idle claim remained after publication finished: %t %v", ok, err)
	}
}
