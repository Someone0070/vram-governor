package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type interruptedCancellationStore struct {
	*store.MemoryStore
	unavailable atomic.Bool
}

func (s *interruptedCancellationStore) CompareAndSwapWorkload(ctx context.Context, w *domain.Workload, revision uint64, status domain.WorkloadStatus, owner string) (*domain.Workload, error) {
	if owner != "" && s.unavailable.Load() {
		return nil, errors.New("injected database outage after claim")
	}
	return s.MemoryStore.CompareAndSwapWorkload(ctx, w, revision, status, owner)
}

func TestInterruptedCancellationRecovery(t *testing.T) {
	for _, recovery := range []string{"reconcile", "startup", "repeated cancel"} {
		t.Run(recovery, func(t *testing.T) {
			ctx := context.Background()
			backing := &interruptedCancellationStore{MemoryStore: store.NewMemoryStore()}
			mgr := NewManager(quietLogger(), backing, time.Hour)
			defer mgr.Close()
			now := time.Now().UTC()
			_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "interrupted", OwnerID: "home", EdgeRequestID: "edge-id"}, Status: domain.WorkloadWaiting, CreatedAt: now, UpdatedAt: now})
			if err != nil {
				t.Fatal(err)
			}
			backing.unavailable.Store(true)
			if err := mgr.CancelWithReason(ctx, "interrupted", "home", false, "operator requested stop"); err == nil {
				t.Fatal("expected interrupted cancellation")
			}
			row, _ := backing.GetWorkload(ctx, "interrupted")
			if row.CancellationOwner != "home" || isTerminalWorkloadStatus(row.Status) || !strings.Contains(row.Error, "operator requested stop") {
				t.Fatalf("claim/reason lost: %+v", row)
			}
			if mgr.isCancelling(row.Request.ID) {
				t.Fatal("dead goroutine retained live ownership")
			}
			backing.unavailable.Store(false)
			switch recovery {
			case "reconcile":
				mgr.reconcile(ctx)
			case "startup":
				restarted := NewManager(quietLogger(), backing, time.Hour)
				restarted.Start(ctx)
				defer restarted.Close()
			case "repeated cancel":
				if err := mgr.Cancel(ctx, row.Request.ID, "home", false); err != nil {
					t.Fatal(err)
				}
			}
			row, err = backing.GetWorkload(ctx, "interrupted")
			if err != nil || row.Status != domain.WorkloadCancelled || row.FinishedAt == nil || !strings.Contains(row.Error, "operator requested stop") {
				t.Fatalf("claim did not finish: %+v err=%v", row, err)
			}
			events, err := backing.ListAuditEvents(ctx, "home", 100)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, event := range events {
				if event.Type == "workload.cancelled" && strings.Contains(string(event.Payload), "operator requested stop") && strings.Contains(string(event.Payload), "home") {
					found = true
				}
			}
			if !found {
				t.Fatal("cancellation actor/reason audit missing")
			}
		})
	}
}

func TestLegacyCancellationClaimPresentAtStartup(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	now := time.Now().Add(-time.Hour)
	if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "legacy", OwnerID: "home", EdgeRequestID: "edge"}, Status: domain.WorkloadQueued, CancellationOwner: "home", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(quietLogger(), backing, time.Hour)
	defer mgr.Close()
	mgr.Start(ctx)
	row, err := backing.GetWorkload(ctx, "legacy")
	if err != nil || row.Status != domain.WorkloadCancelled || !strings.Contains(row.Error, "home") {
		t.Fatalf("legacy claim: %+v err=%v", row, err)
	}
}

func TestClaimedGemmaDemandAllowsOtherModelLoad(t *testing.T) {
	for _, snapshot := range []bool{false, true} {
		name := "direct"
		if snapshot {
			name = "snapshot"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			backing := store.NewMemoryStore()
			mgr := NewManager(quietLogger(), backing, time.Hour)
			defer mgr.Close()
			mgr.SetResidencyOptions(ResidencyOptions{Enabled: true, DefaultMinResidency: 0})
			adapter := newAdmissionLifecycleAdapter("llm")
			mgr.RegisterAdapter(adapter)
			const resident = "gemma-4-26b-a4b-it"
			const requested = "gemma-4-31b-it"
			target := Target{ID: "cmp170-node-cmp170-llm-split", NodeID: "cmp170", Adapter: adapter.Name(), AcceleratorID: "cmp170-gpu0", Models: []string{resident, requested}, ResidentModels: []string{resident}, CapabilityVersion: "runtime-v1", CapabilityRevision: domain.CapabilityContractVersion, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsModelLifecycle: true, MaxResidentModels: 1}, ModelFingerprint: "gemma", MaxResidentModels: 1, SupportsModelLifecycle: true, Capacity: domain.CapacityBudget{VRAMTotalBytes: 16 << 30, VRAMHardCapBytes: 16 << 30}, Enabled: true}
			mgr.RegisterTarget(target)
			for _, model := range []string{resident, requested} {
				if _, err := mgr.SetModelCapacity(ctx, measuredCapacity(target, model, 10<<30)); err != nil {
					t.Fatal(err)
				}
			}
			adapter.SetLoaded(resident, true)
			if err := seedHotResidency(ctx, backing, target, resident, domain.ResidencyAuto); err != nil {
				t.Fatal(err)
			}
			for i, status := range []domain.WorkloadStatus{domain.WorkloadQueued, domain.WorkloadWaiting} {
				id := []string{"claimed-queued", "claimed-waiting"}[i]
				if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: "home", Adapter: adapter.Name(), Priority: 100, EdgeRequestID: id, Payload: json.RawMessage("{\"model\":\"gemma-4-26b-a4b-it\"}")}, Status: status, CancellationOwner: "home", Decision: domain.AdmissionDecision{TargetID: target.ID}}); err != nil {
					t.Fatal(err)
				}
			}
			if snapshot {
				ctx = mgr.withWorkloadSnapshot(ctx)
			}
			if mgr.modelHasQueuedDemand(ctx, resident) || mgr.modelHasQueuedDemandAtLeast(ctx, resident, 0) || mgr.targetHasQueuedDemand(ctx, target.ID) {
				t.Fatal("claims protected resident as demand")
			}
			if demand := mgr.QueuedModelsByNode(ctx); len(demand) != 0 {
				t.Fatalf("claims counted as warm demand: %+v", demand)
			}
			snapshot, err := mgr.PlannerSnapshot(ctx)
			if err != nil || len(snapshot.Jobs) != 0 {
				t.Fatalf("claims counted in planner: %+v %v", snapshot.Jobs, err)
			}
			active, err := backing.ListFleetActive(ctx)
			if err != nil || len(active) != 0 {
				t.Fatalf("claims counted in fleet: %+v %v", active, err)
			}
			w := &domain.Workload{Request: domain.WorkloadRequest{ID: "other-model", OwnerID: "home", Priority: 10, IdempotencyKey: "other-model"}}
			if _, err := mgr.ensureModelResident(ctx, target, requested, w, nil); err != nil {
				t.Fatalf("claimed demand blocked other model: %v", err)
			}
			loads, unloads := adapter.Counts()
			if loads != 1 || unloads != 1 {
				t.Fatalf("loads=%d unloads=%d", loads, unloads)
			}
		})
	}
}

func TestCancelledRowsAlwaysHaveReasonAndAudit(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Hour)
	defer mgr.Close()
	row, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "backend-cancel", OwnerID: "home"}, Status: domain.WorkloadRunning})
	if err != nil {
		t.Fatal(err)
	}
	mgr.markStreamCancelled(row.Request.ID, "")
	row, err = backing.GetWorkload(ctx, row.Request.ID)
	if err != nil || row.Status != domain.WorkloadCancelled || strings.TrimSpace(row.Error) == "" {
		t.Fatalf("reasonless cancellation: %+v %v", row, err)
	}
	events, _ := backing.ListAuditEvents(ctx, "home", 100)
	found := false
	for _, event := range events {
		if event.Type == "workload.cancelled" && strings.Contains(string(event.Payload), "controller/backend") {
			found = true
		}
	}
	if !found {
		t.Fatal("missing backend actor audit")
	}
}

func TestExpiredEdgeStreamFinishesAndHoldsForLateAttachment(t *testing.T) {
	backing := store.NewMemoryStore()
	mgr := newStreamAttachmentManager(t, backing)
	mgr.Start(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	row, _, err := mgr.Submit(ctx, domain.WorkloadRequest{ID: "late-edge", OwnerID: "home", Plane: domain.PlaneOpenAI, EdgeRequestID: "edge", Adapter: "llamacpp", InteractiveStream: true, Payload: json.RawMessage("{\"model\":\"model\",\"stream\":true,\"messages\":[{\"role\":\"user\",\"content\":\"hi\"}]}")})
	if err != nil {
		t.Fatal(err)
	}
	mgr.mu.RLock()
	pending := mgr.pendingStreams[row.Request.ID]
	mgr.mu.RUnlock()
	if pending == nil {
		t.Fatal("missing pending stream")
	}
	mgr.expirePendingStream(row.Request.ID, pending)
	row, err = mgr.Wait(ctx, row.Request.ID)
	if err != nil || row.Status != domain.WorkloadSucceeded || row.HeldUntil == nil {
		t.Fatalf("edge answer not held: %+v %v", row, err)
	}
	var replay strings.Builder
	row, err = mgr.AttachInferenceStream(ctx, row.Request.ID, nil, func(data []byte) error { _, err := replay.Write(data); return err })
	if err != nil || row.Status != domain.WorkloadSucceeded || !strings.Contains(replay.String(), "[DONE]") {
		t.Fatalf("late replay: %+v err=%v data=%q", row, err, replay.String())
	}
}

type cancellationCleanupOutageStore struct {
	*store.MemoryStore
	failBudget atomic.Bool
	failLease  atomic.Bool
}

func (s *cancellationCleanupOutageStore) ReleaseBudgetClaim(ctx context.Context, id, token string, attempt uint64) error {
	if s.failBudget.Load() {
		return errors.New("injected budget release outage")
	}
	return s.MemoryStore.ReleaseBudgetClaim(ctx, id, token, attempt)
}
func (s *cancellationCleanupOutageStore) ReleaseAcceleratorLease(ctx context.Context, card, id string, fence int64) error {
	if s.failLease.Load() {
		return errors.New("injected lease release outage")
	}
	return s.MemoryStore.ReleaseAcceleratorLease(ctx, card, id, fence)
}

func TestCancellationRetriesBudgetAndDurableLeaseRelease(t *testing.T) {
	ctx := context.Background()
	backing := &cancellationCleanupOutageStore{MemoryStore: store.NewMemoryStore()}
	mgr := NewManager(quietLogger(), backing, time.Hour)
	defer mgr.Close()
	row, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "cleanup", OwnerID: "home", PrincipalID: "principal"}, Status: domain.WorkloadQueued, Plan: &domain.ExecutionPlan{AcceleratorID: "gpu"}})
	if err != nil {
		t.Fatal(err)
	}
	_, row, allowed, _, err := backing.ReserveAndLinkBudgetClaim(ctx, "principal", row.Request.ID, 10, 100, "token", row.Revision, row.Status, "")
	if err != nil || !allowed {
		t.Fatalf("budget: allowed=%v err=%v", allowed, err)
	}
	if _, acquired, err := backing.AcquireAcceleratorLease(ctx, "gpu", row.Request.ID, time.Hour); err != nil || !acquired {
		t.Fatalf("lease: acquired=%v err=%v", acquired, err)
	}
	backing.failBudget.Store(true)
	if err := mgr.Cancel(ctx, row.Request.ID, "home", false); err == nil {
		t.Fatal("budget failure was dropped")
	}
	pending, _ := backing.GetWorkload(ctx, row.Request.ID)
	if pending.CancellationOwner != "home" || pending.BudgetCleanupToken == "" || isTerminalWorkloadStatus(pending.Status) {
		t.Fatalf("budget claim lost: %+v", pending)
	}
	backing.failBudget.Store(false)
	backing.failLease.Store(true)
	if err := mgr.Cancel(ctx, row.Request.ID, "home", false); err == nil {
		t.Fatal("lease failure was dropped")
	}
	pending, _ = backing.GetWorkload(ctx, row.Request.ID)
	if pending.CancellationOwner != "home" || pending.BudgetReservationToken != "" || isTerminalWorkloadStatus(pending.Status) {
		t.Fatalf("lease claim lost: %+v", pending)
	}
	backing.failLease.Store(false)
	mgr.reconcile(ctx)
	final, err := backing.GetWorkload(ctx, row.Request.ID)
	if err != nil || final.Status != domain.WorkloadCancelled || final.BudgetReservationToken != "" || final.BudgetCleanupToken != "" || final.Error == "" {
		t.Fatalf("cleanup did not complete: %+v %v", final, err)
	}
	if _, err := backing.GetAcceleratorLease(ctx, "gpu"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("lease not released: %v", err)
	}
}
