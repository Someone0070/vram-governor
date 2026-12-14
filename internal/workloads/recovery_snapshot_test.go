package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type recoveryListingCountStore struct {
	*store.MemoryStore
	fullTransitions, recoveryTransitions, targetTransitions atomic.Int64
	fullWorkloads, budgetWorkloads                          atomic.Int64
}

func (s *recoveryListingCountStore) ListResidencyTransitions(ctx context.Context, limit int) ([]*domain.ResidencyTransition, error) {
	s.fullTransitions.Add(1)
	return s.MemoryStore.ListResidencyTransitions(ctx, limit)
}
func (s *recoveryListingCountStore) ListRecoverableResidencyTransitions(ctx context.Context, target string) ([]*domain.ResidencyTransition, error) {
	s.recoveryTransitions.Add(1)
	return s.MemoryStore.ListRecoverableResidencyTransitions(ctx, target)
}
func (s *recoveryListingCountStore) ListTargetResidencyTransitions(ctx context.Context, target, model string) ([]*domain.ResidencyTransition, error) {
	s.targetTransitions.Add(1)
	return s.MemoryStore.ListTargetResidencyTransitions(ctx, target, model)
}
func (s *recoveryListingCountStore) ListWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	s.fullWorkloads.Add(1)
	return s.MemoryStore.ListWorkloads(ctx)
}
func (s *recoveryListingCountStore) ListBudgetIntentWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	s.budgetWorkloads.Add(1)
	return s.MemoryStore.ListBudgetIntentWorkloads(ctx)
}

func TestRecoveryPassSharesFilteredInventoryAcrossFiftyTargets(t *testing.T) {
	ctx := context.Background()
	backing := &recoveryListingCountStore{MemoryStore: store.NewMemoryStore()}
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	for i := 0; i < 50; i++ {
		mgr.RegisterTarget(Target{ID: fmt.Sprintf("target-%d", i), Adapter: "mock", Cloud: true, Enabled: true})
	}
	for i := 0; i < 5000; i++ {
		id := fmt.Sprintf("terminal-%d", i)
		if _, _, err := backing.CreateResidencyTransition(ctx, &domain.ResidencyTransition{ID: id, IdempotencyKey: id, TargetID: fmt.Sprintf("target-%d", i%50), Model: "model", Status: domain.ResidencyTransitionSucceeded, CreatedAt: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
	}
	// A real recoverable row prevents an empty recovery set from hiding an N+1 scan.
	if _, _, err := backing.CreateResidencyTransition(ctx, &domain.ResidencyTransition{ID: "active", IdempotencyKey: "active", TargetID: "target-0", Model: "model", Status: domain.ResidencyTransitionRunning, CreatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	mgr.initializeResidencyRecovery(ctx)
	backing.fullTransitions.Store(0)
	backing.recoveryTransitions.Store(0)
	backing.targetTransitions.Store(0)
	mgr.recoverRegisteredResidencyTransitions(ctx)
	if full, filtered, target := backing.fullTransitions.Load(), backing.recoveryTransitions.Load(), backing.targetTransitions.Load(); full != 0 || filtered != 1 || target != 0 {
		t.Fatalf("recovery listings: full=%d filtered=%d per-target=%d", full, filtered, target)
	}
	backing.fullWorkloads.Store(0)
	mgr.retryBudgetIntents(ctx)
	if backing.fullWorkloads.Load() != 0 || backing.budgetWorkloads.Load() != 1 {
		t.Fatalf("budget retry used full workloads: full=%d filtered=%d", backing.fullWorkloads.Load(), backing.budgetWorkloads.Load())
	}
}

func TestNodeCommandAvailabilityOnlyBlocksAffectedTargets(t *testing.T) {
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer mgr.Close()
	a := Target{ID: "node-a", NodeID: "node", AcceleratorID: "node-gpu0"}
	b := Target{ID: "node-b", NodeID: "node", AcceleratorID: "node-gpu0"}
	mgr.SetNodeCommandAvailability("node", []string{a.ID}, nil)
	if mgr.inventoryBlocker(context.Background(), a, Requirements{}) == "" || mgr.inventoryBlocker(context.Background(), b, Requirements{}) != "" {
		t.Fatal("uncertain target A affected admission to B")
	}
	mgr.SetNodeCommandAvailability("node", nil, []string{"node-gpu0"})
	if !mgr.runtimeUnavailable(a) || !mgr.runtimeUnavailable(b) {
		t.Fatal("physical uncertainty did not fence shared accelerators")
	}
	mgr.SetNodeCommandAvailability("node", nil, nil)
	if mgr.runtimeUnavailable(a) || mgr.runtimeUnavailable(b) {
		t.Fatal("settled target block did not reopen admission")
	}
}

func TestRuntimeReplacementSettlesBothControllerTransitionJournals(t *testing.T) {
	for _, tier := range []domain.ResidencyTier{domain.ResidencyColdDisk, domain.ResidencyHotVRAM} {
		t.Run(string(tier), func(t *testing.T) {
			ctx := context.Background()
			backing := store.NewMemoryStore()
			mgr := NewManager(quietLogger(), backing, time.Second)
			defer mgr.Close()
			key := "original-load"
			for i, journalKey := range []string{key, durableRequestKey(key)} {
				row := &domain.ResidencyTransition{ID: fmt.Sprintf("transition-%d", i), IdempotencyKey: journalKey, TargetID: "node-a", Model: "model", ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionRunning, FencingToken: int64(i + 1)}
				if _, _, err := backing.CreateResidencyTransition(ctx, row); err != nil {
					t.Fatal(err)
				}
			}
			mgr.initializeResidencyRecovery(ctx)
			proof := map[string]any{"target_id": "node-a", "model": "model", "runtime_identity": "new-runtime", "original_runtime_identity": "old-runtime", "reconciled": true, "tier": string(tier), "observed_after_fence": 2}
			body, _ := json.Marshal(proof)
			status := domain.NodeCommandSucceeded
			if tier == domain.ResidencyColdDisk {
				status = domain.NodeCommandFailed
			}
			command := &domain.NodeCommand{IdempotencyKey: key, Command: "load_model", Status: status, EvidenceKind: "authoritative_observation", Result: body, Args: map[string]any{"target_id": "node-a", "model": "model", "runtime_identity": "old-runtime", "expected_tier": "hot_vram", "fencing_token": 2}}
			if err := mgr.ReconcileReplacedRuntimeCommand(ctx, command); err != nil {
				t.Fatal(err)
			}
			rows, err := backing.ListRecoverableResidencyTransitions(ctx, "")
			if err != nil || len(rows) != 0 {
				t.Fatalf("replacement left recovery blocked: %+v %v", rows, err)
			}
			for i := 0; i < 2; i++ {
				row, err := backing.GetResidencyTransition(ctx, fmt.Sprintf("transition-%d", i))
				if err != nil {
					t.Fatal(err)
				}
				expected := domain.ResidencyTransitionSucceeded
				if tier == domain.ResidencyColdDisk {
					expected = domain.ResidencyTransitionFailed
				}
				if row.Status != expected || row.RuntimeIdentity != "new-runtime" || row.ObservedTier != tier || row.ProjectionRepairPending {
					t.Fatalf("wrong settled transition: %+v", row)
				}
			}
			if err := mgr.ReconcileReplacedRuntimeCommand(ctx, command); err != nil {
				t.Fatalf("durable settlement was not idempotent: %v", err)
			}
		})
	}
}
