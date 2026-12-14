package workloads

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type listingCountStore struct {
	*store.MemoryStore
	listings        atomic.Int64
	historyListings atomic.Int64
	listErr         error
}

func (s *listingCountStore) ListControllerWorkloads(ctx context.Context) ([]*domain.Workload, error) {
	s.listings.Add(1)
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.MemoryStore.ListControllerWorkloads(ctx)
}

func (s *listingCountStore) ListWorkloadHistory(ctx context.Context, filter store.WorkloadHistoryFilter) ([]*domain.Workload, error) {
	if filter.PlacementKey == "" && filter.AffinityKey == "" {
		s.historyListings.Add(1)
	}
	return s.MemoryStore.ListWorkloadHistory(ctx, filter)
}

func seedSnapshotWorkload(t *testing.T, backing *store.MemoryStore, row *domain.Workload) *domain.Workload {
	t.Helper()
	stored, _, err := backing.CreateWorkload(context.Background(), row)
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

// Exercise the foreign-target demand check through real admission, rather
// than just calling the helper: every request reserves and then releases a
// route because queued work protects the Comfy cache on the same GPU.
func TestReconcileBurstListsWorkloadsOncePerPass(t *testing.T) {
	for _, count := range []int{10, 100} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			ctx := context.Background()
			backing := &listingCountStore{MemoryStore: store.NewMemoryStore()}
			mgr := NewManager(quietLogger(), backing, time.Second)
			defer mgr.Close()
			mgr.RegisterAdapter(modelRequirementsMockAdapter{NewMockAdapter()})
			for i := 0; i < 4; i++ {
				route, foreign, gpu := fmt.Sprintf("route-%d", i), fmt.Sprintf("comfy-%d", i), fmt.Sprintf("gpu-%d", i)
				models := []string{fmt.Sprintf("model-%d", i), fmt.Sprintf("model-%d", i+4)}
				mgr.RegisterTarget(Target{ID: route, Adapter: "mock", AcceleratorID: gpu, Models: models, ResidentModels: models, Cloud: true, Slots: 1, Enabled: true})
				mgr.RegisterTarget(Target{ID: foreign, Adapter: "comfy", AcceleratorID: gpu, SupportsAcceleratorReclaim: true, Enabled: true})
				seedSnapshotWorkload(t, backing.MemoryStore, &domain.Workload{
					Request:  domain.WorkloadRequest{ID: "guard-" + foreign, Adapter: "comfy"},
					Status:   domain.WorkloadWaiting,
					Decision: domain.AdmissionDecision{TargetID: foreign, Blocker: restartReconciliationBlocker},
				})
			}
			now := time.Now().UTC()
			for i := 0; i < count; i++ {
				seedSnapshotWorkload(t, backing.MemoryStore, &domain.Workload{
					Request: domain.WorkloadRequest{ID: fmt.Sprintf("queued-%d", i), OwnerID: "owner", Adapter: "mock",
						PrincipalID: "principal", ConcurrencyLimit: 1000, PlacementPolicy: domain.PlacementSticky,
						PlacementKey: fmt.Sprintf("session-%d", i), PinnedTargetID: fmt.Sprintf("route-%d", i%4),
						Payload: []byte(fmt.Sprintf("{\"model\":\"model-%d\"}", i%8))},
					Status: domain.WorkloadQueued, CreatedAt: now.Add(time.Duration(i) * time.Millisecond),
				})
			}
			backing.listings.Store(0)
			backing.historyListings.Store(0)
			mgr.reconcilePass(ctx, false)
			if calls := backing.historyListings.Load(); calls != 1 {
				t.Errorf("duration history listings=%d; want one shared predicate per pass", calls)
			}
			passCalls := backing.listings.Load()
			t.Logf("%d queued workloads: %d ListControllerWorkloads calls per pass", count, passCalls)
			if passCalls != 1 {
				t.Errorf("ListControllerWorkloads called %d times per pass; want 1", passCalls)
			}
			backing.listings.Store(0)
			mgr.reconcile(ctx)
			calls := backing.listings.Load()
			t.Logf("%d queued workloads: %d ListControllerWorkloads calls per reconcile (at most two passes)", count, calls)
			if calls > 2 {
				t.Errorf("ListControllerWorkloads called %d times; want at most two", calls)
			}
			rows, err := backing.MemoryStore.ListWorkloads(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, row := range rows {
				if !strings.HasPrefix(row.Request.ID, "queued-") {
					continue
				}
				if row.Status != domain.WorkloadWaiting || !strings.Contains(strings.Join(row.Decision.Alternatives, " "), "protected by queued demand") {
					t.Fatalf("foreign queued demand was not exercised: %s status=%s decision=%+v", row.Request.ID, row.Status, row.Decision)
				}
			}
		})
	}
}

func TestWorkloadSnapshotTracksSuccessfulWrites(t *testing.T) {
	backing := &listingCountStore{MemoryStore: store.NewMemoryStore()}
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	mgr.RegisterAdapter(modelRequirementsMockAdapter{NewMockAdapter()})
	row := seedSnapshotWorkload(t, backing.MemoryStore, &domain.Workload{
		Request: domain.WorkloadRequest{ID: "queued", OwnerID: "owner", Adapter: "mock", PrincipalID: "p", PlacementKey: "session", Payload: []byte("{\"model\":\"requested\"}")},
		Status:  domain.WorkloadQueued, CreatedAt: time.Now(),
		Decision: domain.AdmissionDecision{TargetID: "decision-target"},
		Plan:     &domain.ExecutionPlan{TargetID: "plan-target", Model: "stale-plan-model"},
	})
	ctx := mgr.withWorkloadSnapshot(context.Background())
	if !mgr.targetHasQueuedDemand(ctx, "decision-target") || !mgr.targetHasQueuedDemand(ctx, "plan-target") || !mgr.modelHasQueuedDemand(ctx, "requested") || mgr.modelHasQueuedDemand(ctx, "stale-plan-model") {
		t.Fatal("snapshot demand differs from stored request")
	}
	// A speculative projection must not change demand, even after a failed CAS.
	row.Status = domain.WorkloadRunning
	row.Plan.TargetID = "speculative-target"
	row.Revision++
	if _, err := mgr.replaceWorkloadCAS(ctx, row, workloadStatuses(domain.WorkloadQueued), ""); !errors.Is(err, store.ErrWorkloadConflict) {
		t.Fatalf("stale CAS: %v", err)
	}
	if mgr.principalActiveCount(ctx, "p", "") != 0 || !mgr.modelHasQueuedDemand(ctx, "requested") || !mgr.targetHasQueuedDemand(ctx, "plan-target") || mgr.targetHasQueuedDemand(ctx, "speculative-target") {
		t.Fatal("failed CAS changed snapshot")
	}
	row.Revision--
	row.Plan = &domain.ExecutionPlan{TargetID: "admitted-target"}
	updated, err := mgr.replaceWorkloadCAS(ctx, row, workloadStatuses(domain.WorkloadQueued), "")
	if err != nil {
		t.Fatal(err)
	}
	if mgr.modelHasQueuedDemand(ctx, "requested") || mgr.targetHasQueuedDemand(ctx, "decision-target") || mgr.targetHasQueuedDemand(ctx, "plan-target") || mgr.principalActiveCount(ctx, "p", "") != 1 || mgr.principalActiveCount(ctx, "p", "queued") != 0 {
		t.Fatal("successful admission was not reflected in demand and principal counts")
	}
	if target := mgr.boundTarget(ctx, domain.WorkloadRequest{ID: "next", OwnerID: "owner", Adapter: "mock", PlacementKey: "session"}); target != "admitted-target" {
		t.Fatalf("sticky target=%q", target)
	}
	_, err = mgr.mutateWorkloadCAS(ctx, updated.Request.ID, workloadStatuses(domain.WorkloadRunning), "", func(w *domain.Workload) error { w.Status = domain.WorkloadCancelled; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if mgr.principalActiveCount(ctx, "p", "") != 0 {
		t.Fatal("cancellation left an active principal")
	}
	if calls := backing.listings.Load(); calls != 1 {
		t.Fatalf("ListControllerWorkloads calls=%d, want 1", calls)
	}
}

func TestWorkloadSnapshotRetainsListingFailure(t *testing.T) {
	backing := &listingCountStore{MemoryStore: store.NewMemoryStore(), listErr: errors.New("unavailable")}
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	ctx := mgr.withWorkloadSnapshot(context.Background())
	for i := 0; i < 100; i++ {
		if !mgr.targetHasQueuedDemand(ctx, "target") || !mgr.modelHasQueuedDemand(ctx, "model") || mgr.principalActiveCount(ctx, "p", "") != 0 {
			t.Fatal("listing failure changed helper defaults")
		}
	}
	if calls := backing.listings.Load(); calls != 1 {
		t.Fatalf("failed listing retried %d times", calls)
	}
}

// A later candidate must count the workload admitted earlier in this pass,
// even though both were queued in the initial listing.
func TestReconcileSnapshotEnforcesPrincipalLimitWithinPass(t *testing.T) {
	backing := &listingCountStore{MemoryStore: store.NewMemoryStore()}
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	adapter := NewMockAdapter()
	adapter.Delay = time.Hour
	mgr.RegisterAdapter(adapter)
	mgr.RegisterTarget(Target{ID: "route", Adapter: "mock", Cloud: true, Slots: 4, Enabled: true})
	now := time.Now()
	for i := 0; i < 2; i++ {
		seedSnapshotWorkload(t, backing.MemoryStore, &domain.Workload{
			Request: domain.WorkloadRequest{ID: fmt.Sprintf("work-%d", i), Adapter: "mock", PrincipalID: "p", ConcurrencyLimit: 1, Payload: []byte("{}")},
			Status:  domain.WorkloadQueued, CreatedAt: now.Add(time.Duration(i) * time.Millisecond),
		})
	}
	mgr.reconcilePass(context.Background(), false)
	first, err := backing.GetWorkload(context.Background(), "work-0")
	if err != nil {
		t.Fatal(err)
	}
	second, err := backing.GetWorkload(context.Background(), "work-1")
	if err != nil {
		t.Fatal(err)
	}
	if first.Status != domain.WorkloadRunning || second.Status != domain.WorkloadWaiting || !strings.Contains(second.Decision.Blocker, "principal concurrency limit") {
		t.Fatalf("within-pass concurrency: first=%s second=%s blocker=%q", first.Status, second.Status, second.Decision.Blocker)
	}
	if calls := backing.listings.Load(); calls != 1 {
		t.Fatalf("ListControllerWorkloads calls=%d, want 1", calls)
	}
}

func TestWorkloadSnapshotRefreshesBetweenPasses(t *testing.T) {
	backing := &listingCountStore{MemoryStore: store.NewMemoryStore()}
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	mgr.RegisterAdapter(modelRequirementsMockAdapter{NewMockAdapter()})
	row := seedSnapshotWorkload(t, backing.MemoryStore, &domain.Workload{
		Request: domain.WorkloadRequest{ID: "work", Adapter: "mock", Payload: []byte("{\"model\":\"old\"}")},
		Status:  domain.WorkloadQueued, Decision: domain.AdmissionDecision{TargetID: "old-target"},
	})
	ctx := mgr.withWorkloadSnapshot(context.Background())
	if !mgr.modelHasQueuedDemand(ctx, "old") {
		t.Fatal("missing initial demand")
	}
	row.Request.Payload = []byte("{\"model\":\"new\"}")
	row.Decision.TargetID = "new-target"
	if _, err := mgr.replaceWorkloadCAS(ctx, row, workloadStatuses(domain.WorkloadQueued), ""); err != nil {
		t.Fatal(err)
	}
	if mgr.modelHasQueuedDemand(ctx, "old") || !mgr.modelHasQueuedDemand(ctx, "new") || mgr.targetHasQueuedDemand(ctx, "old-target") || !mgr.targetHasQueuedDemand(ctx, "new-target") {
		t.Fatal("successful request mutation did not refresh model and target indexes")
	}
	// Concurrent arrivals are intentionally left to the next pass.
	seedSnapshotWorkload(t, backing.MemoryStore, &domain.Workload{
		Request: domain.WorkloadRequest{ID: "arrival", Adapter: "mock", PrincipalID: "p", Payload: []byte("{}")},
		Status:  domain.WorkloadRunning,
	})
	if mgr.principalActiveCount(ctx, "p", "") != 0 {
		t.Fatal("snapshot saw a concurrent arrival")
	}
	nextCtx := mgr.withWorkloadSnapshot(context.Background())
	if mgr.principalActiveCount(nextCtx, "p", "") != 1 {
		t.Fatal("next pass did not refresh snapshot")
	}
	if calls := backing.listings.Load(); calls != 2 {
		t.Fatalf("ListControllerWorkloads calls=%d, want 2 for two passes", calls)
	}
}
