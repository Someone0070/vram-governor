package workloads

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// parkingAdapter is a background-run adapter whose runs report set progress
// and record pauses.
type parkingAdapter struct {
	*MockAdapter
	mu       sync.Mutex
	progress map[string]LiveProgressSnapshot
	parked   []string
}

func (a *parkingAdapter) RunProgress(runID string) (LiveProgressSnapshot, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p, ok := a.progress[runID]
	return p, ok
}

func (a *parkingAdapter) ParkRun(runID string, _ Target, _ string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.parked = append(a.parked, runID)
	return true
}

func overcommitFixture(t *testing.T) (*Manager, *parkingAdapter, Target, ModelPool) {
	t.Helper()
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	t.Cleanup(mgr.Close)
	adapter := &parkingAdapter{MockAdapter: NewMockAdapter(), progress: map[string]LiveProgressSnapshot{}}
	mgr.RegisterAdapter(adapter)
	pool := ModelPool{PoolTokens: 100000, Slots: 8, MaxRequestTokens: 100000}
	target := Target{ID: "triple", Adapter: "mock", AcceleratorID: "gpu0", Enabled: true, ModelPools: map[string]ModelPool{"27b": pool}}
	mgr.RegisterTarget(target)
	return mgr, adapter, target, pool
}

// place puts a running job on target: prompt + output reserved, and the
// prompt and written tokens its run reports.
func place(mgr *Manager, adapter *parkingAdapter, target Target, id string, prompt, output int, written int64, parkable bool) {
	mgr.placementMu.Lock()
	mgr.activePlacements[id] = activePlacement{workloadID: id, targetID: target.ID, acceleratorID: target.AcceleratorID, model: "27b",
		contextTokens: prompt + output, outputTokens: output, parkable: parkable}
	mgr.placementMu.Unlock()
	adapter.mu.Lock()
	adapter.progress["run-"+id] = LiveProgressSnapshot{Tokens: written, PromptTotal: int64(prompt), PromptProcessed: int64(prompt)}
	adapter.mu.Unlock()
	mgr.rememberAsyncRun(id, adapter, &domain.ExecutionHandle{ExternalID: "run-" + id})
}

func TestPoolAdmitsOnActualUseWhenReservationsAreFull(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	// pipeline jobs reserve 8k prompt + 20k output and have written little
	for _, id := range []string{"a", "b", "c"} {
		place(mgr, adapter, target, id, 8000, 20000, 3000, true)
	}
	mgr.placementMu.Lock()
	defer mgr.placementMu.Unlock()
	over, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, true)
	if !over || reason != "" {
		t.Fatalf("84k reserved + 28k: want over-admitted on 33k in use, got over=%v reason=%q", over, reason)
	}
	if over, reason := mgr.poolAdmitLocked(target.ID, pool, 10000, 8000, true); over || reason != "" {
		t.Fatalf("a request that fits the reservations is admitted plainly: over=%v reason=%q", over, reason)
	}
	// reservations capped at overcommitFactor x pool
	if _, reason := mgr.poolAdmitLocked(target.ID, pool, 240000, 8000, true); reason == "" {
		t.Fatal("reservations beyond 3x the pool were admitted")
	}
	// after a pause, nothing more is over-admitted until a job finishes
	mgr.parkHolds = map[string]parkHold{target.ID: {at: time.Now(), victim: "c"}}
	if _, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, true); !strings.Contains(reason, "paused") {
		t.Fatalf("over-admitted during a pause hold: %q", reason)
	}
	mgr.clearParkHoldLocked(target.ID, "c")
	if _, held := mgr.parkHolds[target.ID]; !held {
		t.Fatal("the paused job's own release lifted the hold")
	}
	mgr.clearParkHoldLocked(target.ID, "a")
	if _, held := mgr.parkHolds[target.ID]; held {
		t.Fatal("another job finishing did not lift the hold")
	}
}

func TestPoolDoesNotOverAdmitWhenNothingCanBePaused(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	place(mgr, adapter, target, "chat", 8000, 90000, 100, false)
	mgr.placementMu.Lock()
	defer mgr.placementMu.Unlock()
	if _, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, false); reason == "" {
		t.Fatal("a streaming job was over-admitted beside jobs that cannot be paused")
	}
	if over, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, true); !over || reason != "" {
		t.Fatalf("a pausable job should be over-admitted: over=%v reason=%q", over, reason)
	}
}

func TestPoolWatchdogPausesTheJobThatWroteLeast(t *testing.T) {
	mgr, adapter, target, _ := overcommitFixture(t)
	// 3 x 8k prompts + 30k + 40k + 15k written = 109k > 100k pool
	place(mgr, adapter, target, "old", 8000, 40000, 30000, true)
	place(mgr, adapter, target, "older", 8000, 40000, 40000, true)
	place(mgr, adapter, target, "young", 8000, 40000, 15000, true)
	place(mgr, adapter, target, "stream", 1000, 1000, 10, false)
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 1 || adapter.parked[0] != "run-young" {
		t.Fatalf("paused %v, want the pausable job that wrote least", adapter.parked)
	}
	mgr.placementMu.Lock()
	hold := mgr.parkHolds[target.ID]
	mgr.placementMu.Unlock()
	if hold.victim != "young" {
		t.Fatalf("hold %+v", hold)
	}
	// cooldown: no second pause right away
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 1 {
		t.Fatalf("paused again within the cooldown: %v", adapter.parked)
	}
}

func TestPoolWatchdogLeavesRoomyPoolsAlone(t *testing.T) {
	mgr, adapter, target, _ := overcommitFixture(t)
	place(mgr, adapter, target, "a", 8000, 40000, 5000, true)
	place(mgr, adapter, target, "b", 8000, 40000, 5000, true)
	place(mgr, adapter, target, "c", 8000, 40000, 5000, true)
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 0 {
		t.Fatalf("paused %v with 61k of 100k free", adapter.parked)
	}
}

func TestParkedRunIsRequeuedNotFailed(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	target := Target{ID: "triple", Adapter: "mock", AcceleratorID: "gpu0", Enabled: true}
	work := &domain.Workload{Request: domain.WorkloadRequest{ID: "job", OwnerID: "o", Adapter: "mock"}, Status: domain.WorkloadRunning, ExecutionAttempts: 4}
	if _, _, err := backing.CreateWorkload(ctx, work); err != nil {
		t.Fatal(err)
	}
	if !mgr.retryProviderFailure(ctx, work, target, &BackendError{TargetID: target.ID, Retryable: true, Message: parkedMessage}) {
		t.Fatal("a paused job (not recoverable, 4 attempts) was not requeued")
	}
	latest, err := backing.GetWorkload(ctx, "job")
	if err != nil || latest.Status != domain.WorkloadQueued || !strings.Contains(latest.Decision.Blocker, "paused") || latest.ExecutionAttempts != 3 {
		t.Fatalf("workload %+v err=%v", latest, err)
	}
}
