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

// This is a fast-runtime equivalent of the production 30-job burst. Work is
// completed in short waves and each reconciliation must refill every slot;
// the 4.3s bound models one production job duration.
func TestAdmissionRefillsFourSlotsAcrossThirtyShortJobs(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	done := &sync.Map{}
	m := NewManager(quietLogger(), backing, time.Minute)
	defer m.Close()
	m.RegisterAdapter(gatedAdapter{name: "fast", done: done})
	target := Target{ID: "fast-four-slots", Adapter: "fast", AcceleratorID: "fast-gpu", Slots: 4, Enabled: true}
	m.RegisterTarget(target)
	for i := 0; i < 30; i++ {
		id := fmt.Sprintf("short-%02d", i)
		_, _, err := backing.CreateWorkload(ctx, &domain.Workload{
			Request: domain.WorkloadRequest{ID: id, OwnerID: "owner", Adapter: "fast", Payload: json.RawMessage(`{}`), QueuePolicy: domain.QueueWait},
			Status:  domain.WorkloadWaiting, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	m.reconcile(ctx)
	first := activeFastWorkloads(t, backing)
	if len(first) != 4 {
		t.Fatalf("first batch filled %d of 4 slots", len(first))
	}
	maxRefillGap := time.Duration(0)
	for len(first) > 0 {
		// Fake runtime duration is 20ms, far below the production job's 4.3s.
		time.Sleep(20 * time.Millisecond)
		for _, row := range first {
			done.Store(row.Request.ID, true)
		}
		m.reconcile(ctx)
		first = activeFastWorkloads(t, backing)
		if len(first) > 4 {
			t.Fatalf("target exceeded four slots: %d active", len(first))
		}
		if len(first) > 0 {
			var latestFinish, earliestStart time.Time
			for _, row := range rowsForIDs(t, backing, done, 30) {
				if row.FinishedAt != nil && row.FinishedAt.After(latestFinish) {
					latestFinish = *row.FinishedAt
				}
			}
			for _, row := range first {
				if row.Execution != nil && (earliestStart.IsZero() || row.Execution.StartedAt.Before(earliestStart)) {
					earliestStart = row.Execution.StartedAt
				}
			}
			if !latestFinish.IsZero() && !earliestStart.IsZero() {
				gap := earliestStart.Sub(latestFinish)
				if gap < 0 {
					gap = 0
				}
				if gap > maxRefillGap {
					maxRefillGap = gap
				}
			}
		}
	}
	completed := 0
	statuses := make(map[string]int)
	var firstStart, lastFinish time.Time
	var occupied time.Duration
	for i := 0; i < 30; i++ {
		row, err := backing.GetWorkload(ctx, fmt.Sprintf("short-%02d", i))
		if err != nil {
			t.Fatal(err)
		}
		statuses[string(row.Status)]++
		if row.Status == domain.WorkloadSucceeded {
			completed++
			if row.Execution != nil && !row.Execution.StartedAt.IsZero() && row.FinishedAt != nil {
				if firstStart.IsZero() || row.Execution.StartedAt.Before(firstStart) {
					firstStart = row.Execution.StartedAt
				}
				if row.FinishedAt.After(lastFinish) {
					lastFinish = *row.FinishedAt
				}
				occupied += row.FinishedAt.Sub(row.Execution.StartedAt)
			}
		}
	}
	if completed != 30 {
		t.Fatalf("completed %d of 30 jobs; statuses=%v max refill interval %s", completed, statuses, maxRefillGap)
	}
	if maxRefillGap >= 430*time.Millisecond {
		t.Fatalf("slot refill interval %s was not under 10%% of a production job", maxRefillGap)
	}
	if firstStart.IsZero() || !lastFinish.After(firstStart) {
		t.Fatal("fake runtime did not record an execution window")
	}
	utilization := float64(occupied) / float64(4*lastFinish.Sub(firstStart))
	if utilization < 0.90 {
		t.Fatalf("slot utilization %.1f%%, want at least 90%% after first batch (occupied=%s window=%s)", utilization*100, occupied, lastFinish.Sub(firstStart))
	}
	t.Logf("measured refill latency=%s, slot utilization=%.1f%%", maxRefillGap, utilization*100)
}

func rowsForIDs(t *testing.T, backing *store.MemoryStore, done *sync.Map, count int) []*domain.Workload {
	t.Helper()
	rows := make([]*domain.Workload, 0, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("short-%02d", i)
		if _, completed := done.Load(id); !completed {
			continue
		}
		row, err := backing.GetWorkload(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
	}
	return rows
}

func activeFastWorkloads(t *testing.T, backing *store.MemoryStore) []*domain.Workload {
	t.Helper()
	rows, err := backing.ListControllerWorkloads(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	active := make([]*domain.Workload, 0, 4)
	for _, row := range rows {
		if row.Status == domain.WorkloadRunning {
			active = append(active, row)
		}
	}
	return active
}

func TestAdmissionModelDemandUsesPerPassIndexForFiveHundredWaiters(t *testing.T) {
	rows := make([]*domain.Workload, 500)
	for i := range rows {
		rows[i] = &domain.Workload{
			Request: domain.WorkloadRequest{ID: fmt.Sprintf("waiter-%03d", i), Adapter: "llm", Payload: json.RawMessage(`{"model":"gemma"}`)},
			Status:  domain.WorkloadWaiting,
		}
	}
	snapshot := newWorkloadSnapshot(rows, nil)
	ctx := context.WithValue(context.Background(), workloadSnapshotKey{}, snapshot)
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Minute)
	defer m.Close()
	started := time.Now()
	for _, row := range rows {
		if demand := m.modelAdmissionDemand(ctx, row, "gemma"); demand != 500 {
			t.Fatalf("waiter %s saw demand %d, want 500", row.Request.ID, demand)
		}
	}
	pool := ModelPool{Slots: 4, PromptTPS: 100, DecodeTPS: 100}
	for _, row := range rows {
		m.routeAdmissionDrain(ctx, "route-a", "gemma", pool, row, Requirements{Model: "gemma", ContextTokens: 500}, 500)
	}
	elapsed := time.Since(started)
	if elapsed > 100*time.Millisecond {
		t.Fatalf("500 indexed demand and route estimate lookups took %s; expected per-pass cached work", elapsed)
	}
	snapshot.mu.Lock()
	routeEstimateCount := len(snapshot.routeDrains)
	snapshot.mu.Unlock()
	if routeEstimateCount != 1 {
		t.Fatalf("cached %d route estimates for 500 same-model waiters, want 1", routeEstimateCount)
	}
	finished := copySnapshotWorkload(rows[0])
	finished.Status = domain.WorkloadFailed
	snapshot.update(finished)
	if demand := m.modelAdmissionDemand(ctx, rows[1], "gemma"); demand != 499 {
		t.Fatalf("snapshot demand index did not track terminal update: got %d, want 499", demand)
	}
	t.Logf("500 indexed demand and route estimate lookups took %s", elapsed)
}

func TestAdmissionPassCostWithFiveHundredWaiters(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Minute)
	defer m.Close()
	m.RegisterAdapter(newAdmissionLifecycleAdapter("llm"))
	m.planner.mu.Lock()
	m.planner.objective = "throughput"
	m.planner.mu.Unlock()
	target := Target{
		ID: "five-hundred-waiters", Adapter: "llm", AcceleratorID: "perf-gpu", Enabled: true,
		Slots: 4, Models: []string{"gemma"}, ResidentModels: []string{"gemma"},
		ModelPools: map[string]ModelPool{"gemma": {PoolTokens: 77056, Slots: 4, MaxRequestTokens: 8192, PromptTPS: 1000, DecodeTPS: 100}},
	}
	m.RegisterTarget(target)
	for i := 0; i < 500; i++ {
		id := fmt.Sprintf("pass-waiter-%03d", i)
		payload, _ := json.Marshal(map[string]string{"model": "gemma"})
		_, _, err := backing.CreateWorkload(ctx, &domain.Workload{
			Request: domain.WorkloadRequest{
				ID: id, OwnerID: "owner", Adapter: "llm", Payload: payload, QueuePolicy: domain.QueueWait,
				Bounds: domain.WorkloadBounds{ContextTokens: 500, MaxOutput: 70},
			},
			Status: domain.WorkloadWaiting, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	started := time.Now()
	m.reconcilePass(ctx, false)
	elapsed := time.Since(started)
	if elapsed > 5*time.Second {
		t.Fatalf("admission pass with 500 same-model waiters took %s, want under 5s", elapsed)
	}
	admitted := 0
	for i := 0; i < 500; i++ {
		row, err := backing.GetWorkload(ctx, fmt.Sprintf("pass-waiter-%03d", i))
		if err != nil {
			t.Fatal(err)
		}
		if row.Decision.Admitted || row.Status == domain.WorkloadSucceeded {
			admitted++
		}
	}
	if admitted != 500 {
		t.Fatalf("admission pass processed %d of 500 candidates successfully", admitted)
	}
	t.Logf("500-waiter admission pass took %s", elapsed)
}
