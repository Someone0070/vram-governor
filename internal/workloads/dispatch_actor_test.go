package workloads

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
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

func TestDispatchRouteAdmissionBypassIsOptInAndResidentScoped(t *testing.T) {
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
	if got := enabled.dispatchAdmissionTargets(append([]Target(nil), routes...), "other-model", ""); len(got) != 2 {
		t.Fatalf("nonresident request was removed from legacy path: %+v", got)
	}
	if got := enabled.dispatchAdmissionTargets(append([]Target(nil), routes...), "resident", "route-a"); len(got) != 1 || got[0].ID != "route-a" {
		t.Fatalf("actor admission was not restricted to its route: %+v", got)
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
