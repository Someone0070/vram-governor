package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// flakyObserveAdapter fails its first observations like a dropped tunnel to
// the managed Comfy harness, then reports the finished run.
type flakyObserveAdapter struct {
	*MockAdapter
	failures atomic.Int32
}

func (a *flakyObserveAdapter) Name() string { return "comfy" }

func (a *flakyObserveAdapter) Observe(ctx context.Context, req domain.WorkloadRequest, plan *domain.ExecutionPlan, h *domain.ExecutionHandle, target Target) (Observation, error) {
	if a.failures.Add(-1) >= 0 {
		return Observation{}, errors.New("managed Comfy transport failed: connection refused")
	}
	return a.MockAdapter.Observe(ctx, req, plan, h, target)
}

// A transient observe failure must not fail (or strand) a job the backend
// finished: a Pixal3D job stayed "running" for good after one (2026-11-26).
func TestTransientObserveFailureStillCompletesTheJob(t *testing.T) {
	grace, delay := observeFailureGrace, observeRetryDelay
	observeFailureGrace, observeRetryDelay = time.Minute, 10*time.Millisecond
	defer func() { observeFailureGrace, observeRetryDelay = grace, delay }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	adapter := &flakyObserveAdapter{MockAdapter: NewMockAdapter()}
	adapter.failures.Store(2)
	mgr.RegisterAdapter(adapter)
	mgr.RegisterTarget(Target{ID: "comfy", Adapter: "comfy", Endpoint: "in-process", Enabled: true})
	mgr.Start(ctx)
	row, _, err := mgr.Submit(ctx, domain.WorkloadRequest{OwnerID: "owner", PrincipalID: "principal", Adapter: "comfy", Payload: json.RawMessage(`{"ok":true}`)})
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	defer waitCancel()
	finished, err := mgr.Wait(waitCtx, row.Request.ID)
	if err != nil || finished.Status != domain.WorkloadSucceeded {
		t.Fatalf("job after two failed observations: status=%v err=%v error=%q", finished.Status, err, finished.Error)
	}
	if adapter.failures.Load() > -1 {
		t.Fatalf("observe was not retried past the failures (counter %d)", adapter.failures.Load())
	}
}

// A llama.cpp or speech run dies with its connection: no grace there.
func TestObserveGraceOnlyForBackendsThatOutliveTheConnection(t *testing.T) {
	if !observeOutlivesConnection(Target{Adapter: "comfy"}) || observeOutlivesConnection(Target{Adapter: "llamacpp"}) || observeOutlivesConnection(Target{Adapter: "speech"}) {
		t.Fatal("grace must apply to comfy only")
	}
}
