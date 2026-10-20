package workloads

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// Queued work protects a resident model only from requests that do not
// outrank it: Gemma 31B with a queued priority-10 request must not block a
// priority-50 request that needs its GPUs (that cycle stalled the rig).
func TestQueuedDemandProtectsOnlyFromLowerOrEqualPriority(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	adapter := newAdmissionLifecycleAdapter("llm")
	mgr.RegisterAdapter(adapter)
	payload, _ := json.Marshal(map[string]string{"model": "gemma-31b"})
	if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "queued-gemma", Adapter: "llm", Priority: 10, Payload: payload}, Status: domain.WorkloadQueued, CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	queued := &domain.Workload{Request: domain.WorkloadRequest{Priority: 10}}
	if !mgr.modelHasQueuedDemandAtLeast(ctx, "gemma-31b", effectiveWorkloadPriority(queued)) {
		t.Fatal("equal-ranked queued work must still protect the resident model")
	}
	higher := &domain.Workload{Request: domain.WorkloadRequest{Priority: 50}}
	if mgr.modelHasQueuedDemandAtLeast(ctx, "gemma-31b", effectiveWorkloadPriority(higher)) {
		t.Fatal("lower-ranked queued work protected the resident model from a higher-ranked request")
	}
	if !mgr.modelHasQueuedDemandAtLeast(ctx, "gemma-31b", reclaimPriority(nil)) {
		t.Fatal("a reclaim without a requesting workload must keep the old protection")
	}
}
