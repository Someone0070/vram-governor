package workloads

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestQueuedModelsByNodeListsWaitingWorkSoonestFirst(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	mgr.RegisterAdapter(NewMockAdapter())
	mgr.RegisterTarget(Target{ID: "triple", Adapter: "mock", NodeID: "cmp170", Enabled: true, ModelPools: map[string]ModelPool{"27b": {PoolTokens: 1}}})
	mgr.RegisterTarget(Target{ID: "gpu0", Adapter: "mock", NodeID: "cmp170", Enabled: true, ModelPools: map[string]ModelPool{"4b": {PoolTokens: 1}, "14b": {PoolTokens: 1}}})
	mgr.RegisterTarget(Target{ID: "elsewhere", Adapter: "mock", NodeID: "other", Enabled: true, ModelPools: map[string]ModelPool{"4b": {PoolTokens: 1}}})
	base := time.Now().Add(-time.Hour)
	for i, job := range []struct {
		model  string
		status domain.WorkloadStatus
	}{{"14b", domain.WorkloadRunning}, {"27b", domain.WorkloadQueued}, {"4b", domain.WorkloadWaiting}, {"27b", domain.WorkloadQueued}, {"gone", domain.WorkloadQueued}, {"4b", domain.WorkloadSucceeded}} {
		payload, _ := json.Marshal(map[string]string{"model": job.model})
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: job.model + string(rune('a'+i)), Payload: payload}, Status: job.status, CreatedAt: base.Add(time.Duration(i) * time.Minute)}
		if _, _, err := backing.CreateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	hints := mgr.QueuedModelsByNode(ctx)
	if got := hints["cmp170"]; len(got) != 3 || got[0] != "27b" || got[1] != "4b" || got[2] != "14b" {
		t.Fatalf("cmp170: %v (want queued 27b, waiting 4b, then running 14b)", got)
	}
	if got := hints["other"]; len(got) != 1 || got[0] != "4b" {
		t.Fatalf("other node: %v", got)
	}
}
