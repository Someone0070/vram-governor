package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestPlannerConsolidatesProduction27BQueue(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Minute)
	defer m.Close()
	cards := []string{"ct200-gpu0", "ct200-gpu1", "ct200-gpu2"}
	node := &domain.Node{ID: "ct200", SchedulingState: domain.SchedulingEnabled, Desired: domain.Desired{SchedulingEnabled: true}, Observed: domain.Observed{Ready: true, Connectivity: domain.ConnectivityConnected}}
	for _, id := range cards {
		node.Accelerators = append(node.Accelerators, domain.Accelerator{ID: id, VRAMTotalMB: 24000, VRAMFreeMB: 24000})
	}
	if _, err := b.UpsertNode(ctx, node); err != nil {
		t.Fatal(err)
	}
	model := "qwen3.8-27b-q5_k_m"
	adapter := newPlannerAdapter()
	adapter.resident["split/"+model] = true
	m.RegisterAdapter(adapter)
	for _, v := range []struct {
		id       string
		cards    []string
		slots    int
		rate     float64
		resident bool
	}{
		{"split", cards[:2], 7, 31, true}, {"gpus0-1-2", cards, 13, 41, false},
	} {
		target := Target{ID: v.id, NodeID: node.ID, Adapter: "llamacpp", AcceleratorID: v.cards[0], CompanionAcceleratorIDs: v.cards[1:], Models: []string{model}, Enabled: true, SupportsModelLifecycle: true, ModelPools: map[string]ModelPool{model: {Slots: v.slots, PoolTokens: v.slots * 4096, MaxRequestTokens: 4096, DecodeTPS: v.rate, PromptTPS: 1000}}}
		if v.resident {
			target.ResidentModels = []string{model}
		}
		m.RegisterTarget(target)
		load := capability.LoadObservation{TargetID: v.id, NodeID: node.ID, Model: model, Cards: v.cards, Outcome: "loaded", Tier: "ram", WallSeconds: 6, MemoryIncomplete: true}
		if err := b.AppendCapability(ctx, capability.Record{ID: v.id + "-load", At: time.Now(), Kind: "load", Load: &load}); err != nil {
			t.Fatal(err)
		}
		for n := 1; n <= v.slots; n++ {
			speed := capability.SpeedObservation{TargetID: v.id, Model: model, Concurrency: n, DecodeTPS: v.rate * float64(n), PromptTPS: 1000, Curve: true}
			if err := b.AppendCapability(ctx, capability.Record{ID: fmt.Sprintf("%s-speed-%d", v.id, n), At: time.Now(), Kind: "speed", Speed: &speed}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// A busy route reports repeatedly; its samples must not evict load timings.
	for i := 0; i < 100; i++ {
		speed := capability.SpeedObservation{TargetID: "gpus0-1-2", Model: model, Concurrency: 13, DecodeTPS: 41 * 13, Curve: true}
		if err := b.AppendCapability(ctx, capability.Record{ID: fmt.Sprintf("busy-speed-%d", i), At: time.Now(), Kind: "speed", Speed: &speed}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 25; i++ {
		payload, _ := json.Marshal(map[string]any{"model": model, "max_tokens": 1024})
		if _, _, err := b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("queued-%02d", i), Adapter: "llamacpp", Payload: payload, Bounds: domain.WorkloadBounds{MaxOutput: 1024}}, Status: domain.WorkloadWaiting, CreatedAt: time.Now().Add(-time.Minute)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	s, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s = m.plannerEligibleSnapshot(s)
	if len(s.Jobs) != 25 || len(s.Placements) != 1 || s.Placements[0].ID != "split" {
		t.Fatalf("invalid production snapshot: %+v", s)
	}
	keep := planner.Keep(s)
	plan := planner.Search(s)
	if len(plan.Unplaced) != 0 || len(plan.Holds) != 1 || plan.Holds[0].Placement.ID != "gpus0-1-2" || plan.Makespan >= keep.Makespan {
		t.Fatalf("did not consolidate: keep=%+v plan=%+v", keep, plan)
	}
	d := store.PlannerDecision{ID: "consolidate-27b", At: time.Now(), Mode: "live", Plan: plan, KeepMakespan: keep.Makespan, PredictedMakespan: plan.Makespan}
	if err := m.acceptPlannerDecision(ctx, b, d, s); err != nil {
		t.Fatal(err)
	}
	action := advancePlannerTest(t, m, b)
	if action.State != "succeeded" || !containsString(adapter.events, "unload:split") || !containsString(adapter.events, "load:gpus0-1-2") {
		t.Fatalf("consolidation did not execute: %+v events=%v", action, adapter.events)
	}
}
