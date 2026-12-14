package workloads

import (
	"context"
	"encoding/json"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestPlannerDurableGemmaThreeCardUnknownQueuedKeep(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	cards := []string{"cmp170-node-gpu0", "cmp170-node-gpu1", "cmp170-node-gpu2"}
	node := &domain.Node{ID: "cmp170-node"}
	for _, id := range cards {
		node.Accelerators = append(node.Accelerators, domain.Accelerator{ID: id, VRAMTotalMB: 16000, VRAMFreeMB: 16000})
	}
	if _, err := b.UpsertNode(ctx, node); err != nil {
		t.Fatal(err)
	}
	instance, err := b.CreateInstance(ctx, domain.InstanceSpec{NodeID: node.ID, ModelID: "gemma-4-31b-it", ModelPath: "/gemma.gguf", Cards: cards, Devices: []string{"CUDA0", "CUDA1", "CUDA2"}, TensorSplit: []float64{1, 1, 1}, Context: 8192, Slots: 1})
	if err != nil {
		t.Fatal(err)
	}
	instance.State = "ready"
	if err = b.UpdateInstance(ctx, instance, instance.Revision); err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(map[string]any{"model": "gemma-4-31b-it", "max_tokens": 512})
	_, _, err = b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "queued", OwnerID: "owner", Adapter: "llamacpp", Payload: payload, Bounds: domain.WorkloadBounds{MaxOutput: 512}}, Status: domain.WorkloadWaiting, CreatedAt: time.Now()})
	if err != nil {
		t.Fatal(err)
	}
	s, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Placements) != 1 || !s.Placements[0].SpeedUnknown || len(s.Jobs) != 1 {
		t.Fatal(s)
	}
	p := planner.Search(s)
	if !p.PredictionUnknown || len(p.Holds) != 1 || p.Holds[0].Placement.ID != instance.TargetID {
		t.Fatal(p)
	}
	for _, a := range p.Actions {
		if a.Kind != "keep" {
			t.Fatal(a)
		}
	}
}

func TestPlannerCurvesCannotCrossModelIdentity(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	m.parkWatch.curves = map[string]map[int]*tpsStat{"target": {1: {model: "previous-model", mean: 999, count: 10, last: time.Now()}}}
	p := planner.Placement{ID: "target", Model: "new-model", Cards: []string{"n-gpu0"}, DecodeTPS: 10, PromptTPS: 100}
	got := m.plannerEstimates(p, nil, nil, "disk")
	if got.DecodeTPS != 10 || got.DecodeEvidence != 3 || len(got.Curve) != 0 {
		t.Fatal(got)
	}
	var records []capability.Record
	for i := 0; i < 3; i++ {
		records = append(records, capability.Record{Speed: &capability.SpeedObservation{Model: p.Model, TargetID: p.ID, Concurrency: 1, DecodeTPS: 20, PromptTPS: 200, Learned: true}})
	}
	got = m.plannerEstimates(p, nil, records, "disk")
	if got.DecodeTPS != 20 || got.DecodeEvidence != 1 || got.PromptEvidence != 1 {
		t.Fatal(got)
	}
}
