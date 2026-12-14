package workloads

import (
	"context"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestPlannerExplorationResultUpdatesDistributionImmediately(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	p := planner.Placement{ID: "trial", Model: "gemma", DecodeTPS: 20, PromptTPS: 100, Decode: capability.Distribution{Mean: 20, Spread: 20, Count: 2}, Exploration: true}
	result := m.plannerEstimates(p, nil, []capability.Record{{Speed: &capability.SpeedObservation{Model: "gemma", TargetID: "trial", Concurrency: 1, DecodeTPS: 47, Curve: true}}}, "disk")
	if result.Decode.Mean != 47 || result.Decode.Count != 1 || result.Exploration || result.Rates[1].Decode.Count != 1 {
		t.Fatal(result)
	}
	second := m.plannerEstimates(p, nil, []capability.Record{{Speed: &capability.SpeedObservation{Model: "gemma", TargetID: "trial", Concurrency: 1, DecodeTPS: 47, Curve: true}}, {Speed: &capability.SpeedObservation{Model: "gemma", TargetID: "trial", Concurrency: 1, DecodeTPS: 49, Curve: true}}}, "disk")
	if second.Decode.Count != 2 || second.Decode.Mean != 48 || second.Decode.Spread <= 0 {
		t.Fatal(second)
	}
}
func TestPlannerFreedInstanceSplitIgnoresOccupiedFreeMemory(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	n := &domain.Node{ID: "n", Accelerators: []domain.Accelerator{{ID: "n-gpu0", VRAMTotalMB: 24000, VRAMFreeMB: 731}, {ID: "n-gpu1", VRAMTotalMB: 24000, VRAMFreeMB: 16329}, {ID: "n-gpu2", VRAMTotalMB: 24000, VRAMFreeMB: 10663}}}
	if _, err := b.UpsertNode(ctx, n); err != nil {
		t.Fatal(err)
	}
	if err := b.AppendCapability(ctx, capability.Record{ID: "overhead", At: time.Now(), Kind: "load", Load: &capability.LoadObservation{Model: "other", Outcome: "loaded", Cards: []string{"n-gpu0", "n-gpu1", "n-gpu2"}, DeviceAccelerators: map[string]string{"CUDA0": "n-gpu0", "CUDA1": "n-gpu1", "CUDA2": "n-gpu2"}, Buffers: map[string]capability.Buffers{"CUDA0": {Compute: 1000}, "CUDA1": {Compute: 2000}, "CUDA2": {Compute: 3000}}}}); err != nil {
		t.Fatal(err)
	}
	spec, freed, err := m.freedInstanceParameters(ctx, domain.InstanceSpec{NodeID: "n", ModelID: "30GB", Cards: []string{"n-gpu0", "n-gpu1", "n-gpu2"}, Context: 8192, Slots: 2})
	if err != nil || len(spec.TensorSplit) != 3 {
		t.Fatal(spec, err)
	}
	for i, v := range spec.TensorSplit {
		if v != float64(24000-(i+1)*1000) {
			t.Fatal("split used occupied free memory", spec)
		}
	}
	if freed["n-gpu0"] != 23000 {
		t.Fatal(freed)
	}
}
func TestPlannerPredictionScatterHasNoSampleFloor(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	margin, count, err := m.PlannerPredictionError(ctx)
	if err != nil || margin != 0 || count != 0 {
		t.Fatal(margin, count, err)
	}
	for i, actual := range []float64{80, 120} {
		v := actual
		if err := b.SavePlannerDecision(ctx, store.PlannerDecision{ID: string(rune(65 + i)), At: time.Now(), Mode: "live", KeepMakespan: 100, PredictedMakespan: 100, ActualSeconds: &v}); err != nil {
			t.Fatal(err)
		}
	}
	margin, count, err = m.PlannerPredictionError(ctx)
	if err != nil || count != 2 || margin < .199 || margin > .201 {
		t.Fatal(margin, count, err)
	}
}
