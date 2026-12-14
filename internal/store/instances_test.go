package store

import (
	"context"
	"testing"
	"vram-governor/internal/domain"
)

func TestInstanceStoreGenerationsAndCAS(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	spec := domain.InstanceSpec{NodeID: "n", ModelID: "m", ModelPath: "/m.gguf", Cards: []string{"n-gpu0"}, Devices: []string{"CUDA0"}, TensorSplit: []float64{1}, Context: 4096, Slots: 1}
	first, err := s.CreateInstance(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.CreateInstance(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == second.ID || second.Generation != first.Generation+1 {
		t.Fatal("instance generation did not advance")
	}
	stale := copyInstance(first)
	first.State = "starting"
	if err = s.UpdateInstance(ctx, first, first.Revision); err != nil {
		t.Fatal(err)
	}
	stale.State = "ready"
	if s.UpdateInstance(ctx, stale, stale.Revision) == nil {
		t.Fatal("stale observation accepted")
	}
	rows, _ := s.ListInstances(ctx)
	rows[0].Spec.Cards[0] = "corrupted"
	fresh, _ := s.GetInstance(ctx, first.ID)
	if fresh.Spec.Cards[0] != "n-gpu0" {
		t.Fatal("caller mutated stored spec")
	}
}
