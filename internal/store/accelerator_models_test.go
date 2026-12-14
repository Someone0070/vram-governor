package store

import (
	"context"
	"testing"
	"time"
)

func TestAcceleratorModelsMemoryRoundTripAndIdempotencyReplay(t *testing.T) {
	ctx := context.Background()
	store := NewMemoryStore()
	requested := &AcceleratorModels{AcceleratorID: "gpu0", Models: []string{"qwen", "llama"}, SetBy: "admin", SetAt: time.Now().UTC()}
	first, err := store.PutAcceleratorModels(ctx, requested, "models-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.PutAcceleratorModels(ctx, &AcceleratorModels{AcceleratorID: "gpu0", Models: []string{"other"}, SetBy: "admin"}, "models-2"); err != nil {
		t.Fatal(err)
	}
	replay, err := store.PutAcceleratorModels(ctx, requested, "models-1")
	if err != nil {
		t.Fatal(err)
	}
	if !equalStrings(replay.Models, first.Models) || !replay.SetAt.Equal(first.SetAt) {
		t.Fatalf("replay=%+v first=%+v", replay, first)
	}
	if _, err := store.PutAcceleratorModels(ctx, &AcceleratorModels{AcceleratorID: "gpu0", Models: []string{"different"}, SetBy: "admin"}, "models-1"); err == nil {
		t.Fatal("expected idempotency mismatch")
	}
	got, err := store.GetAcceleratorModels(ctx, "gpu0")
	if err != nil {
		t.Fatal(err)
	}
	if !equalStrings(got.Models, []string{"other"}) {
		t.Fatalf("current models=%v", got.Models)
	}
	rows, err := store.ListAcceleratorModels(ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
}
