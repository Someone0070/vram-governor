package store

import (
	"context"
	"testing"
	"time"
)

func TestAcceleratorReservationMemoryStoreIdempotencyAndClear(t *testing.T) {
	ctx := context.Background()
	m := NewMemoryStore()
	requested := &AcceleratorReservation{AcceleratorID: "node-gpu0", ReservedFor: "comfy", SetBy: "admin", SetAt: time.Now().UTC()}
	first, err := m.PutAcceleratorReservation(ctx, requested, "reserve-1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := m.PutAcceleratorReservation(ctx, requested, "reserve-1")
	if err != nil {
		t.Fatal(err)
	}
	if first.ReservedFor != "comfy" || !first.SetAt.Equal(second.SetAt) {
		t.Fatalf("idempotent result mismatch: first=%+v second=%+v", first, second)
	}
	if _, err = m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu0", ReservedFor: "llm", SetBy: "admin"}, "reserve-1"); err == nil {
		t.Fatal("reused key with different value succeeded")
	}
	if _, err = m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu0", ReservedFor: "none", SetBy: "admin"}, "clear-1"); err != nil {
		t.Fatal(err)
	}
	got, err := m.GetAcceleratorReservation(ctx, "node-gpu0")
	if err != nil || got.ReservedFor != "none" {
		t.Fatalf("cleared row=%+v err=%v", got, err)
	}
}
