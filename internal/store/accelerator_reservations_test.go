package store

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestAcceleratorReservationMemoryStoreIdempotencyAndClear(t *testing.T) {
	ctx := context.Background()
	m := NewMemoryStore()
	requested := &AcceleratorReservation{AcceleratorID: "node-gpu0", Uses: []string{" Comfy ", "mining", "comfy"}, SetBy: "admin", SetAt: time.Now().UTC()}
	first, err := m.PutAcceleratorReservation(ctx, requested, "reserve-1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := m.PutAcceleratorReservation(ctx, requested, "reserve-1")
	if err != nil {
		t.Fatal(err)
	}
	if first.ReservedFor != "comfy" || len(first.Uses) != 2 || first.Uses[0] != "comfy" || first.Uses[1] != "mining" || !first.SetAt.Equal(second.SetAt) {
		t.Fatalf("idempotent result mismatch: first=%+v second=%+v", first, second)
	}
	if _, err = m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu0", Uses: []string{"llm"}, SetBy: "admin"}, "reserve-1"); err == nil {
		t.Fatal("reused key with different value succeeded")
	}
	if _, err = m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu0", ReservedFor: "none", SetBy: "admin"}, "clear-1"); err != nil {
		t.Fatal(err)
	}
	got, err := m.GetAcceleratorReservation(ctx, "node-gpu0")
	if err != nil || got.ReservedFor != "none" {
		t.Fatalf("cleared row=%+v err=%v", got, err)
	}
	if got.Uses == nil || len(got.Uses) != 0 {
		t.Fatalf("empty uses should be an explicit any-work set: %#v", got.Uses)
	}
	legacy, err := m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu1", ReservedFor: " MINING ", SetBy: "admin"}, "legacy-mining")
	if err != nil || legacy.ReservedFor != "mining" || len(legacy.Uses) != 1 || legacy.Uses[0] != "mining" {
		t.Fatalf("legacy mapping to uses: %+v, %v", legacy, err)
	}
	legacy, err = m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu2", ReservedFor: "none", SetBy: "admin"}, "legacy-none")
	if err != nil || legacy.ReservedFor != "none" || len(legacy.Uses) != 0 {
		t.Fatalf("legacy none mapping: %+v, %v", legacy, err)
	}
	legacy, err = m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu3", ReservedFor: "llm", SetBy: "admin"}, "legacy-llm")
	if err != nil || legacy.ReservedFor != "llm" || len(legacy.Uses) != 1 || legacy.Uses[0] != "llm" {
		t.Fatalf("legacy llm mapping: %+v, %v", legacy, err)
	}
	derived, err := m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu4", Uses: []string{"speech", "comfy", "llm", "mining"}, SetBy: "admin"}, "derived-llm")
	if err != nil || derived.ReservedFor != "llm" {
		t.Fatalf("llm did not take precedence for legacy field: %+v, %v", derived, err)
	}
	if _, err := m.PutAcceleratorReservation(ctx, &AcceleratorReservation{AcceleratorID: "node-gpu5", Uses: []string{"bogus"}, SetBy: "admin"}, "unknown"); err == nil || !strings.Contains(err.Error(), "llm, comfy, speech, or mining") {
		t.Fatalf("unknown use error should list all allowed values: %v", err)
	}
}

// Postgres returns uses as array_to_string(uses, ','): pgx's database/sql
// driver cannot scan text[] into []string.
func TestUsesColumnScan(t *testing.T) {
	for _, tc := range []struct {
		src  any
		want []string
	}{{"comfy,mining", []string{"comfy", "mining"}}, {"", []string{}}, {nil, []string{}}, {[]byte("llm"), []string{"llm"}}} {
		var got []string
		if err := (*usesColumn)(&got).Scan(tc.src); err != nil {
			t.Fatal(err)
		}
		if strings.Join(got, "|") != strings.Join(tc.want, "|") || got == nil {
			t.Fatalf("Scan(%v) = %q, want %q", tc.src, got, tc.want)
		}
	}
}
