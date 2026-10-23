package workloads

import (
	"context"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestAcceleratorReservationBlocksWholeSplitTarget(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{{AcceleratorID: "gpu0", ReservedFor: "comfy"}})
	target := Target{ID: "split", Adapter: "llamacpp", AcceleratorID: "gpu1", CompanionAcceleratorIDs: []string{"gpu0", "gpu2"}}
	if got := m.reservationBlocker(target, "llm"); got != "card gpu0 is reserved for ComfyUI" {
		t.Fatalf("blocker=%q", got)
	}
	if got := m.reservationBlocker(target, "comfy"); got != "" {
		t.Fatalf("ComfyUI blocked by its own reservation: %q", got)
	}
	clear := store.AcceleratorReservation{AcceleratorID: "gpu0", ReservedFor: "none"}
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{&clear})
	if got := m.reservationBlocker(target, "llm"); got != "" {
		t.Fatalf("unreserved target remained blocked: %q", got)
	}
}

func TestAcceleratorReservationKeepsAlternateLLMRoutesAndUnreserveRestoresAll(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	targets := []Target{
		{ID: "cmp170-llm", Adapter: "llamacpp", AcceleratorID: "gpu0"},
		{ID: "cmp170-llm-gpu1", Adapter: "llamacpp", AcceleratorID: "gpu1"},
		{ID: "cmp170-llm-gpu2", Adapter: "llamacpp", AcceleratorID: "gpu2"},
		{ID: "cmp170-llm-split", Adapter: "llamacpp", AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1"}},
		{ID: "cmp170-llm-gpus1-2", Adapter: "llamacpp", AcceleratorID: "gpu1", CompanionAcceleratorIDs: []string{"gpu2"}},
	}
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{{AcceleratorID: "gpu0", ReservedFor: "comfy"}})
	eligible, blockers := m.filterReservedTargets(targets, "llm")
	if len(eligible) != 3 || len(blockers) != 2 {
		t.Fatalf("eligible=%v blockers=%v", targetIDs(eligible), blockers)
	}
	for _, id := range targetIDs(eligible) {
		if id == "cmp170-llm" || id == "cmp170-llm-split" {
			t.Fatalf("route using gpu0 stayed eligible: %v", targetIDs(eligible))
		}
	}
	m.SetAcceleratorReservations(nil)
	eligible, blockers = m.filterReservedTargets(targets, "llm")
	if len(eligible) != len(targets) || len(blockers) != 0 {
		t.Fatalf("unreserve did not restore routes: eligible=%v blockers=%v", targetIDs(eligible), blockers)
	}
}

func targetIDs(targets []Target) []string {
	ids := make([]string, 0, len(targets))
	for _, target := range targets {
		ids = append(ids, target.ID)
	}
	return ids
}

func TestAcceleratorReservationRemovesPlannerCandidateWithReason(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	m.RegisterTarget(Target{ID: "llm-gpu0", NodeID: "node", Adapter: "llamacpp", AcceleratorID: "gpu0", Enabled: true})
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{{AcceleratorID: "gpu0", ReservedFor: "comfy"}})
	snapshot := planner.Snapshot{Candidates: []planner.Placement{{ID: "llm-gpu0", NodeID: "node", Model: "qwen", Cards: []string{"gpu0"}}}}
	filtered := m.filterPlannerCandidates(snapshot)
	if len(filtered.Candidates) != 0 {
		t.Fatalf("reserved route remained planner-eligible: %+v", filtered.Candidates)
	}
	found := false
	m.planner.mu.Lock()
	removedRows := append([]removedPlannerCandidate(nil), m.planner.candidateStatus.Removed...)
	m.planner.mu.Unlock()
	for _, removed := range removedRows {
		if strings.Contains(removed.Reason, "reserved for ComfyUI") {
			found = true
		}
	}
	if !found {
		t.Fatalf("planner removal did not explain reservation: %+v", filtered.Removed)
	}
}

func TestAcceleratorReservationLoadsAfterManagerReconstruction(t *testing.T) {
	backing := store.NewMemoryStore()
	if _, err := backing.PutAcceleratorReservation(context.Background(), &store.AcceleratorReservation{AcceleratorID: "gpu0", ReservedFor: "comfy", SetBy: "admin"}, "restart-key"); err != nil {
		t.Fatal(err)
	}
	for restart := 0; restart < 2; restart++ {
		manager := NewManager(quietLogger(), backing, time.Second)
		manager.RegisterTarget(Target{ID: "llm-gpu0", Adapter: "llamacpp", AcceleratorID: "gpu0", Enabled: true})
		if got := manager.reservationBlocker(manager.Targets()[0], "llm"); got != "card gpu0 is reserved for ComfyUI" {
			t.Fatalf("manager reconstruction %d lost reservation: %q", restart, got)
		}
	}
}
