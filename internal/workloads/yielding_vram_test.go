package workloads

import (
	"context"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func yieldingVRAMFixture(t *testing.T) (*Manager, *store.MemoryStore, Target) {
	t.Helper()
	backing := store.NewMemoryStore()
	node := &domain.Node{
		ID:              "n",
		SchedulingState: domain.SchedulingEnabled,
		Desired:         domain.Desired{SchedulingEnabled: true},
		Observed:        domain.Observed{Connectivity: domain.ConnectivityConnected, Ready: true},
		Accelerators:    []domain.Accelerator{{ID: "n-gpu0", NodeID: "n", VRAMTotalMB: 32607, VRAMFreeMB: 30565}},
	}
	if _, err := backing.UpsertNode(context.Background(), node); err != nil {
		t.Fatal(err)
	}
	m := NewManager(quietLogger(), backing, time.Second)
	t.Cleanup(m.Close)
	m.SetNodeStore(backing)
	target := Target{ID: "comfy", NodeID: "n", Adapter: "comfy", AcceleratorID: "n-gpu0", Models: []string{"workflow"}, Enabled: true, StandaloneVRAMMB: 31500, StandaloneVRAMVerified: true}
	m.RegisterTarget(target)
	return m, backing, target
}

func observeYieldingFixture(m *Manager, yielding bool) {
	now := time.Now().Add(-time.Millisecond)
	m.ObserveRuntimeVRAM("n", []RuntimeVRAMObservation{
		{TargetID: "llm", AcceleratorID: "n-gpu0", Model: "llm", PID: 100, VRAMUsedMB: 1016, SampledAt: now},
		{AcceleratorID: "n-gpu0", PID: 200, VRAMUsedMB: 1026, Yielding: yielding, SampledAt: now},
	})
}

func TestPlannerCreditsYieldingFillerVRAM(t *testing.T) {
	m, _, _ := yieldingVRAMFixture(t)
	if err := m.SetPlannerRuntime(context.Background(), "live", []string{"llm", "comfy:comfy"}); err != nil {
		t.Fatal(err)
	}
	background := planner.Placement{ID: "native", NodeID: "n", Model: "comfy:*", RuntimeClass: "comfy", ControlUnavailable: "native runtime cannot reclaim", Cards: []string{"n-gpu0"}}
	live := planner.Placement{ID: "llm", NodeID: "n", Model: "llm", Cards: []string{"n-gpu0"}}
	candidate := planner.Placement{ID: "comfy", NodeID: "n", Model: "workflow", RuntimeClass: "comfy", Cards: []string{"n-gpu0"}, VRAMMiB: map[string]float64{"n-gpu0": 31698}}
	snapshot := planner.Snapshot{
		Nodes:      []planner.Node{{ID: "n", Cards: []planner.Card{{ID: "n-gpu0", TotalMiB: 32607, FreeMiB: 30565}}}},
		Placements: []planner.Placement{background, live},
		Candidates: []planner.Placement{candidate},
		Jobs:       []planner.Job{{ID: "job", Model: candidate.Model, TargetID: candidate.ID}},
	}

	observeYieldingFixture(m, true)
	eligible := m.plannerEligibleSnapshot(snapshot)
	if len(eligible.Candidates) != 1 || eligible.Nodes[0].Cards[0].ReservedMiB != 0 {
		t.Fatalf("yielding filler blocked 5090 candidate: %+v", eligible)
	}

	observeYieldingFixture(m, false)
	filtered := m.plannerEligibleSnapshot(snapshot)
	if len(filtered.Candidates) != 0 || filtered.Nodes[0].Cards[0].ReservedMiB != 1026 {
		t.Fatalf("unattributed process was treated as reclaimable: %+v", filtered)
	}
	if len(m.planner.candidateStatus.Removed) == 0 || !strings.Contains(m.planner.candidateStatus.Removed[0].Reason, "measured unreclaimable allocation") {
		t.Fatalf("missing unreclaimable-memory reason: %+v", m.planner.candidateStatus)
	}
}

func TestYieldingVRAMAppliesToLiveAdmissionChecks(t *testing.T) {
	for _, tc := range []struct {
		name  string
		check func(context.Context, *Manager, Target) bool
	}{
		{"inventory", func(ctx context.Context, m *Manager, target Target) bool {
			return m.inventoryBlocker(ctx, target, Requirements{EstimatedVRAMMB: 31500}) == ""
		}},
		{"background_load", func(ctx context.Context, m *Manager, target Target) bool {
			ready, err := m.plannerBackgroundLoadReady(ctx, planner.Placement{ID: "load", NodeID: target.NodeID, Cards: []string{target.AcceleratorID}, VRAMMiB: map[string]float64{target.AcceleratorID: 31500}})
			return err == nil && ready
		}},
		{"final_load_guard", func(ctx context.Context, m *Manager, target Target) bool {
			return m.progressFreeMemory(ctx, target, "workflow") == nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, _, target := yieldingVRAMFixture(t)
			observeYieldingFixture(m, true)
			if !tc.check(context.Background(), m, target) {
				t.Fatal("yielding filler memory was not credited")
			}
			observeYieldingFixture(m, false)
			if tc.check(context.Background(), m, target) {
				t.Fatal("unattributed process memory was credited")
			}
		})
	}
}
