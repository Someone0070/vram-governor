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

func TestPlannerUnknownLoadUsesMeasuredModelOrTransition(t *testing.T) {
	records := []capability.Record{}
	for _, seconds := range []float64{1, 4, 7} {
		records = append(records, capability.Record{Load: &capability.LoadObservation{Model: "gemma", TargetID: "other", Tier: "ram", Outcome: "loaded", WallSeconds: seconds}})
	}
	start := time.Now()
	finish := start.Add(6 * time.Second)
	transitions := []*domain.ResidencyTransition{{Model: "gemma", Status: domain.ResidencyTransitionSucceeded, FromTier: domain.ResidencyWarmRAM, ToTier: domain.ResidencyHotVRAM, StartedAt: &start, FinishedAt: &finish}}
	for _, evidence := range []string{"unknown", "unknown:disk"} {
		p := planner.Placement{Model: "gemma", ID: "new", LoadSeconds: -1, LoadEvidence: evidence}
		got := measuredPlannerLoad(p, records, transitions)
		if got.LoadSeconds != 4 || got.LoadEvidence != "same-model-measured-load" {
			t.Fatalf("measured model load: %+v", got)
		}
		got = measuredPlannerLoad(p, nil, transitions)
		if got.LoadSeconds != 6 || got.LoadEvidence != "residency-transition-median" {
			t.Fatalf("transition fallback: %+v", got)
		}
		got = measuredPlannerLoad(p, nil, nil)
		if got.LoadSeconds != -1 {
			t.Fatal("invented timing without measurements")
		}
	}
	views := plannerLoadViews(nil, nil, transitions, []planner.Job{{Model: "gemma"}})
	seconds, _ := planner.LoadEstimate("gemma", []string{"new"}, views, "disk")
	if seconds != 6 {
		t.Fatalf("generated candidates lose transition fallback: %v", seconds)
	}
}
func TestPlannerStatusIncludesPassExplorationWithoutDecision(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	m.planner.mu.Lock()
	m.planner.passEvaluations = 3
	m.planner.passFloorCovered = 2
	m.planner.passFloorOptions = 5
	m.planner.passBestAlternativeGain = -7
	m.planner.passAlternativeEvaluated = true
	m.planner.passStop = "wall/CPU budget"
	m.planner.mu.Unlock()
	status, err := m.PlannerStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status["evaluations"] != 3 || status["floor_covered"] != 2 || status["floor_options"] != 5 || status["best_alternative_gain"] != float64(-7) || status["alternative_evaluated"] != true || status["budget_stop"] != "wall/CPU budget" {
		t.Fatalf("status lacks pass results: %+v", status)
	}
}
