package workloads

import (
	"context"
	"testing"
	"time"
	"vram-governor/internal/planner"
)

func TestPlannerInterruptedSearchDoesNotCompleteDigest(t *testing.T) {
	for _, p := range []planner.Plan{{}, {FloorComplete: true}, {Evaluations: 1}, {Evaluations: 1, FloorComplete: true, BudgetStop: "wall/CPU budget"}, {Evaluations: 1, FloorComplete: true, PredictionUnknown: true}} {
		if plannerSearchComplete(p) {
			t.Fatalf("unfinished search memoized: %+v", p)
		}
	}
	if !plannerSearchComplete(planner.Plan{Evaluations: 1, FloorComplete: true}) {
		t.Fatal("complete search cannot be memoized")
	}
}

func TestPlannerBudgetStopRetriesSameSnapshot(t *testing.T) {
	m, _ := productionPlannerSnapshot(t)
	// No queue interval deadline: isolate the injected stop from wall clock noise.
	m.planner.queueIntervals.Mean = 0
	b := planner.NewPassBudget(context.Background(), -time.Second, planner.HostResources())
	if err := m.plannerPass(planner.WithPassBudget(context.Background(), b)); err != nil {
		t.Fatal(err)
	}
	if m.planner.lastDigest != "" {
		t.Fatal("budget-limited search suppressed retry")
	}
	if m.planner.passEvaluations != 0 || m.planner.passNoSearchReason == "" {
		t.Fatalf("missing stop explanation: %+v", m.PlannerHealth())
	}
	b = planner.BeginMeasuredPass(context.Background(), planner.HostResources())
	if err := m.plannerPass(planner.WithPassBudget(context.Background(), b)); err != nil {
		t.Fatal(err)
	}
	if m.planner.passEvaluations == 0 {
		t.Fatalf("same snapshot did not retry: %+v", m.PlannerHealth())
	}
}
