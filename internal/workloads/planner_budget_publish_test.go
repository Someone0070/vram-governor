package workloads

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/planner"
)

// A context that exhausts its budget at a completed evaluation boundary keeps
// the database context live, just as a wall/CPU or memory stop does.
type completedEvaluationContext struct{ context.Context }

func (c completedEvaluationContext) Err() error {
	pcs := make([]uintptr, 32)
	n := runtime.Callers(2, pcs)
	frames := runtime.CallersFrames(pcs[:n])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, ".(*PassBudget).FinishUnit") {
			return context.Canceled
		}
		if !more {
			break
		}
	}
	return nil
}
func TestBudgetStoppedPassPublishesImprovedCurrentSnapshot(t *testing.T) {
	m, backing := plannerFixture(t)
	defer m.Close()
	oldAt := time.Now().Add(-time.Hour)
	m.planner.ramPlan = planner.Plan{Unplaced: []string{"old-snapshot-job"}}
	m.planner.ramPlanAt = oldAt
	ctx := completedEvaluationContext{context.Background()}
	b := planner.BeginMeasuredPass(ctx, planner.Resources{MemoryBytes: 64 << 20, CPUShare: float64(runtime.GOMAXPROCS(0))})
	if err := m.plannerPass(planner.WithPassBudget(ctx, b)); err != nil {
		t.Fatal(err)
	}
	decisions, err := backing.ListPlannerDecisions(context.Background(), time.Time{}, 100)
	if err != nil || len(decisions) != 1 {
		t.Fatalf("decisions=%d err=%v stop=%s", len(decisions), err, b.Reason())
	}
	p := decisions[0].Plan
	if p.BudgetStop != "cancelled" || p.Evaluations != 1 || p.Makespan >= decisions[0].KeepMakespan || len(p.Unplaced) != 0 || len(p.Assignments) != 7 {
		t.Fatalf("incomplete or stale publication: %+v", p)
	}
	if !m.planner.ramPlanAt.After(oldAt) || m.planner.ramPlan.BudgetStop != p.BudgetStop || m.planner.lastDigest != "" {
		t.Fatal("budget stop retained stale plan or marked unfinished exploration complete")
	}
}
