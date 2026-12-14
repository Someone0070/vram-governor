package workloads

import (
	"context"
	"testing"
	"time"
	"vram-governor/internal/store"
)

func TestFailedOptionBackoffSurvivesMissingActionHistory(t *testing.T) {
	ctx := context.Background()
	m, b, s, d, _ := incidentInstanceFixture(t, true, true)
	if err := m.acceptPlannerDecision(ctx, b, d, s); err != nil {
		t.Fatal(err)
	}
	advancePlannerTest(t, m, b)
	runtime, err := b.GetPlannerRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate action-history retention independently of durable planner state.
	fresh := store.NewMemoryStore()
	if err := fresh.SavePlannerRuntime(ctx, runtime); err != nil {
		t.Fatal(err)
	}
	restored := NewManager(quietLogger(), fresh, time.Second)
	defer restored.Close()
	for _, target := range m.Targets() {
		restored.RegisterTarget(target)
	}
	if len(restored.filterPlannerCandidates(s).Candidates) != 1 {
		t.Fatal("history retention erased failed-option backoff")
	}
}
