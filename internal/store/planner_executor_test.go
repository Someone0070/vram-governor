package store

import (
	"context"
	"testing"
	"time"
)

func TestPlannerRuntimeAndActionJournalCopiesAndCompletion(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	v := PlannerRuntime{Mode: "live", LiveModels: []string{"27B"}, Failures: map[string]int{"27B": 2}}
	if err := s.SavePlannerRuntime(ctx, v); err != nil {
		t.Fatal(err)
	}
	v.LiveModels[0] = "changed"
	v.Failures["27B"] = 99
	got, err := s.GetPlannerRuntime(ctx)
	if err != nil || got.LiveModels[0] != "27B" || got.Failures["27B"] != 2 {
		t.Fatalf("%+v %v", got, err)
	}
	a := PlannerAction{ID: "a", PlanID: "p", State: "running", StartedAt: time.Now(), Parked: []string{"j"}}
	if err = s.SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	a.Parked[0] = "changed"
	rows, _ := s.ListPlannerActions(ctx, true, 0)
	if len(rows) != 1 || rows[0].Parked[0] != "j" {
		t.Fatal(rows)
	}
	now := time.Now()
	a = rows[0]
	a.State = "rolled_back"
	a.FinishedAt = &now
	got.Failures["27B"] = 3
	got.ShadowModels = map[string]string{"27B": "three failures"}
	if err = s.CompletePlannerAction(ctx, a, got); err != nil {
		t.Fatal(err)
	}
	rows, _ = s.ListPlannerActions(ctx, true, 0)
	if len(rows) != 0 {
		t.Fatal(rows)
	}
	recent, _ := s.ListPlannerActions(ctx, false, 20)
	runtime, _ := s.GetPlannerRuntime(ctx)
	if len(recent) != 1 || recent[0].State != "rolled_back" || runtime.Failures["27B"] != 3 {
		t.Fatalf("%+v %+v", recent, runtime)
	}
}
