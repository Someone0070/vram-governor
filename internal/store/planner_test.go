package store

import (
	"context"
	"testing"
	"time"
)

func TestPlannerDecisionsCopyHistoryAndScore(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	at := time.Now().UTC()
	for _, id := range []string{"a", "b"} {
		d := PlannerDecision{ID: id, At: at, PredictedMakespan: 10, Reasons: []string{"reason"}, JobIDs: []string{"j"}}
		if err := s.SavePlannerDecision(ctx, d); err != nil {
			t.Fatal(err)
		}
		d.Reasons[0] = "mutated"
	}
	rows, err := s.ListPlannerDecisions(ctx, at, 1)
	if err != nil || len(rows) != 1 || rows[0].ID != "b" || rows[0].Reasons[0] != "reason" {
		t.Fatalf("%+v %v", rows, err)
	}
	rows[0].JobIDs[0] = "mutated"
	if err := s.ScorePlannerDecision(ctx, "b", at.Add(12*time.Second), 12, 0); err != nil {
		t.Fatal(err)
	}
	pending, _ := s.ListPendingPlannerDecisions(ctx)
	if len(pending) != 1 || pending[0].ID != "a" {
		t.Fatal(pending)
	}
	rows, _ = s.ListPlannerDecisions(ctx, at, 2)
	if *rows[0].PredictionErrorSeconds != 2 || rows[0].JobIDs[0] != "j" {
		t.Fatal(rows)
	}
	if err := s.ScorePlannerDecision(ctx, "b", at, 99, 1); err != nil {
		t.Fatal(err)
	}
	rows, _ = s.ListPlannerDecisions(ctx, at, 2)
	if *rows[0].ActualSeconds != 12 {
		t.Fatal("score not idempotent")
	}
}
