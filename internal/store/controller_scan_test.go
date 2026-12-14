package store

import (
	"context"
	"fmt"
	"testing"

	"vram-governor/internal/domain"
)

func TestControllerScansExcludeHistoryAndRetainRepairIntents(t *testing.T) {
	ctx := context.Background()
	backing := NewMemoryStore()
	for i, status := range []domain.WorkloadStatus{domain.WorkloadQueued, domain.WorkloadRunning, domain.WorkloadSucceeded, domain.WorkloadFailed, domain.WorkloadCancelled} {
		row := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i)}, Status: status}
		if status == domain.WorkloadFailed {
			row.BudgetCleanupToken = "cleanup"
		}
		if status == domain.WorkloadCancelled {
			row.BudgetSettlementPending = true
		}
		if _, _, err := backing.CreateWorkload(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	active, err := backing.ListControllerWorkloads(ctx)
	if err != nil || len(active) != 4 {
		t.Fatalf("controller rows=%d err=%v", len(active), err)
	}
	budget, err := backing.ListBudgetIntentWorkloads(ctx)
	if err != nil || len(budget) != 2 {
		t.Fatalf("budget rows=%d err=%v", len(budget), err)
	}
	for i, status := range []domain.ResidencyTransitionStatus{domain.ResidencyTransitionRunning, domain.ResidencyTransitionPlanned, domain.ResidencyTransitionFailed, domain.ResidencyTransitionSucceeded, domain.ResidencyTransitionSucceeded} {
		row := &domain.ResidencyTransition{ID: fmt.Sprint(i), IdempotencyKey: fmt.Sprint(i), TargetID: "a", Model: "model", Status: status, ProjectionRepairPending: i == 4}
		if _, _, err := backing.CreateResidencyTransition(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := backing.ListRecoverableResidencyTransitions(ctx, "")
	if err != nil || len(rows) != 3 {
		t.Fatalf("recovery rows=%d err=%v", len(rows), err)
	}
	rows, err = backing.ListRecoverableResidencyTransitions(ctx, "b")
	if err != nil || len(rows) != 0 {
		t.Fatalf("target filter rows=%d err=%v", len(rows), err)
	}
	rows, err = backing.ListTargetResidencyTransitions(ctx, "a", "model")
	if err != nil || len(rows) != 5 {
		t.Fatalf("target history rows=%d err=%v", len(rows), err)
	}
}
