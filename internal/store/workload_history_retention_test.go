package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestHistoryRetentionDeletesOnlyOldUnreferencedTerminalRows(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	finished := time.Now().UTC().Add(-8 * 24 * time.Hour)
	add := func(id string, status domain.WorkloadStatus) *domain.Workload {
		row := &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: "owner"}, Status: status, CreatedAt: finished, UpdatedAt: finished, FinishedAt: &finished}
		s.workloads[id] = row
		return row
	}
	add("old-done", domain.WorkloadSucceeded)
	add("old-failed", domain.WorkloadFailed)
	active := add("running", domain.WorkloadRunning)
	active.FinishedAt = nil
	add("recent", domain.WorkloadSucceeded).FinishedAt = ptrTime(time.Now().UTC())
	add("held", domain.WorkloadSucceeded).HeldUntil = ptrTime(time.Now().UTC().Add(time.Hour))
	add("budget-pending", domain.WorkloadSucceeded).BudgetSettlementPending = true
	leased := add("leased", domain.WorkloadSucceeded)
	s.leases["gpu"] = &domain.AcceleratorLease{WorkloadID: leased.Request.ID}
	reserved := add("budget-reserved", domain.WorkloadSucceeded)
	s.budgets[reserved.Request.ID] = &domain.BudgetReservation{WorkloadID: reserved.Request.ID, Status: domain.BudgetReserved}
	pendingNotice := add("notification-pending", domain.WorkloadSucceeded)
	s.notifications["notice"] = &domain.NotificationDelivery{ID: "notice", WorkloadID: pendingNotice.Request.ID}
	edgeParent := add("edge-parent", domain.WorkloadSucceeded)
	edgeParent.Request.PrincipalID = "principal"
	edgeParent.Request.EdgeRequestID = "edge-1"
	edgeClient := add("edge-client", domain.WorkloadWaiting)
	edgeClient.FinishedAt = nil
	edgeClient.Request.PrincipalID = "principal"
	edgeClient.Request.EdgeRequestIDs = []string{"edge-1"}
	planned := add("active-plan", domain.WorkloadSucceeded)
	s.transitionPlans["tp"] = &domain.TransitionPlan{ID: "tp", WorkloadID: planned.Request.ID, Status: domain.TransitionPlanExecuting}

	count, err := s.PruneFinishedWorkloads(ctx, time.Now().UTC().Add(-7*24*time.Hour), 500)
	if err != nil || count != 2 {
		t.Fatalf("deleted=%d err=%v, want only two unreferenced terminal rows", count, err)
	}
	for _, id := range []string{"old-done", "old-failed"} {
		if _, ok := s.workloads[id]; ok {
			t.Fatalf("eligible workload %q remains", id)
		}
	}
	for _, id := range []string{"running", "recent", "held", "budget-pending", "leased", "budget-reserved", "notification-pending", "edge-parent", "edge-client", "active-plan"} {
		if _, ok := s.workloads[id]; !ok {
			t.Fatalf("protected workload %q was deleted", id)
		}
	}
}

func TestHistoryRetentionIsBatchBounded(t *testing.T) {
	s := NewMemoryStore()
	finished := time.Now().UTC().Add(-8 * 24 * time.Hour)
	for i := 0; i < WorkloadHistoryRetentionBatchLimit+1; i++ {
		id := "old-" + time.Unix(int64(i), 0).Format("150405")
		s.workloads[id] = &domain.Workload{Request: domain.WorkloadRequest{ID: id}, Status: domain.WorkloadSucceeded, FinishedAt: &finished}
	}
	count, err := s.PruneFinishedWorkloads(context.Background(), time.Now().UTC().Add(-7*24*time.Hour), WorkloadHistoryRetentionBatchLimit+1)
	if err != nil || count != WorkloadHistoryRetentionBatchLimit || len(s.workloads) != 1 {
		t.Fatalf("deleted=%d remaining=%d err=%v", count, len(s.workloads), err)
	}
}

func TestHistoryRetentionSQLUsesFinishedIndexAndProtectsReferences(t *testing.T) {
	query := pruneFinishedWorkloadsSQL
	for _, want := range []string{
		"w.finished_at < $1", "ORDER BY w.finished_at,w.id", "LIMIT $2", "FOR UPDATE OF w SKIP LOCKED",
		"status IN ('succeeded','failed','cancelled','rejected')", "NOT EXISTS (SELECT 1 FROM accelerator_leases",
		"budget_reservations b WHERE b.workload_id=w.id AND b.status='reserved'",
		"notification_outbox n WHERE n.workload_id=w.id AND n.delivered_at IS NULL",
		"active.body->'request'->'edge_request_ids'",
		"workload_transition_plans tp WHERE tp.workload_id=w.id AND tp.status IN ('planned','executing')",
		"workload_transition_plans tp WHERE tp.victim_workload_id=w.id AND tp.status IN ('planned','executing')",
		"active.status IN ('queued','waiting','pending_approval','running')", "DELETE FROM workloads",
	} {
		if !strings.Contains(query, want) {
			t.Errorf("history retention SQL missing %q", want)
		}
	}
	if !strings.Contains(prunePlannerActionsSQL, "finished_at < $1") || !strings.Contains(prunePlannerActionsSQL, "LIMIT $2 FOR UPDATE SKIP LOCKED") {
		t.Fatalf("planner action SQL is not age-bounded and skip-locked:\n%s", prunePlannerActionsSQL)
	}
}

func TestHistoryRetentionPrunesFinishedPlannerActionsOnly(t *testing.T) {
	s := NewMemoryStore()
	s.plannerActions = make(map[string]PlannerAction)
	old := time.Now().UTC().Add(-8 * 24 * time.Hour)
	s.plannerActions["finished"] = PlannerAction{ID: "finished", FinishedAt: &old}
	s.plannerActions["pending"] = PlannerAction{ID: "pending"}
	count, err := s.PrunePlannerActions(context.Background(), time.Now().UTC().Add(-7*24*time.Hour), 500)
	if err != nil || count != 1 {
		t.Fatalf("deleted=%d err=%v, want one finished action", count, err)
	}
	if _, ok := s.plannerActions["finished"]; ok {
		t.Fatal("finished planner action remains")
	}
	if _, ok := s.plannerActions["pending"]; !ok {
		t.Fatal("pending planner action was deleted")
	}
}

func ptrTime(value time.Time) *time.Time { return &value }
