package api

import (
	"context"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestAdminPlannerShowsConcreteInstanceStartFailureWhenDisabled(t *testing.T) {
	s, m, cancel := testServer(t)
	defer cancel()
	ctx := context.Background()
	if err := m.SetPlannerRuntime(ctx, "off", nil); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	a := store.PlannerAction{ID: "instance-failure", State: "abandoned", StartedAt: now, FinishedAt: &now, Action: planner.Action{Model: "gemma-4-31b-it", To: "instance-12-65536"}, Error: "start_instance not issued: split still holds destination cards"}
	if err := s.workloadStore.(store.PlannerExecutorStore).SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	response := capabilityAdminRequest(t, s, "/v1/admin/planner", "admin-token", nil)
	if response.Code != 200 || !strings.Contains(response.Body.String(), a.Error) {
		t.Fatalf("failure missing: %d %s", response.Code, response.Body.String())
	}
}
