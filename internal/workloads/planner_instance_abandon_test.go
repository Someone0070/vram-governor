package workloads

import (
	"context"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
)

func TestSourceJobStartsDoNotRenewInstanceStartDeadline(t *testing.T) {
	ctx := context.Background()
	m, b, s, d, _ := incidentInstanceFixture(t, false, true)
	if err := m.acceptPlannerDecision(ctx, b, d, s); err != nil {
		t.Fatal(err)
	}
	rows, _ := b.ListPlannerActions(ctx, true, 0)
	a := rows[0]
	now := time.Now()
	deadline, err := m.plannerExecutorDeadline(ctx, a, now)
	if err != nil {
		t.Fatal(err)
	}
	w, _ := b.GetWorkload(ctx, "0")
	started := a.StartedAt.Add(deadline.Sub(a.StartedAt) / 2)
	w.StartedAt = &started
	if _, err := b.UpdateWorkload(ctx, w); err != nil {
		t.Fatal(err)
	}
	after, err := m.plannerExecutorDeadline(ctx, a, started)
	if err != nil || !after.Equal(deadline) {
		t.Fatalf("source starts renewed destination deadline: %s -> %s (%v)", deadline, after, err)
	}
}

func TestAbandonedInstanceOptionRemainsBlocked(t *testing.T) {
	ctx := context.Background()
	m, b, s, d, starts := incidentInstanceFixture(t, false, true)
	if err := m.acceptPlannerDecision(ctx, b, d, s); err != nil {
		t.Fatal(err)
	}
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	instances, _ := b.ListInstances(ctx)
	if len(instances) != 1 {
		t.Fatal(instances)
	}
	if err := m.updateInstance(ctx, instances[0].ID, func(v *domain.ModelInstance) { v.LastError = "start command transport awaiting node acknowledgement" }); err != nil {
		t.Fatal(err)
	}
	rows, _ := b.ListPlannerActions(ctx, true, 0)
	a := rows[0]
	a.StartedAt = time.Now().Add(-time.Hour)
	if err := b.SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	m.planner.executorWatch = plannerExecutorWatch{}
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	rows, _ = b.ListPlannerActions(ctx, false, 0)
	if len(rows) != 1 || rows[0].State != "abandoned" || !strings.Contains(rows[0].Error, "awaiting node acknowledgement") {
		t.Fatal(rows)
	}
	if *starts != 0 {
		t.Fatal("deadline issued a late start")
	}
	for i := 0; i < 4; i++ {
		if len(m.filterPlannerCandidates(s).Candidates) != 1 {
			t.Fatal("abandonment exclusion lost")
		}
		if err := m.acceptPlannerDecision(ctx, b, d, s); err != nil {
			t.Fatal(err)
		}
	}
	// Pending cleanup and its lease must not look like a new node state.
	cleanup := s
	cleanup.Placements = append(append([]planner.Placement(nil), s.Placements...), d.Plan.Holds[0].Placement)
	cleanup.Placements[len(cleanup.Placements)-1].ID = instances[0].TargetID
	if len(m.filterPlannerCandidates(cleanup).Candidates) != 1 {
		t.Fatal("own cleanup reset backoff")
	}
	rows, _ = b.ListPlannerActions(ctx, false, 0)
	if len(rows) != 1 {
		t.Fatal("abandonment loop", rows)
	}
	if m.plannerAdmissionBlocked(m.targetByID(s.Placements[0].ID), s.Placements[0].Model) {
		t.Fatal("abandonment drains source")
	}
	restored := NewManager(quietLogger(), b, time.Second)
	defer restored.Close()
	for _, target := range m.Targets() {
		restored.RegisterTarget(target)
	}
	if len(restored.filterPlannerCandidates(s).Candidates) != 1 {
		t.Fatal("abandonment backoff lost on restart")
	}
}
