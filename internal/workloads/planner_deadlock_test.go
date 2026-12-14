package workloads

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestPlannerMixedQueueDrainDeadlockReplay(t *testing.T) {
	m, b, base := eventTestManager(t)
	defer m.Close()
	ctx := context.Background()
	m.ReconcileNodeTargets(base.NodeID, map[string]struct{}{})
	split := base
	split.ID = "cmp170-node-cmp170-llm-split"
	split.Models = []string{"gemma-4-31b-it"}
	split.ResidentModels = split.Models
	split.CompanionAcceleratorIDs = []string{"node-gpu1"}
	m.RegisterTarget(split)
	gpu2 := base
	gpu2.ID = "cmp170-node-cmp170-llm-gpu2"
	gpu2.AcceleratorID = "node-gpu2"
	gpu2.Models = []string{"glm-ocr"}
	gpu2.ResidentModels = gpu2.Models
	m.RegisterTarget(gpu2)
	for model, n := range map[string]int{"glm-ocr": 64, "qwen3.8-27b-q5_k_m": 11, "gemma-4-31b-it": 9} {
		for i := 0; i < n; i++ {
			createEventWaiter(t, b, fmt.Sprintf("%s-%d", model, i), base.Adapter, model)
		}
	}
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	p := planner.Placement{ID: split.ID, NodeID: base.NodeID, Model: split.Models[0], Cards: targetAccelerators(split)}
	q := planner.Placement{ID: "cmp170-node-instance-gemma-4-31b-it-127-10-37702", NodeID: base.NodeID, Model: p.Model, Cards: []string{"node-gpu1", "node-gpu2"}}
	a := store.PlannerAction{ID: "12:23:04", PlanID: "incident", Action: planner.Action{Kind: "load", Model: p.Model, To: q.ID}, State: "running", StartedAt: time.Now().UTC(), Steps: []store.PlannerStep{
		{Kind: "unload", Placement: p},
		{Kind: "unload", Placement: planner.Placement{ID: gpu2.ID, NodeID: base.NodeID, Model: "glm-ocr", Cards: targetAccelerators(gpu2)}},
		{Kind: "load", Placement: q, Mechanism: "instance"},
	}}
	if err := b.SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	m.planner.active = []store.PlannerAction{a}
	// A pending reservation prevents the first command from starting.
	m.activePlacements["pending"] = activePlacement{workloadID: "pending", targetID: split.ID, acceleratorID: split.AcceleratorID}
	if m.plannerAdmissionBlocked(split, p.Model) {
		t.Fatal("legacy instance intent drained source before start")
	}
	if _, err := m.plannerExecutorDeadline(ctx, a, time.Now()); err != nil {
		t.Fatal(err)
	}
	watch := m.planner.executorWatch
	if watch.bound <= 0 {
		t.Fatal("missing measured deadline")
	}
	rows, _ := b.ListPlannerActions(ctx, true, 0)
	if len(rows) != 1 || rows[0].Next != 0 {
		t.Fatalf("unexpected progress: %+v", rows)
	}
	// Advance the measured clock without sleeping or changing production tuning.
	m.planner.executorWatch.since = time.Now().Add(-watch.bound)
	if m.plannerAdmissionBlocked(split, p.Model) {
		t.Fatal("expired executor still fences admission before its next poll")
	}
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	rows, _ = b.ListPlannerActions(ctx, true, 0)
	all, _ := b.ListPlannerActions(ctx, false, 0)
	if len(rows) != 0 || len(all) != 1 || all[0].State != "abandoned" || !strings.Contains(all[0].Error, "measured bound") {
		t.Fatalf("not abandoned: %+v", all)
	}
	if m.plannerAdmissionBlocked(split, p.Model) {
		t.Fatal("abandoned plan still drains Gemma")
	}
	delete(m.activePlacements, "pending")
	w, _ := b.GetWorkload(ctx, p.Model+"-0")
	m.tryAdmit(ctx, w)
	w, _ = b.GetWorkload(ctx, w.Request.ID)
	if w.Status != domain.WorkloadRunning {
		t.Fatalf("admission did not resume: %+v", w.Decision)
	}
}

func TestPlannerMoveDemandReclaimScope(t *testing.T) {
	m, b, old := eventTestManager(t)
	defer m.Close()
	ctx := context.Background()
	m.SetNodeControl(func(_ context.Context, _ string, _ string, args map[string]any, _ string) (map[string]any, error) {
		return eventCommandResult(args), nil
	})
	createEventWaiter(t, b, "gemma", old.Adapter, "old")
	if err := seedHotResidency(ctx, b, old, "old", domain.ResidencyAuto); err != nil {
		t.Fatal(err)
	}
	selected := old
	selected.ID = "new-route"
	selected.ResidentModels = nil
	selected.Models = []string{"next"}
	m.RegisterTarget(selected)
	a := store.PlannerAction{ID: "move", Steps: []store.PlannerStep{
		{Kind: "unload", Placement: planner.Placement{ID: old.ID, Model: "old"}},
		{Kind: "load", Placement: planner.Placement{ID: "replacement", Model: "old"}},
	}}
	m.planner.active = []store.PlannerAction{a}
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "planner-test"}}
	if _, err := m.reclaimForeignTargets(ctx, selected, w, nil); err == nil {
		t.Fatal("ordinary demand borrowed plan")
	}
	execCtx := context.WithValue(ctx, plannerExecutorContextKey{}, a.ID)
	if _, err := m.reclaimForeignTargets(execCtx, selected, w, nil); err != nil {
		t.Fatal(err)
	}
	r, _ := b.GetModelResidency(ctx, old.ID, "old")
	if r.ObservedTier == domain.ResidencyHotVRAM {
		t.Fatal("planned move queue blocked reclaim")
	}
}

func TestProgressMissingPlanResolvedBeforeIdleDecision(t *testing.T) {
	for _, source := range []string{"decision", "placement", "pending", "trace", "instance", "unknown"} {
		t.Run(source, func(t *testing.T) {
			m, b, card0 := eventTestManager(t)
			defer m.Close()
			ctx := context.Background()
			card1 := card0
			card1.ID = "gpu1"
			card1.AcceleratorID = "node-gpu1"
			m.RegisterTarget(card1)
			w := &domain.Workload{Request: domain.WorkloadRequest{ID: "running-without-plan", Adapter: card0.Adapter}, Status: domain.WorkloadRunning}
			switch source {
			case "decision":
				w.Decision.TargetID = card1.ID
			case "placement":
				m.activePlacements[w.Request.ID] = activePlacement{workloadID: w.Request.ID, targetID: card1.ID, acceleratorID: card1.AcceleratorID}
			case "pending":
				m.pendingStreams[w.Request.ID] = &pendingStream{target: card1}
			case "trace":
				if _, _, err := b.CreateWorkload(ctx, w); err != nil {
					t.Fatal(err)
				}
				if err := b.RecordTraceAdmission(ctx, w.Request.ID, store.TraceReservation{TargetID: card1.ID, AcceleratorIDs: []string{card1.AcceleratorID}, AdmittedAt: time.Now()}); err != nil {
					t.Fatal(err)
				}
			case "instance":
				v, err := b.CreateInstance(ctx, domain.InstanceSpec{NodeID: card1.NodeID, ModelID: "old", ModelPath: "/old.gguf", Devices: []string{"GPU1"}, TensorSplit: []float64{1}, Context: 1024, Slots: 1, Cards: []string{card1.AcceleratorID}})
				if err != nil {
					t.Fatal(err)
				}
				w.Decision.TargetID = v.TargetID
			}
			err := m.progressCardsIdle(ctx, card0, m.Targets(), []*domain.Workload{w}, "")
			if source == "unknown" {
				if err == nil || !strings.Contains(err.Error(), w.Request.ID) {
					t.Fatalf("unresolved work not identified: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("idle unrelated card blocked: %v", err)
			}
			if err := m.progressCardsIdle(ctx, card1, m.Targets(), []*domain.Workload{w}, ""); err == nil {
				t.Fatal("occupied card declared idle")
			}
		})
	}
}

func TestPlannerWatchdogHeldActionAndProgress(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	ctx := context.Background()
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	a := store.PlannerAction{ID: "held", State: "running", StartedAt: time.Now().UTC(), Action: planner.Action{Model: "old"}, Steps: []store.PlannerStep{
		{Kind: "unload", Placement: planner.Placement{ID: target.ID, Model: "old", Cards: targetAccelerators(target)}},
		{Kind: "load", Placement: planner.Placement{ID: "new", Model: "old", Cards: targetAccelerators(target)}},
	}}
	deadline, err := m.plannerExecutorDeadline(ctx, a, a.StartedAt)
	if err != nil {
		t.Fatal(err)
	}
	bound := deadline.Sub(a.StartedAt)
	if bound <= 0 {
		t.Fatal("no measured bound")
	}
	polled, err := m.plannerExecutorDeadline(ctx, a, a.StartedAt.Add(bound/2))
	if err != nil || !polled.Equal(deadline) {
		t.Fatalf("poll refreshed deadline: %s %v", polled, err)
	}
	a.Next++
	a.Steps[a.Next].Placement.Load = capability.Measure([]float64{2, 2})
	completedAt := a.StartedAt.Add(bound / 2)
	renewed, err := m.plannerExecutorDeadline(ctx, a, completedAt)
	if err != nil || !renewed.Equal(completedAt.Add(2*time.Second+m.leaseTTL)) {
		t.Fatalf("completed action did not refresh watchdog: %s %v", renewed, err)
	}
	// Recovery safe mode holds execution, but may not hold its drain forever.
	a.Next = 0
	a.StartedAt = time.Now().Add(-bound)
	m.planner.executorWatch = plannerExecutorWatch{}
	if err := b.SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	m.progress.safe.Store(progressKey(target.Adapter, "old"), true)
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	rows, _ := b.ListPlannerActions(ctx, true, 0)
	if len(rows) != 0 {
		t.Fatal("safe-mode hold bypassed executor watchdog")
	}
}

func TestProgressKnownOrphanStreamUsesPhysicalPlacement(t *testing.T) {
	m, _, target := eventTestManager(t)
	defer m.Close()
	m.activePlacements["park-segment"] = activePlacement{workloadID: "park-segment", targetID: "other-card", acceleratorID: "node-gpu1"}
	m.asyncRuns.Store("park-segment", asyncRunRef{})
	if err := m.progressCardsIdle(context.Background(), target, m.Targets(), nil, ""); err != nil {
		t.Fatalf("known segment on another card blocked idle load: %v", err)
	}
	other := target
	other.ID = "other-card"
	other.AcceleratorID = "node-gpu1"
	if err := m.progressCardsIdle(context.Background(), other, m.Targets(), nil, ""); err == nil {
		t.Fatal("orphan stream's occupied card declared idle")
	}
}
