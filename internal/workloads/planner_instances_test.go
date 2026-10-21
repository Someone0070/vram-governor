package workloads

import (
	"context"
	"fmt"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestPlannerInstanceUsesPhase2AndReconcilesWithoutCreatingAgain(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	resolved := instanceTestResolved(3)
	resolves := 0
	starts := 0
	stops := 0
	m.SetNodeControl(func(ctx context.Context, node, command string, args map[string]any, key string) (map[string]any, error) {
		var result map[string]any
		switch command {
		case "resolve_instance":
			resolves++
			if err := instanceDecode(resolved, &result); err != nil {
				return nil, err
			}
			return result, nil
		case "start_instance":
			starts++
			var spec domain.InstanceSpec
			if err := instanceDecode(args["spec"], &spec); err != nil {
				return nil, err
			}
			if err := instanceDecode(domain.InstanceReport{ID: args["instance_id"].(string), Spec: spec, Generation: uint64(args["generation"].(float64)), State: "ready", Port: 5555, Revision: 1}, &result); err != nil {
				return nil, err
			}
			return result, nil
		case "stop_instance":
			stops++
			return map[string]any{}, nil
		default:
			return nil, fmt.Errorf("unexpected %s", command)
		}
	})
	p := planner.Placement{ID: "predicted", NodeID: "n", Model: "m", Cards: resolved.Spec.Cards, Context: 4096, MaxContext: 4096, Slots: 1}
	a := store.PlannerAction{ID: "action", StartedAt: time.Now(), Action: planner.Action{Model: "m", To: p.ID}}
	done, err := m.plannerInstanceStep(ctx, &a, p, true)
	if err != nil || done {
		t.Fatalf("%t %v", done, err)
	}
	rows, _ := b.ListInstances(ctx)
	if len(rows) != 1 {
		t.Fatal(rows)
	}
	if err = m.advanceInstance(ctx, rows[0].ID); err != nil {
		t.Fatal(err)
	}
	restored := NewManager(quietLogger(), b, time.Second)
	defer restored.Close()
	saved, _ := b.ListPlannerActions(ctx, true, 0)
	if len(saved) != 1 {
		t.Fatal(saved)
	}
	a = saved[0]
	done, err = restored.plannerInstanceStep(ctx, &a, p, true)
	if err != nil || !done || resolves != 1 || starts != 1 {
		t.Fatalf("done=%t err=%v resolves=%d starts=%d", done, err, resolves, starts)
	}
	// Even an advertised instance target must stop through Phase 2.
	p.ID = rows[0].TargetID
	restored.RegisterTarget(Target{ID: p.ID, NodeID: "n", Adapter: "llamacpp", AcceleratorID: "n-gpu0", CompanionAcceleratorIDs: []string{"n-gpu1", "n-gpu2"}, Models: []string{"m"}, Enabled: true})
	done, err = restored.plannerResidencyStep(ctx, &a, p, false)
	if err != nil || done {
		t.Fatalf("%t %v", done, err)
	}
	if err = m.advanceInstance(ctx, rows[0].ID); err != nil {
		t.Fatal(err)
	}
	done, err = restored.plannerResidencyStep(ctx, &a, p, false)
	if err != nil || !done || stops != 1 {
		t.Fatalf("done=%t err=%v stops=%d", done, err, stops)
	}
}

func TestPlannerActualLoadFailuresPreserveWorkingReplicas(t *testing.T) {
	m, b, a := plannerExecutorFixture(t)
	a.failTarget = "n-route3"
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		for n := 0; n < 2; n++ {
			if err := m.plannerPass(ctx); err != nil {
				t.Fatal(err)
			}
			pending, _ := b.ListPlannerActions(ctx, true, 0)
			if len(pending) > 0 {
				break
			}
		}
		result := advancePlannerTest(t, m, b)
		if !result.Rollback {
			t.Fatalf("%+v", result)
		}
	}
	if !m.plannerLive("27B") {
		t.Fatalf("runtime %+v", m.PlannerRuntime())
	}
	if !m.plannerResident(ctx, planner.Placement{ID: "n-route2", Model: "27B"}) {
		t.Fatal("lost working placement")
	}
	rows, _ := b.ListPlannerActions(ctx, false, 20)
	if len(rows) != 3 {
		t.Fatalf("actions %+v", rows)
	}
}

func TestPlannerExpectedGainAndStartupRestoresSteering(t *testing.T) {
	m, b, _ := plannerExecutorFixture(t)
	ctx := context.Background()
	snapshot, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	d := store.PlannerDecision{ID: "margin", At: time.Now(), Plan: planner.Search(snapshot), KeepMakespan: 100, PredictedMakespan: 80}
	if err = b.SavePlannerDecision(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err = m.acceptPlannerDecision(ctx, b, d, snapshot); err != nil {
		t.Fatal(err)
	}
	rows, _ := b.ListPlannerActions(ctx, true, 0)
	if len(rows) != 1 {
		t.Fatal("positive expected gain was refused without sample history")
	}
	d.ID = "gain"
	d.PredictedMakespan = 79
	if err = b.SavePlannerDecision(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err = m.acceptPlannerDecision(ctx, b, d, snapshot); err != nil {
		t.Fatal(err)
	}
	restored := NewManager(quietLogger(), b, time.Second)
	defer restored.Close()
	if restored.plannerPreferred("27B") != "n-route3" || !restored.plannerAdmissionBlocked(m.targetByID("n-route2"), "27B") {
		t.Fatal("startup lost steering or unfinished action fence")
	}
	if err = m.SetPlannerRuntime(ctx, "shadow", nil); err != nil {
		t.Fatal(err)
	}
	result := advancePlannerTest(t, m, b)
	if result.State != "rolled_back" {
		t.Fatalf("%+v", result)
	}
}
