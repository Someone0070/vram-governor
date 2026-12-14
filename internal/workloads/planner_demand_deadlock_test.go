package workloads

import (
	"context"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestPlannerDemandGuardRejectsIncidentShape(t *testing.T) {
	now := time.Now().UTC()
	job := planner.Job{ID: "queued-10k", Model: "gemma-4-31b", Context: 10_000, PromptTokens: 9_000, OutputTokens: 1_000, QueuedAt: now}
	p := planner.Placement{ID: "candidate", NodeID: "cmp170", Model: job.Model, Cards: []string{"cmp170-gpu4"}, Context: 131_072, MaxContext: 22, Slots: 2, DecodeTPS: 20, PromptTPS: 1000, LoadSeconds: 1}
	s := filterPlannerDemand(planner.Snapshot{Jobs: []planner.Job{job}, Candidates: []planner.Placement{p}})
	if len(s.Candidates) != 0 || len(s.Removed) != 1 {
		t.Fatalf("underfit candidate was not filtered: candidates=%+v removed=%+v", s.Candidates, s.Removed)
	}
	if got := s.Removed[0].Reason; got == "" || !containsString([]string{got}, "max request tokens 22 cannot admit any queued job (smallest queued-10k requires 10000 tokens)") {
		t.Fatalf("unexpected removal reason %q", got)
	}
	plan := planner.Search(s)
	for _, action := range plan.Actions {
		if action.Kind == "load" || action.Kind == "start_instance" {
			t.Fatalf("planner attempted to create underfit candidate: %+v", plan)
		}
	}
}

func TestPlannerDemandGuardKeepsPlacementWhenAnyQueuedJobFits(t *testing.T) {
	// an oversized job first in line must not hide the placement from the
	// small jobs queued behind it
	now := time.Now().UTC()
	big := planner.Job{ID: "huge", Model: "gemma-4-31b", Context: 200_000, PromptTokens: 199_000, OutputTokens: 1_000, QueuedAt: now.Add(-time.Minute)}
	small := planner.Job{ID: "small", Model: "gemma-4-31b", Context: 4_000, PromptTokens: 3_500, OutputTokens: 500, QueuedAt: now}
	p := planner.Placement{ID: "candidate", NodeID: "cmp170", Model: big.Model, Cards: []string{"cmp170-gpu4"}, Context: 131_072, MaxContext: 65_536, Slots: 2, DecodeTPS: 20, PromptTPS: 1000, LoadSeconds: 1}
	s := filterPlannerDemand(planner.Snapshot{Jobs: []planner.Job{big, small}, Candidates: []planner.Placement{p}})
	if len(s.Candidates) != 1 || len(s.Removed) != 0 {
		t.Fatalf("placement that fits a queued job was filtered: candidates=%+v removed=%+v", s.Candidates, s.Removed)
	}
}

func TestPlannerDemandGuardReportsUnderfitResidentAndPreservesLimit(t *testing.T) {
	job := planner.Job{ID: "queued", Model: "gemma-4-31b", Context: 10_000, QueuedAt: time.Now()}
	instance := &domain.ModelInstance{TargetID: "resident", NodeID: "cmp170", State: "ready", Spec: domain.InstanceSpec{ModelID: job.Model, Context: 131_072, Slots: 2, MaxRequestTokens: 22}}
	p := plannerPlacementFromInstance(instance)
	s := filterPlannerDemand(planner.Snapshot{Jobs: []planner.Job{job}, Placements: []planner.Placement{p}})
	if len(s.Placements) != 1 || len(s.Removed) != 1 || s.Removed[0].ID != p.ID {
		t.Fatalf("resident demand diagnostic missing or placement hidden: %+v", s)
	}
	maxRequest := instance.Spec.MaxRequestTokens
	if maxRequest != p.MaxContext {
		t.Fatalf("snapshot limit was widened: instance max=%d placement max=%d", maxRequest, p.MaxContext)
	}
	p.SpeedUnknown, p.LoadingSeconds = true, -1
	keep := planner.Keep(planner.Snapshot{Jobs: []planner.Job{job}, Placements: []planner.Placement{p}})
	if len(keep.Holds) != 0 {
		t.Fatalf("planner kept an underfit resident through the unknown-speed safety path: %+v", keep)
	}
}

func TestPlannerDeadlockBreakerUsesQueueAgeAndSkipsAdmittedInstances(t *testing.T) {
	now := time.Now().UTC()
	created := now.Add(-time.Minute)
	instance := &domain.ModelInstance{ID: "underfit", TargetID: "instance-target", NodeID: "cmp170", State: "ready", CreatedAt: created, Spec: domain.InstanceSpec{ModelID: "gemma-4-31b", Context: 131_072, Slots: 2, MaxRequestTokens: 22}}
	queued := planner.Job{ID: "queued", Model: instance.Spec.ModelID, Context: 10_000, QueuedAt: created}
	s := planner.Snapshot{Jobs: []planner.Job{queued}}
	if got := plannerDeadlockInstances(s, []*domain.ModelInstance{instance}, now, 30*time.Second); len(got) != 1 || got[0].ID != instance.ID {
		t.Fatalf("stuck instance not selected after bound: %+v", got)
	}
	if got := plannerDeadlockInstances(s, []*domain.ModelInstance{instance}, created.Add(10*time.Second), 30*time.Second); len(got) != 0 {
		t.Fatalf("instance selected before bounded wait: %+v", got)
	}
	running := queued
	running.Running, running.PlacementID = true, instance.TargetID
	if got := plannerDeadlockInstances(planner.Snapshot{Jobs: []planner.Job{running}}, []*domain.ModelInstance{instance}, now, 30*time.Second); len(got) != 0 {
		t.Fatalf("instance with admitted work selected: %+v", got)
	}
}

func TestPlannerDeadlockRetiresThroughStopInstanceAndRecordsDecision(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	defer m.Close()
	spec := domain.InstanceSpec{NodeID: "cmp170", ModelID: "gemma-4-31b", Cards: []string{"cmp170-gpu4"}, Context: 131_072, Slots: 2, MaxRequestTokens: 22, ModelPath: "/model.gguf", Devices: []string{"CUDA0"}, TensorSplit: []float64{1}}
	instance, err := backing.CreateInstance(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	instance.State = "ready"
	instance.CreatedAt = time.Now().Add(-time.Minute)
	if err := backing.UpdateInstance(ctx, instance, instance.Revision); err != nil {
		t.Fatal(err)
	}
	job := planner.Job{ID: "queued", Model: spec.ModelID, Context: 10_000, QueuedAt: time.Now().Add(-time.Minute)}
	retired, err := m.retirePlannerDeadlocks(ctx, backing, planner.Snapshot{Jobs: []planner.Job{job}})
	if err != nil || !retired {
		t.Fatalf("retired=%t err=%v", retired, err)
	}
	got, err := backing.GetInstance(ctx, instance.ID)
	if err != nil || got.DesiredState != "stopped" || got.State != "draining" {
		t.Fatalf("instance did not enter normal stop path: %+v err=%v", got, err)
	}
	decisions, err := backing.ListPlannerDecisions(ctx, time.Time{}, 10)
	if err != nil || len(decisions) != 1 || len(decisions[0].Actions) != 1 || decisions[0].Actions[0].Kind != "unload" || len(decisions[0].JobIDs) != 1 {
		t.Fatalf("deadlock decision was not recorded: %+v err=%v", decisions, err)
	}
}
