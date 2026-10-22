package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func drainFixture(t *testing.T) (*Manager, *store.MemoryStore, *plannerTestAdapter, store.PlannerAction, []*domain.Workload) {
	t.Helper()
	m, b, base := eventTestManager(t)
	t.Cleanup(m.Close)
	// Use the in-process lifecycle adapter, as in plannerExecutorFixture.
	m.nodes = nil
	ctx := context.Background()
	m.ReconcileNodeTargets(base.NodeID, map[string]struct{}{})
	adapter := newPlannerAdapter()
	m.RegisterAdapter(adapter)
	source := base
	source.ID = "cmp170-node-cmp170-llm-split"
	source.Adapter = adapter.Name()
	source.Models = []string{"gemma-4-31b-it"}
	source.ResidentModels = source.Models
	source.CompanionAcceleratorIDs = []string{"node-gpu1"}
	source.Slots = 4
	m.RegisterTarget(source)
	dest := source
	dest.ID = "cmp170-node-cmp170-llm-gpus0-1-2"
	dest.CompanionAcceleratorIDs = []string{"node-gpu1", "node-gpu2"}
	dest.Slots, dest.ResidentModels = 12, nil
	m.RegisterTarget(dest)
	adapter.resident[source.ID+"/"+source.Models[0]] = true
	if err := seedHotResidency(ctx, b, source, source.Models[0], domain.ResidencyAuto); err != nil {
		t.Fatal(err)
	}
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Add(-120 * time.Second)
	p := planner.Placement{ID: source.ID, NodeID: source.NodeID, Model: source.Models[0], Cards: targetAccelerators(source), Slots: 4, Unload: capability.Measure([]float64{0.35, 0.35}), Park: capability.Measure([]float64{0.35, 0.35})}
	q := planner.Placement{ID: dest.ID, NodeID: dest.NodeID, Model: p.Model, Cards: targetAccelerators(dest), Slots: 12, Load: capability.Measure([]float64{2, 2})}
	a := store.PlannerAction{ID: "drain-move", State: "running", StartedAt: start, Action: planner.Action{Kind: "load", Model: p.Model, To: q.ID}, Steps: []store.PlannerStep{{Kind: "unload", Placement: p}, {Kind: "load", Placement: q}}}
	var jobs []*domain.Workload
	for i, d := range []time.Duration{60 * time.Second, 80 * time.Second, 100 * time.Second, 120 * time.Second} {
		finish := start.Add(-time.Second)
		began := finish.Add(-d)
		payload, _ := json.Marshal(map[string]string{"model": p.Model})
		sample := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("history-%d", i), Adapter: source.Adapter, Payload: payload}, Status: domain.WorkloadSucceeded, StartedAt: &began, FinishedAt: &finish, CreatedAt: began, UpdatedAt: finish, Decision: domain.AdmissionDecision{TargetID: source.ID}, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{TTFTMS: 1000, CompletionTokens: 120}}}
		if _, _, err := b.CreateWorkload(ctx, sample); err != nil {
			t.Fatal(err)
		}
		job := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("stream-%d", i), Adapter: source.Adapter, Payload: payload}, Status: domain.WorkloadRunning, StartedAt: &start, CreatedAt: start, UpdatedAt: start, Decision: domain.AdmissionDecision{TargetID: source.ID}}
		created, _, err := b.CreateWorkload(ctx, job)
		if err != nil {
			t.Fatal(err)
		}
		job = created
		jobs = append(jobs, job)
		m.liveProgress.byID.Store(job.Request.ID, &liveProgress{})
		m.activePlacements[job.Request.ID] = activePlacement{workloadID: job.Request.ID, targetID: source.ID, model: p.Model}
	}
	for i := 0; i < 80; i++ {
		createEventWaiter(t, b, fmt.Sprintf("queued-%d", i), source.Adapter, p.Model)
	}
	if err := b.SavePlannerAction(ctx, a); err != nil {
		t.Fatal(err)
	}
	m.planner.active = []store.PlannerAction{a}
	return m, b, adapter, a, jobs
}

func TestPlannerMeasuredStreamDrainReplay(t *testing.T) {
	for _, kind := range []string{"unload", "park"} {
		t.Run(kind, func(t *testing.T) {
			m, b, adapter, a, jobs := drainFixture(t)
			ctx := context.Background()
			a.Steps[0].Kind = kind
			rows, err := m.progressRowsAt(ctx, a.StartedAt)
			if err != nil {
				t.Fatal(err)
			}
			w := plannerExecutorWatch{id: a.ID, since: a.StartedAt, stop: 350*time.Millisecond + m.leaseTTL}
			m.plannerDrainDeadline(ctx, a.Steps[0], rows, a.StartedAt, &w)
			if want := 120*time.Second + w.stop; w.bound != want {
				t.Fatalf("drain bound=%s want %s", w.bound, want)
			}
			source := m.targetByID(a.Steps[0].Placement.ID)
			m.planner.active = []store.PlannerAction{a}
			if !m.plannerAdmissionBlocked(source, a.Action.Model) {
				t.Fatal("source admission not fenced")
			}
			for second := 1; second <= 120; second++ {
				now := a.StartedAt.Add(time.Duration(second) * time.Second)
				for i, job := range jobs {
					if job.Status != domain.WorkloadRunning {
						continue
					}
					value, _ := m.liveProgress.byID.Load(job.Request.ID)
					value.(*liveProgress).tokens.Add(1)
					if second == 60+i*20 {
						job.Status = domain.WorkloadSucceeded
						finish := now
						job.FinishedAt = &finish
						delete(m.activePlacements, job.Request.ID)
						m.liveProgress.byID.Delete(job.Request.ID)
					}
				}
				// Estimates survive calibration history aging out during a drain.
				m.plannerDrainDeadline(ctx, a.Steps[0], jobs, now, &w)
				if !now.Before(w.deadline()) || w.stalled {
					t.Fatalf("abandoned healthy drain at %ds: %+v", second, w)
				}
				if second >= 60 && second%20 == 0 && !w.since.Equal(now) {
					t.Fatal("completion did not refresh watch")
				}
			}
			for _, job := range jobs {
				if _, err := b.UpdateWorkload(ctx, job); err != nil {
					t.Fatal(err)
				}
			}
			a.Steps[0].Kind = "unload"
			if err := b.SavePlannerAction(ctx, a); err != nil {
				t.Fatal(err)
			}
			m.planner.executorWatch = w
			result := advancePlannerTest(t, m, b)
			if result.State != "succeeded" {
				t.Fatalf("move did not complete: %+v", result)
			}
			if got := strings.Join(adapter.events, ","); got != "unload:"+source.ID+",load:"+a.Action.To {
				t.Fatal(got)
			}
		})
	}
}

func TestPlannerDrainStallAbandonsOnceAndKeepsBackoff(t *testing.T) {
	m, b, _, a, _ := drainFixture(t)
	ctx := context.Background()
	rows, err := m.progressRowsAt(ctx, a.StartedAt)
	if err != nil {
		t.Fatal(err)
	}
	w := plannerExecutorWatch{id: a.ID, since: a.StartedAt, stop: 350*time.Millisecond + m.leaseTTL}
	m.plannerDrainDeadline(ctx, a.Steps[0], rows, a.StartedAt, &w)
	bound := m.progressBound(ctx, a.Action.Model, []Target{m.targetByID(a.Steps[0].Placement.ID)}, rows)
	m.plannerDrainDeadline(ctx, a.Steps[0], rows, a.StartedAt.Add(bound), &w)
	if !w.stalled || w.deadline().After(a.StartedAt.Add(bound)) {
		t.Fatal("silent stream did not expire")
	}
	m.planner.executorWatch = w
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := m.advancePlannerActions(ctx); err != nil {
		t.Fatal(err)
	}
	history, _ := b.ListPlannerActions(ctx, false, 0)
	if len(history) != 1 || history[0].State != "abandoned" || !strings.Contains(history[0].Error, "source stream stalled") {
		t.Fatalf("not abandoned once: %+v", history)
	}
	p := a.Steps[1].Placement
	key := plannerOptionKey(p) + "/" + p.StartState
	if m.planner.unusable[key] == "" {
		t.Fatal("stall lost option backoff")
	}
	for i := 0; i < 3; i++ {
		d := store.PlannerDecision{ID: fmt.Sprint(i), Plan: planner.Plan{Holds: []planner.Hold{{Placement: p}}}}
		if err := m.acceptPlannerDecision(ctx, b, d, planner.Snapshot{}); err != nil {
			t.Fatal(err)
		}
	}
	history, _ = b.ListPlannerActions(ctx, false, 0)
	if len(history) != 1 {
		t.Fatal("backoff allowed another action")
	}
	restored := NewManager(quietLogger(), b, time.Minute)
	defer restored.Close()
	if restored.planner.unusable[key] == "" {
		t.Fatal("restart lost stall backoff")
	}
}

func TestPlannerRestoredDrainTimeoutClearsDurableBlock(t *testing.T) {
	m, b, _, a, _ := drainFixture(t)
	ctx := context.Background()
	p := a.Steps[1].Placement
	key := plannerOptionKey(p) + "/" + p.StartState
	a.State = "abandoned"
	now := time.Now().UTC()
	a.FinishedAt = &now
	a.FailureModel, a.FailedPlacement = p.Model, p.ID
	a.Action.FailedOption = &p
	a.Error = fmt.Sprintf("executor made no progress within measured bound at step 0 (unload %s on %s)", a.Action.Model, a.Steps[0].Placement.ID)
	runtime := m.PlannerRuntime()
	runtime.Failures[plannerOptionFailurePrefix+key] = 1
	if err := b.CompletePlannerAction(ctx, a, runtime); err != nil {
		t.Fatal(err)
	}
	restored := NewManager(quietLogger(), b, time.Minute)
	defer restored.Close()
	if restored.planner.unusable[key] != "" || restored.PlannerRuntime().Failures[plannerOptionFailurePrefix+key] != 0 {
		t.Fatal("legacy drain timeout still blocks destination")
	}
	persisted, err := b.GetPlannerRuntime(ctx)
	if err != nil || persisted.Failures[plannerOptionFailurePrefix+key] != 0 {
		t.Fatal("migration not persisted", err)
	}
	m.planner.executorWatch = plannerExecutorWatch{}
	a.State = "running"
	a.FinishedAt = nil
	a.Error = ""
	if err := m.abandonPlannerAction(ctx, &a); err != nil {
		t.Fatal(err)
	}
	if m.planner.unusable[key] != "" {
		t.Fatal("drain deadline created permanent exclusion")
	}
}

func TestPlannerDrainFallbackAndTokenScaling(t *testing.T) {
	m, _, _, a, jobs := drainFixture(t)
	ctx := context.Background()
	for _, tokens := range []int64{0, 60} {
		t.Run(fmt.Sprint(tokens), func(t *testing.T) {
			job := jobs[0]
			job.Request.Payload, _ = json.Marshal(map[string]any{"model": a.Action.Model, "max_tokens": 240})
			rows := []*domain.Workload{job}
			if tokens > 0 {
				finish := a.StartedAt.Add(-time.Second)
				start := finish.Add(-60 * time.Second)
				rows = append(rows, &domain.Workload{Request: job.Request, Status: domain.WorkloadSucceeded, StartedAt: &start, FinishedAt: &finish, Decision: job.Decision, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{CompletionTokens: tokens}}})
			}
			w := plannerExecutorWatch{id: a.ID, since: a.StartedAt, stop: 350*time.Millisecond + m.leaseTTL}
			m.plannerDrainDeadline(ctx, a.Steps[0], rows, a.StartedAt, &w)
			want := 240 * time.Second
			if tokens == 0 {
				want = m.progressBound(ctx, a.Action.Model, []Target{m.targetByID(a.Steps[0].Placement.ID)}, rows)
			}
			if w.bound != want+w.stop {
				t.Fatalf("bound=%s want %s", w.bound, want+w.stop)
			}
		})
	}
}

func TestPlannerDrainRemainingAndSourceProgress(t *testing.T) {
	m, _, _, a, jobs := drainFixture(t)
	ctx := context.Background()
	rows, err := m.progressRowsAt(ctx, a.StartedAt)
	if err != nil {
		t.Fatal(err)
	}
	// Observe the move after the streams have already spent 30 seconds running.
	epoch := a.StartedAt.Add(30 * time.Second)
	w := plannerExecutorWatch{id: a.ID, since: epoch, stop: 350*time.Millisecond + m.leaseTTL}
	m.plannerDrainDeadline(ctx, a.Steps[0], rows, epoch, &w)
	if w.bound != 90*time.Second+w.stop {
		t.Fatalf("elapsed time not deducted: %s", w.bound)
	}
	// A completion and a new start on the destination cannot renew the source watch.
	other := *jobs[0]
	other.Decision.TargetID = a.Action.To
	finish := epoch.Add(time.Second)
	other.StartedAt = &finish
	other.FinishedAt = &finish
	other.Status = domain.WorkloadSucceeded
	rows = append(rows, &other)
	for _, job := range jobs {
		value, _ := m.liveProgress.byID.Load(job.Request.ID)
		value.(*liveProgress).tokens.Add(1)
	}
	m.plannerDrainDeadline(ctx, a.Steps[0], rows, finish, &w)
	if !w.since.Equal(epoch) {
		t.Fatal("unrelated work refreshed source watch")
	}
	// Progress by three streams cannot mask one silent stream.
	bound := m.progressBound(ctx, a.Action.Model, []Target{m.targetByID(a.Steps[0].Placement.ID)}, rows)
	for _, job := range jobs[1:] {
		value, _ := m.liveProgress.byID.Load(job.Request.ID)
		value.(*liveProgress).tokens.Add(1)
	}
	m.plannerDrainDeadline(ctx, a.Steps[0], rows, finish.Add(bound), &w)
	if !w.stalled {
		t.Fatal("other source streams masked a stalled stream")
	}
}
