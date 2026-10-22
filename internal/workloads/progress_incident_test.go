package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestProgressGLMOCRCapacityBusyIncidentReplay(t *testing.T) {
	for _, evidence := range []string{"store", "live", "trace_alias", "card_alias", "telemetry"} {
		t.Run(evidence, func(t *testing.T) {
			m, b, base := eventTestManager(t)
			defer m.Close()
			ctx := context.Background()
			cards := []string{"cmp170-gpu0", "cmp170-gpu1", "cmp170-gpu2"}
			if err := b.UpdateObserved(ctx, base.NodeID, func(_ *domain.Observed, as *[]domain.Accelerator) {
				*as = nil
				for _, id := range cards {
					*as = append(*as, domain.Accelerator{ID: id, VRAMTotalMB: 16000, VRAMFreeMB: 1000})
				}
			}); err != nil {
				t.Fatal(err)
			}
			m.ReconcileNodeTargets(base.NodeID, map[string]struct{}{})
			large := base
			large.ID = "cmp170-node-cmp170-llm-gpus0-1-2"
			large.AcceleratorID = cards[0]
			large.CompanionAcceleratorIDs = cards[1:]
			large.Models = []string{"qwen3.8-27b-q5_k_m"}
			large.ResidentModels = large.Models
			var ocr Target
			for _, i := range []int{2, 0} {
				ocr = base
				ocr.ID = fmt.Sprintf("cmp170-glm-gpu%d", i)
				ocr.AcceleratorID = cards[i]
				ocr.Models = []string{"glm-ocr"}
				ocr.ResidentModels = nil
				m.RegisterTarget(ocr)
			}
			// Short measured OCR load/TTFT must never matter while cards are busy.
			progressMeasuredFixture(t, m, b, ocr, "glm-ocr", time.Second, time.Millisecond)
			m.RegisterTarget(large)
			start := time.Date(2026, 10, 21, 18, 41, 0, 0, time.UTC)
			for i := 0; i < 10; i++ {
				id := fmt.Sprintf("27b-stream-%d", i)
				status, targetID := domain.WorkloadRunning, large.ID
				if evidence == "live" {
					status = domain.WorkloadWaiting
				}
				if evidence == "trace_alias" || evidence == "card_alias" {
					targetID = "retired-instance-27b"
				}
				if evidence != "telemetry" {
					_, _, err := b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: id, Adapter: base.Adapter, Payload: json.RawMessage("{\"model\":\"qwen3.8-27b-q5_k_m\"}")}, Status: status, Plan: &domain.ExecutionPlan{TargetID: targetID, AcceleratorID: map[bool]string{true: cards[0]}[evidence == "card_alias"]}, StartedAt: &start})
					if err != nil {
						t.Fatal(err)
					}
					if evidence == "live" {
						p := &liveProgress{}
						p.tokens.Store(int64(i + 1))
						m.liveProgress.byID.Store(id, p)
					}
					if evidence == "trace_alias" {
						if err := b.RecordTraceAdmission(ctx, id, store.TraceReservation{AdmittedAt: start, TargetID: targetID, AcceleratorIDs: cards, Model: large.Models[0]}); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			if evidence == "telemetry" {
				if err := b.UpdateObserved(ctx, base.NodeID, func(_ *domain.Observed, as *[]domain.Accelerator) {
					for i := range *as {
						(*as)[i].UtilizationPct = 75
					}
				}); err != nil {
					t.Fatal(err)
				}
			}
			blockers := []string{"accelerator is busy and newcomer policy does not allow sharing", "foreign resident qwen3.8-27b-q5_k_m is protected by active or queued demand"}
			for i := 0; i < 111; i++ {
				w := createEventWaiter(t, b, fmt.Sprintf("ocr-%d", i), base.Adapter, "glm-ocr")
				w.CreatedAt = start
				w.Decision.Blocker = blockers[i%len(blockers)]
				if _, err := m.replaceWorkloadCAS(ctx, w, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
					t.Fatal(err)
				}
			}
			exits, refreshes := 0, 0
			m.ConfigureProgress("", func(context.Context, string, time.Duration) error { refreshes++; return nil }, func(int) { exits++ })
			mode := m.PlannerMode()
			for at := start; !at.After(start.Add(5 * time.Minute)); at = at.Add(runtimeFailureProbeCadence) {
				if evidence == "live" {
					m.liveProgress.byID.Range(func(_, v any) bool { v.(*liveProgress).tokens.Add(1); return true })
				}
				progressTick(m, at)
			}
			found := false
			for _, s := range m.ProgressStatus() {
				if s.Model == "glm-ocr" {
					found = true
					if s.StepReached != 0 || s.State != "capacity_busy" || s.Waiting != 111 {
						t.Fatalf("false stall with %s: %+v", evidence, s)
					}
				}
			}
			if !found || exits != 0 || refreshes != 0 || m.PlannerMode() != mode {
				t.Fatalf("busy capacity triggered actions: found=%t exit=%d refresh=%d", found, exits, refreshes)
			}
			events, _ := b.ListAuditEvents(ctx, "progress-watchdog", 1000)
			if len(events) != 0 {
				t.Fatalf("busy capacity escalated: %+v", events)
			}
		})
	}
}

func TestProgressBoundP95AdmissionAndLargestResident(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	ctx, now := context.Background(), time.Now()
	var history []*domain.Workload
	for i := 1; i <= 20; i++ {
		admission := now.Add(-time.Minute)
		dispatch := admission.Add(time.Duration(i) * time.Second)
		if i == 20 {
			dispatch = admission.Add(time.Hour)
		}
		history = append(history, &domain.Workload{Request: domain.WorkloadRequest{Adapter: target.Adapter, Payload: json.RawMessage("{\"model\":\"next\"}")}, StartedAt: &admission, Execution: &domain.ExecutionHandle{StartedAt: dispatch, Performance: &domain.ExecutionPerformance{TTFTMS: 1}}})
	}
	for _, spec := range []struct {
		model      string
		load, stop time.Duration
	}{{"old", 40 * time.Second, 7 * time.Second}, {"small", 2 * time.Second, time.Second}} {
		peer := target
		peer.ID = spec.model + "-instance"
		peer.ResidentModels = []string{spec.model}
		m.RegisterTarget(peer)
		for _, phase := range []struct {
			from, to domain.ResidencyTier
			d        time.Duration
		}{{domain.ResidencyColdDisk, domain.ResidencyHotVRAM, spec.load}, {domain.ResidencyHotVRAM, domain.ResidencyColdDisk, spec.stop}} {
			finish := now.Add(phase.d)
			_, _, err := b.CreateResidencyTransition(ctx, &domain.ResidencyTransition{ID: newID("duration"), IdempotencyKey: newID("duration"), TargetID: peer.ID, Model: spec.model, FromTier: phase.from, ToTier: phase.to, Status: domain.ResidencyTransitionSucceeded, StartedAt: &now, FinishedAt: &finish})
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	want := 19*time.Second + time.Millisecond + 47*time.Second + runtimeFailureProbeCadence
	if got := m.progressBound(ctx, "next", []Target{target}, history); got != want {
		t.Fatalf("bound=%s want=%s", got, want)
	}
}

func TestProgressActionMustFinishBeforeNextBound(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Millisecond, time.Millisecond)
	createEventWaiter(t, b, "wait", target.Adapter, "old")
	started, release := make(chan struct{}), make(chan struct{})
	m.ConfigureProgress("", func(context.Context, string, time.Duration) error { close(started); <-release; return nil }, nil)
	now := time.Now()
	progressTick(m, now)
	m.checkProgress(context.Background(), now.Add(bound))
	<-started
	m.checkProgress(context.Background(), now.Add(10*bound))
	if got := m.ProgressStatus()[0].Step; got != 1 {
		t.Fatalf("in-flight action advanced to %d", got)
	}
	close(release)
	m.asyncWG.Wait()
	e := m.progress.entries[progressKey(target.Adapter, "old")]
	completed := e.lastStep
	progressTick(m, completed.Add(bound-time.Nanosecond))
	if got := m.ProgressStatus()[0].Step; got != 1 {
		t.Fatalf("advanced before completion + bound: %d", got)
	}
	progressTick(m, completed.Add(bound))
	if got := m.ProgressStatus()[0].Step; got != 2 {
		t.Fatalf("step=%d", got)
	}
	e.actionDuration = 2 * bound
	completed = e.lastStep
	progressTick(m, completed.Add(bound))
	if got := m.ProgressStatus()[0].Step; got != 2 {
		t.Fatalf("ignored measured action duration: %d", got)
	}
}

func TestProgressGlobalStreamDefersExitAndRecoveryRestoresPlanner(t *testing.T) {
	for _, evidence := range []string{"store", "live_orphan", "async_orphan"} {
		t.Run(evidence, func(t *testing.T) {
			m, b, target := eventTestManager(t)
			defer m.Close()
			ctx := context.Background()
			bound := progressMeasuredFixture(t, m, b, target, "old", time.Millisecond, time.Millisecond)
			w := createEventWaiter(t, b, "wait", target.Adapter, "old")
			before := m.PlannerRuntime()
			before.Mode = "live"
			before.ShadowModels["old"] = "previous reason"
			m.applyPlannerRuntime(before)
			if err := b.SavePlannerRuntime(ctx, before); err != nil {
				t.Fatal(err)
			}
			m.ConfigureProgress("", nil, func(int) { t.Error("exit interrupted an unrelated stream") })
			progressTick(m, time.Now())
			key := progressKey(target.Adapter, "old")
			for step := 1; step <= 4; step++ {
				progressTick(m, m.progress.entries[key].lastStep.Add(bound))
			}
			if m.PlannerMode() != "off" {
				t.Fatal("step 4 did not disable planner")
			}
			switch evidence {
			case "store":
				spare := target
				spare.ID = "unrelated"
				spare.AcceleratorID = "node-gpu1"
				spare.Models = []string{"other"}
				m.RegisterTarget(spare)
				_, _, err := b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "other", Adapter: target.Adapter, Payload: json.RawMessage("{\"model\":\"other\"}")}, Status: domain.WorkloadRunning, Plan: &domain.ExecutionPlan{TargetID: spare.ID}})
				if err != nil {
					t.Fatal(err)
				}
			case "live_orphan":
				m.liveProgress.byID.Store("orphan", &liveProgress{})
			case "async_orphan":
				m.asyncRuns.Store("orphan", asyncRunRef{})
			}
			progressTick(m, m.progress.entries[key].lastStep.Add(bound))
			for _, s := range m.ProgressStatus() {
				if s.Model == "old" && s.Step > 4 {
					t.Fatalf("exit advanced with global stream: %+v", s)
				}
			}
			m.liveProgress.byID.Delete("orphan")
			m.asyncRuns.Delete("orphan")
			// Recovery while the queue is still populated releases the planner override.
			at := time.Now().Add(time.Second)
			w.Status = domain.WorkloadRunning
			w.StartedAt = &at
			w.Plan = &domain.ExecutionPlan{TargetID: target.ID}
			if _, err := m.replaceWorkloadCAS(ctx, w, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
				t.Fatal(err)
			}
			createEventWaiter(t, b, "wait-next", target.Adapter, "old")
			progressTick(m, at)
			if m.PlannerMode() != before.Mode {
				t.Fatalf("mode=%s want=%s", m.PlannerMode(), before.Mode)
			}
			persisted, err := b.GetPlannerRuntime(ctx)
			if err != nil || persisted.Mode != before.Mode {
				t.Fatalf("durable restoration=%+v %v", persisted, err)
			}
			if got := m.PlannerRuntime().ShadowModels["old"]; got != before.ShadowModels["old"] {
				t.Fatalf("watchdog shadow reason remained: %q", got)
			}
		})
	}
}

func TestProgressRecentHistoryRetainsJobDistribution(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	ctx, now := context.Background(), time.Now()
	for i := 1; i <= 20; i++ {
		at := now.Add(-30 * time.Second)
		dispatch := at.Add(time.Duration(i) * time.Millisecond)
		if i == 20 {
			dispatch = at.Add(time.Second)
		}
		end := dispatch.Add(time.Millisecond)
		_, _, err := b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("history-%d", i), Adapter: target.Adapter, Payload: json.RawMessage("{\"model\":\"old\"}")}, Status: domain.WorkloadSucceeded, CreatedAt: at, UpdatedAt: end, StartedAt: &at, FinishedAt: &end, Execution: &domain.ExecutionHandle{StartedAt: dispatch, Performance: &domain.ExecutionPerformance{TTFTMS: 1}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		rows, err := m.progressRows(ctx)
		if err != nil {
			t.Fatal(err)
		}
		want := 20*time.Millisecond + runtimeFailureProbeCadence
		if got := m.progressBound(ctx, "old", []Target{target}, rows); got != want {
			t.Fatalf("pass %d bound=%s want=%s", i, got, want)
		}
	}
}
