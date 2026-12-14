package workloads

import (
	"context"
	"testing"
	"time"
	"vram-governor/internal/domain"
)

func TestProgressSafeModeEndsOnAnyTargetProgressWithQueue(t *testing.T) {
	for _, kind := range []string{"start", "tokens", "unrelated"} {
		t.Run(kind, func(t *testing.T) {
			m, b, target := eventTestManager(t)
			defer m.Close()
			now := time.Now().UTC()
			model := "old"
			key := progressKey(target.Adapter, model)
			waiting := createEventWaiter(t, b, "waiting", target.Adapter, model)
			waiting.CreatedAt = now.Add(-time.Hour)
			if _, err := b.UpdateWorkload(context.Background(), waiting); err != nil {
				t.Fatal(err)
			}
			m.progress.entries = map[string]*progressEntry{key: {ProgressStatus: ProgressStatus{Adapter: target.Adapter, Model: model, State: "escalating", Step: 2, SafeMode: true, Since: now}, lastStep: now, lastStart: now}}
			m.progress.safe.Store(key, true)
			other := createEventWaiter(t, b, "other-target", target.Adapter, model)
			other.Plan = &domain.ExecutionPlan{TargetID: "another-route"}
			switch kind {
			case "start":
				started := now.Add(time.Second)
				other.StartedAt = &started
				other.Status = domain.WorkloadSucceeded
				other.Execution = &domain.ExecutionHandle{StartedAt: started}
			case "tokens":
				live := &liveProgress{}
				live.tokens.Store(1)
				m.liveProgress.byID.Store(other.Request.ID, live)
			case "unrelated":
				other.Request.Payload = []byte("{\"model\":\"next\"}")
				other.Status = domain.WorkloadRunning
			}
			if _, err := b.UpdateWorkload(context.Background(), other); err != nil {
				t.Fatal(err)
			}
			progressTick(m, now.Add(2*time.Second))
			if safe := m.progressSafe(target.Adapter, model); safe != (kind == "unrelated") {
				t.Fatalf("%s safe=%v", kind, safe)
			}
			if kind != "unrelated" {
				status := m.ProgressStatus()[0]
				if status.SafeMode || status.State != "progressing" || status.Waiting < 1 {
					t.Fatalf("stale status: %+v", status)
				}
				if m.progressPlannerHeld(target.ID, model) {
					t.Fatal("planner still held after progress")
				}
			}
		})
	}
}

func TestSafeModeAdmissionPrefersAvailableFasterRoute(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	target.Models = []string{"old"}
	target.ModelPools = map[string]ModelPool{"old": {Slots: 2, PoolTokens: 8192, MaxRequestTokens: 4096, DecodeTPS: 31, PromptTPS: 400}}
	m.RegisterTarget(target)
	faster := target
	faster.ID = "faster"
	faster.AcceleratorID = "node-gpu1"
	faster.CompanionAcceleratorIDs = []string{"node-gpu0"}
	faster.ModelPools = map[string]ModelPool{"old": {Slots: 4, PoolTokens: 16384, MaxRequestTokens: 4096, DecodeTPS: 41, PromptTPS: 400}}
	m.RegisterTarget(faster)
	m.SetNodeControl(func(_ context.Context, _ string, _ string, args map[string]any, _ string) (map[string]any, error) {
		return eventCommandResult(args), nil
	})
	m.progress.safe.Store(progressKey(target.Adapter, "old"), true)
	createEventWaiter(t, b, "safe-waiting", target.Adapter, "old")
	m.reconcile(context.Background())
	row, err := b.GetWorkload(context.Background(), "safe-waiting")
	if err != nil {
		t.Fatal(err)
	}
	if row.StartedAt == nil || row.Decision.TargetID != faster.ID {
		t.Fatalf("safe admission chose slow route: %+v", row)
	}
	if m.progressSafe(target.Adapter, "old") {
		t.Fatal("admission did not clear safe mode immediately")
	}
}

func TestStreamTokenImmediatelyEndsSafeMode(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	createEventWaiter(t, b, "queued", target.Adapter, "old")
	key := progressKey(target.Adapter, "old")
	m.progress.safe.Store(key, true)
	m.progress.entries = map[string]*progressEntry{key: {ProgressStatus: ProgressStatus{Adapter: target.Adapter, Model: "old", SafeMode: true, Step: 2}}}
	emit, stop := m.trackLiveProgress("elsewhere", []byte("{\"model\":\"old\"}"), func([]byte) error { return nil }, target.Adapter)
	defer stop()
	if err := emit([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"token\"}}]}\n\n")); err != nil {
		t.Fatal(err)
	}
	if m.progressSafe(target.Adapter, "old") || m.ProgressStatus()[0].SafeMode {
		t.Fatal("token delivery retained safe mode")
	}
}
