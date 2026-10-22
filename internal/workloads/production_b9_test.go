package workloads

import (
	"context"
	"encoding/json"
	"testing"
	"time"
	"vram-governor/internal/domain"
)

func TestB9Replay1250FastRouteGate(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	start := time.Date(2026, 10, 22, 12, 40, 20, 0, time.UTC)
	m.startedAt = start
	target.Models = []string{"glm-ocr"}
	target.ResidentModels = nil
	m.RegisterTarget(target)
	job := createEventWaiter(t, b, "glm-ocr-125018", target.Adapter, "glm-ocr")
	job.CreatedAt = time.Date(2026, 10, 22, 12, 50, 18, 0, time.UTC)
	sampleEnd := job.CreatedAt.Add(-time.Second)
	sampleStart := sampleEnd.Add(-20 * time.Second)
	if _, _, err := b.CreateWorkload(context.Background(), &domain.Workload{
		Request: domain.WorkloadRequest{ID: "measured-glm", Adapter: target.Adapter, Payload: json.RawMessage(`{"model":"glm-ocr"}`)},
		Status:  domain.WorkloadSucceeded, CreatedAt: sampleStart, StartedAt: &sampleStart, FinishedAt: &sampleEnd,
		Execution: &domain.ExecutionHandle{StartedAt: sampleStart, Performance: &domain.ExecutionPerformance{TTFTMS: 20000}},
	}); err != nil {
		t.Fatal(err)
	}
	job.Decision.Blocker = "waiting for the faster route cmp170-node-cmp170-llm-gpus0-2, which shares its GPUs; cmp170-node-cmp170-llm-gpu2: model load failed"
	if _, err := m.replaceWorkloadCAS(context.Background(), job, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	// A prior waiting episode left an escalation clock behind during this
	// controller lifetime. The new 12:50:18 arrival must not inherit it.
	key := progressKey(target.Adapter, "glm-ocr")
	m.progress.entries = map[string]*progressEntry{key: {
		ProgressStatus: ProgressStatus{Adapter: target.Adapter, Model: "glm-ocr", State: "watching", Since: start, Step: 3},
		lastStep:       start, lastStart: sampleStart, completedStep: 3,
	}}
	exits := 0
	m.ConfigureProgress("", nil, func(int) { exits++ })
	for _, seconds := range []int{27, 29, 59} {
		progressTick(m, time.Date(2026, 10, 22, 12, 50, seconds, 0, time.UTC))
		for _, status := range m.ProgressStatus() {
			if status.Step != 0 {
				t.Fatalf("1250:%d escalated: %+v", seconds, status)
			}
		}
	}
	// Long after arrival, the same fast-route gate is still normal capacity.
	progressTick(m, job.CreatedAt.Add(time.Hour))
	if status := m.ProgressStatus()[0]; status.Step != 0 || status.State != "capacity_busy" {
		t.Fatalf("fast-route capacity gate escalated after a bound: %+v", status)
	}
	if exits != 0 {
		t.Fatalf("controller exited %d times", exits)
	}
}

func TestB9FreshControllerMustObserveEachBound(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Second, time.Second)
	job := createEventWaiter(t, b, "old-stall", target.Adapter, "old")
	now := time.Now().UTC()
	job.CreatedAt = now.Add(-time.Hour)
	if _, err := m.replaceWorkloadCAS(context.Background(), job, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	progressTick(m, now)
	key := progressKey(target.Adapter, "old")
	if status := m.ProgressStatus()[0]; status.Step != 0 || !status.Since.Equal(now) {
		t.Fatalf("inherited persisted age: %+v", status)
	}
	for step := 1; step <= 4; step++ {
		at := m.progress.entries[key].lastStep
		progressTick(m, at.Add(bound-time.Nanosecond))
		if got := m.ProgressStatus()[0].Step; got != step-1 {
			t.Fatalf("early step %d, want %d", got, step-1)
		}
		progressTick(m, at.Add(bound))
		if got := m.ProgressStatus()[0].Step; got != step {
			t.Fatalf("step %d, want %d", got, step)
		}
	}
}

func TestB9RecentArrivalResetsPriorEscalation(t *testing.T) {
	m, b, target := eventTestManager(t)
	defer m.Close()
	bound := progressMeasuredFixture(t, m, b, target, "old", time.Second, time.Second)
	createEventWaiter(t, b, "older", target.Adapter, "old")
	now := time.Now().UTC()
	progressTick(m, now)
	key := progressKey(target.Adapter, "old")
	for step := 1; step <= 4; step++ {
		progressTick(m, m.progress.entries[key].lastStep.Add(bound))
	}
	job := createEventWaiter(t, b, "new-arrival", target.Adapter, "old")
	arrival := m.progress.entries[key].lastStep.Add(bound)
	job.CreatedAt = arrival
	if _, err := m.replaceWorkloadCAS(context.Background(), job, workloadStatuses(domain.WorkloadWaiting), ""); err != nil {
		t.Fatal(err)
	}
	progressTick(m, arrival)
	if status := m.ProgressStatus()[0]; status.Step != 0 || status.SafeMode {
		t.Fatalf("new work inherited old escalation: %+v", status)
	}
	progressTick(m, arrival.Add(bound-time.Nanosecond))
	if status := m.ProgressStatus()[0]; status.Step != 0 {
		t.Fatalf("recent work escalated: %+v", status)
	}
}
