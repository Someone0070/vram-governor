package workloads

import (
	"context"
	"io"
	"log/slog"
	"math"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestCapabilitySpeedRestart(t *testing.T) {
	backing := store.NewMemoryStore()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	m := NewManager(log, backing, time.Second)
	target := Target{ID: "t", ModelPools: map[string]ModelPool{"m": {DecodeTPS: 1, PromptTPS: 1}}}
	for i, decode := range []float64{20, 40, 60, 30} {
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: time.Unix(int64(i), 0).String()}, Plan: &domain.ExecutionPlan{Model: "m"}, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{DecodeTPS: decode, PromptTPS: decode * 10, CompletionTokens: 32}}}
		m.observeSpeed(w, target)
	}
	now := time.Now().UTC()
	m.parkWatch.mu.Lock()
	m.parkWatch.sampleCurveLocked("t", []curveJob{{id: "j", model: "m", written: 10, writing: true}}, now)
	m.parkWatch.sampleCurveLocked("t", []curveJob{{id: "j", model: "m", written: 50, writing: true}}, now.Add(time.Second))
	m.parkWatch.mu.Unlock()
	waitCapabilityLog(t, m)
	restarted := NewManager(log, backing, time.Second)
	a, b := m.withLearnedSpeeds(target, "m"), restarted.withLearnedSpeeds(target, "m")
	if math.Abs(a.ModelPools["m"].DecodeTPS-b.ModelPools["m"].DecodeTPS) > 1e-9 || a.ModelPools["m"].PromptTPS != b.ModelPools["m"].PromptTPS || b.ModelPools["m"].DecodeTPS <= 1 {
		t.Fatalf("before %+v after %+v", a.ModelPools, b.ModelPools)
	}
	if restarted.parkWatch.curves["t"][1].mean != 40 || restarted.parkWatch.curves["t"][1].count != 1 {
		t.Fatalf("curve not reloaded: %+v", restarted.parkWatch.curves)
	}
	rows, err := backing.ListCapability(context.Background(), store.CapabilityQuery{Kind: "speed"})
	if err != nil || len(rows) != 5 {
		t.Fatalf("rows %d %v", len(rows), err)
	}
	for _, r := range rows {
		if r.Speed.Curve && r.Speed.Model != "m" {
			t.Fatal("curve lost model")
		}
	}
}
func TestCapabilitySharedSpeedDoesNotChangeExistingAverage(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), backing, time.Second)
	m.parkWatch.shared = map[string]time.Time{"j": time.Now()}
	m.parkWatch.peakConcurrency = map[string]int{"j": 4}
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "j"}, Plan: &domain.ExecutionPlan{Model: "m"}, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{PromptTPS: 50, DecodeTPS: 10, CompletionTokens: 20}}}
	m.observeSpeed(w, Target{ID: "t"})
	if len(m.speeds.byKey) != 0 {
		t.Fatal("shared speed learned")
	}
	waitCapabilityLog(t, m)
	rows, _ := backing.ListCapability(context.Background(), store.CapabilityQuery{})
	if len(rows) != 1 || rows[0].Speed.Concurrency != 4 || rows[0].Speed.Learned {
		t.Fatal(rows)
	}
}

func waitCapabilityLog(t *testing.T, m *Manager) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		m.capabilityLog.mu.Lock()
		idle := !m.capabilityLog.running && len(m.capabilityLog.queue) == 0
		m.capabilityLog.mu.Unlock()
		if idle {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("capability writes did not drain")
}
