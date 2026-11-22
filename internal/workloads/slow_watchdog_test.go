package workloads

import (
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestSlowTargetNeedsEveryWriterFarBelowCalibration(t *testing.T) {
	target := Target{ID: "split", ModelPools: map[string]ModelPool{"27b": {DecodeTPS: 25}}}
	job := func(rate float64, measured time.Duration) slowJob {
		return slowJob{workload: &domain.Workload{Plan: &domain.ExecutionPlan{Model: "27b"}}, rate: rate, measured: measured}
	}
	if !slowTarget(target, []slowJob{job(1.1, 4*time.Minute), job(1.0, 4*time.Minute)}) {
		t.Fatal("1 tok/s against a calibrated 25 should be slow")
	}
	if slowTarget(target, []slowJob{job(1.1, 4*time.Minute), job(12, 4*time.Minute)}) {
		t.Fatal("one healthy writer means the model is fine")
	}
	if slowTarget(target, []slowJob{job(1.1, time.Minute)}) {
		t.Fatal("a minute is too short to judge")
	}
	if slowTarget(Target{ID: "x", ModelPools: map[string]ModelPool{}}, []slowJob{job(0.5, 5*time.Minute)}) {
		t.Fatal("without a calibrated speed there is nothing to compare")
	}
}

func TestSlowWatchdogConcurrencyAware(t *testing.T) {
	manager := &Manager{}
	target := Target{ID: "gpu", Slots: 4, ModelPools: map[string]ModelPool{"m": {Slots: 4, DecodeTPS: 25}}}
	jobs := func(rates ...float64) []slowJob {
		result := make([]slowJob, len(rates))
		for i, rate := range rates {
			result[i] = slowJob{workload: &domain.Workload{Plan: &domain.ExecutionPlan{Model: "m"}}, rate: rate, measured: 4 * time.Minute}
		}
		return result
	}
	if manager.slowTargetAtConcurrency(target, jobs(5, 5, 5, 5), time.Now()) {
		t.Fatal("four jobs at 0.2 of single-stream speed should not look slow")
	}
	if !manager.slowTargetAtConcurrency(target, jobs(1.25), time.Now()) {
		t.Fatal("one job at 0.05 of single-stream speed should look slow")
	}
	if !manager.slowTargetAtConcurrency(target, jobs(0.5, 0.5, 0.5, 0.5), time.Now()) {
		t.Fatal("four jobs at 0.02 of single-stream speed should look slow")
	}
}
