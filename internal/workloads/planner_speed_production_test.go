package workloads

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
	"vram-governor/internal/trace"
)

func productionPerformance(i int) domain.ExecutionPerformance {
	rows := []domain.ExecutionPerformance{
		{TTFTMS: 76854, DurationMS: 234625, PromptTokens: 3715, CompletionTokens: 1179, PromptTPS: 15.83, DecodeTPS: 5.03, TotalTPS: 20.86, Source: "gateway_wall_clock_live_stream"},
		{TTFTMS: 127587, DurationMS: 353550, PromptTokens: 6293, CompletionTokens: 1856, PromptTPS: 17.80, DecodeTPS: 5.25, TotalTPS: 23.05, Source: "gateway_wall_clock_live_stream"},
	}
	return rows[i]
}

func TestProductionPhaseRatesAndConcurrentDuration(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	var speeds []capability.Record
	for i := 0; i < 2; i++ {
		raw := productionPerformance(i)
		a := &HTTPAdapter{}
		start := clockSample{wall: time.Unix(0, 0), token: 1}
		first := clockSample{wall: start.wall.Add(time.Duration(raw.TTFTMS) * time.Millisecond), token: 2}
		end := clockSample{wall: start.wall.Add(time.Duration(raw.DurationMS) * time.Millisecond), token: 3}
		body := []byte(fmt.Sprintf("{\"usage\":{\"prompt_tokens\":%d,\"completion_tokens\":%d}}", raw.PromptTokens, raw.CompletionTokens))
		p := a.measuredPerformance(start, end, first, body, raw.Source)
		if math.Abs(p.PromptTPS-float64(raw.PromptTokens)*1000/raw.TTFTMS) > 1e-9 || math.Abs(p.DecodeTPS-float64(raw.CompletionTokens)*1000/(raw.DurationMS-raw.TTFTMS)) > 1e-9 {
			t.Fatal(p)
		}
		speed := capability.SpeedObservation{Model: "gemma-4-31b-it", TargetID: "split", Concurrency: 4, PromptTPS: p.PromptTPS, DecodeTPS: p.DecodeTPS}
		record := capability.Record{Speed: &speed}
		placement := m.plannerEstimates(planner.Placement{ID: "split", Model: speed.Model, Slots: 4, Context: 65536}, nil, []capability.Record{record}, "disk")
		seconds, known := planner.JobDuration(placement, float64(p.PromptTokens), float64(p.CompletionTokens), 4)
		if !known || math.Abs(seconds-raw.DurationMS/1000) > 1e-6 {
			t.Fatalf("row %d duration %v known %v", i, seconds, known)
		}
		speeds = append(speeds, record)
	}
	p := m.plannerEstimates(planner.Placement{ID: "split", Model: "gemma-4-31b-it", Slots: 4, Context: 65536}, nil, speeds, "disk")
	prompt, output := float64(3715+6293)/2, float64(1179+1856)/2
	duration, known := planner.JobDuration(p, prompt, output, 4)
	if !known || duration < 234.625 || duration > 353.550 {
		t.Fatal(duration, known)
	}
	jobs := make([]planner.Job, 32)
	for i := range jobs {
		jobs[i] = planner.Job{ID: fmt.Sprint(i), Model: p.Model, PromptTokens: prompt, OutputTokens: output}
	}
	assignments, makespan := planner.Drain(p, jobs, 0, 4)
	expected := 16 * (234.625 + 353.550) / 4
	if len(assignments) != 32 || math.Abs(makespan-expected) > math.Abs(353.550-234.625) {
		t.Fatalf("makespan %v expected approximately %v", makespan, expected)
	}
	t.Logf("mean job %.3fs; 32-job makespan %.3fs; actual summed durations / 4 %.3fs", duration, makespan, expected)
}

func TestProductionCalibrationConcurrencySurvivesTargetRefresh(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	imported, err := capability.ImportCalibration([]byte("{\"role|gpus0-1-2|gemma-4-31b-it|123|456|CUDA0:12000\":{\"slots\":12,\"tg1\":7,\"tgN\":67.3,\"pp\":1000}}"), nil)
	if err != nil || len(imported.Speeds) != 2 {
		t.Fatal(imported, err)
	}
	var records []capability.Record
	for _, s := range imported.Speeds {
		speed := s
		records = append(records, capability.Record{Speed: &speed})
	}
	p := m.plannerEstimates(planner.Placement{ID: imported.Speeds[0].TargetID, Model: "gemma-4-31b-it", DecodeTPS: 17.8, PromptTPS: 2.28, Curve: []planner.Speed{{Concurrency: 1, DecodeTPS: 7}}}, nil, records, "disk")
	found := false
	for _, s := range p.Curve {
		if s.Concurrency == 12 {
			found = true
			if math.Abs(s.DecodeTPS-67.3) > 1e-9 {
				t.Fatal(s)
			}
		}
	}
	if !found || math.Abs(p.Rates[12].Decode.Mean-67.3) > 1e-9 {
		t.Fatal(p)
	}
}

func TestProductionHistoryRepairsRatesAndPlacementSelfCheck(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	start := time.Now().Add(-time.Hour)
	var rows []*domain.Workload
	for i := 0; i < 4; i++ {
		raw := productionPerformance(i % 2)
		end := start.Add(time.Duration(raw.DurationMS) * time.Millisecond)
		rows = append(rows, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i)}, Status: domain.WorkloadSucceeded, StartedAt: &start, FinishedAt: &end, Plan: &domain.ExecutionPlan{Model: "gemma-4-31b-it", TargetID: "split"}, Execution: &domain.ExecutionHandle{Performance: &raw}})
	}
	m.rememberPlannerHistory(rows, 32)
	m.planner.mu.Lock()
	var history []trace.Record
	for _, r := range m.planner.historyRows {
		history = append(history, r)
	}
	repaired := m.repairedPlannerSpeedsLocked([]capability.Record{{ID: "speed:0", Speed: &capability.SpeedObservation{Model: "gemma-4-31b-it", TargetID: "split", Concurrency: 1, PromptTPS: 15.83, DecodeTPS: 5.03}}}, history)
	m.planner.mu.Unlock()
	if len(repaired) != 4 {
		t.Fatal(repaired)
	}
	for _, r := range repaired {
		if r.Speed.Concurrency != 4 || r.Speed.PromptTPS < 48 || r.Speed.DecodeTPS < 7 {
			t.Fatal(r)
		}
	}
	p := m.plannerEstimates(planner.Placement{ID: "split", Model: "gemma-4-31b-it", Slots: 4, Context: 65536}, nil, repaired, "disk")
	m.planner.snapshotCache = planner.Snapshot{Placements: []planner.Placement{p}}
	checks := m.plannerPlacementChecks()
	if len(checks) != 1 || checks[0].Ratio.Count != 4 || checks[0].Unknown != 0 || len(checks[0].Jobs) != 4 {
		t.Fatal(checks)
	}
	status, err := m.PlannerStatus(context.Background())
	if err != nil || status["placement_prediction_checks"] == nil {
		t.Fatal(status, err)
	}
}

func TestWallClockMissingPhaseTimingRemainsUnknown(t *testing.T) {
	for _, ttft := range []float64{0, 100, 101} {
		p := domain.ExecutionPerformance{Source: "gateway_wall_clock_live_stream", DurationMS: 100, TTFTMS: ttft, PromptTokens: 20, CompletionTokens: 10}
		normalizeWallClockPerformance(&p)
		if p.DecodeTPS != 0 {
			t.Fatal(p)
		}
		if ttft != 100 && p.PromptTPS != 0 {
			t.Fatal(p)
		}
	}
}

func TestFinishedSpeedRetainsForecastBeforeObservation(t *testing.T) {
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	raw := productionPerformance(0)
	corrected := raw
	normalizeWallClockPerformance(&corrected)
	p := planner.Placement{ID: "split", Model: "gemma-4-31b-it", Rates: map[int]planner.RateDistribution{4: {
		Prompt: capability.Measure([]float64{corrected.PromptTPS * 4}),
		Decode: capability.Measure([]float64{corrected.DecodeTPS * 4}),
	}}}
	m.planner.snapshotCache = planner.Snapshot{Placements: []planner.Placement{p}}
	m.placementMu.Lock()
	for i := 0; i < 4; i++ {
		id := fmt.Sprint(i)
		m.activePlacements[id] = activePlacement{targetID: "split"}
	}
	m.noteCapabilityConcurrencyLocked("split")
	m.placementMu.Unlock()
	start := time.Now().Add(-time.Hour)
	end := start.Add(time.Duration(raw.DurationMS) * time.Millisecond)
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "0"}, Status: domain.WorkloadSucceeded, StartedAt: &start, FinishedAt: &end, Plan: &domain.ExecutionPlan{TargetID: p.ID, Model: p.Model}, Execution: &domain.ExecutionHandle{Performance: &raw}}
	m.observeSpeed(w, Target{ID: p.ID})
	waitCapabilityLog(t, m)
	records, err := b.ListCapability(context.Background(), store.CapabilityQuery{Kind: "speed"})
	if err != nil || len(records) != 1 {
		t.Fatal(records, err)
	}
	s := records[0].Speed
	if s.Learned || s.Concurrency != 4 || math.Abs(s.PredictedSeconds-234.625) > 1e-6 || s.ActualSeconds != 234.625 {
		t.Fatal(s)
	}
	if len(m.speeds.byKey) != 0 {
		t.Fatal("shared request polluted single-stream learning")
	}
	m.rememberPlannerHistory([]*domain.Workload{w}, 32)
	m.planner.capRecords = records
	m.planner.snapshotCache = planner.Snapshot{}
	checks := m.plannerPlacementChecks()
	if len(checks) != 1 || checks[0].Ratio.Mean != 1 || checks[0].Jobs[0].Basis != "pre_observation_model" {
		t.Fatal(checks)
	}
}

func TestHistoricalConcurrencyCountsSimultaneousOverlap(t *testing.T) {
	start := time.Unix(0, 0)
	end := start.Add(4 * time.Second)
	job := trace.Record{ID: "long", TargetID: "split", StartedAt: &start, FinishedAt: &end}
	rows := []trace.Record{job}
	for i := 0; i < 4; i++ {
		a, b := start.Add(time.Duration(i)*time.Second), start.Add(time.Duration(i+1)*time.Second)
		rows = append(rows, trace.Record{ID: fmt.Sprint(i), TargetID: "split", StartedAt: &a, FinishedAt: &b})
	}
	if n := observedConcurrency(job, rows); n != 2 {
		t.Fatal(n)
	}
}

func TestProductionCurveClipsHistoryToPlacementSlots(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	var records []capability.Record
	for _, sample := range []struct {
		n      int
		decode float64
	}{{1, 7}, {5, 38}, {6, 66}, {7, 19}} {
		speed := capability.SpeedObservation{Model: "gemma-4-31b-it", TargetID: "split", Concurrency: sample.n, DecodeTPS: sample.decode, PromptTPS: 6}
		records = append(records, capability.Record{Speed: &speed})
	}
	p := m.plannerEstimates(planner.Placement{ID: "split", Model: "gemma-4-31b-it", Slots: 4, Context: 65536, Curve: []planner.Speed{{Concurrency: 1, DecodeTPS: 7}}}, nil, records, "disk")
	if len(p.Curve) != 1 || p.Curve[0].Concurrency != 1 {
		t.Fatalf("curve exceeds four slots: %+v", p.Curve)
	}
	for n := range p.Rates {
		if n > 4 {
			t.Fatalf("rate evidence exceeds four slots: %v", p.Rates)
		}
	}
}

func TestConcurrencyIndexMatchesObservedConcurrency(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	base := time.Unix(0, 0)
	at := func() *time.Time { v := base.Add(time.Duration(rng.Intn(40)) * time.Second); return &v }
	for trial := 0; trial < 300; trial++ {
		var rows []trace.Record
		for i := 0; i < 1+rng.Intn(30); i++ {
			r := trace.Record{ID: fmt.Sprint(i), TargetID: []string{"a", "b", ""}[rng.Intn(3)]}
			if rng.Intn(8) > 0 {
				r.StartedAt = at()
				if rng.Intn(6) > 0 {
					f := r.StartedAt.Add(time.Duration(rng.Intn(12)-1) * time.Second) // ties, empty and reversed too
					r.FinishedAt = &f
				}
			}
			rows = append(rows, r)
		}
		index := newConcurrencyIndex(rows)
		for i := range rows {
			if want, got := observedConcurrency(rows[i], rows), index.peak(&rows[i]); want != got {
				t.Fatalf("trial %d row %d: index %d, scan %d (%+v)", trial, i, got, want, rows[i])
			}
		}
	}
}
