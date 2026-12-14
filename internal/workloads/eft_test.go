package workloads

import (
	"context"
	"fmt"
	"math"
	"sort"
	"testing"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestEFTProductionRouteOrderAndWaitThreshold(t *testing.T) {
	const model = "gemma-4-31b-it"
	pve := Target{ID: "pve5-node-pve5-llm-gpu0-gpus0-1", Slots: 2, Enabled: true,
		ResidentModels: []string{model}, ModelPools: map[string]ModelPool{model: {PoolTokens: 65536, Slots: 2, MaxRequestTokens: 8192, DecodeTPS: 19.2, PromptTPS: 413}}}
	cmp := Target{ID: "cmp170-node-cmp170-llm-gpus0-1-2", Slots: 5, Enabled: true,
		ResidentModels: []string{model}, ModelPools: map[string]ModelPool{model: {PoolTokens: 65536, Slots: 5, MaxRequestTokens: 8192, DecodeTPS: 10.6, PromptTPS: 62.5}}}
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()

	// At the two-slot operating point, pve5's measured per-job rate keeps the
	// first two requests ahead of cmp170; a third request has a predicted slot wait.
	m.planner.snapshotCache = planner.Snapshot{Candidates: []planner.Placement{
		{ID: pve.ID, Model: model, Rates: map[int]planner.RateDistribution{1: {Decode: capability.Measure([]float64{19.2, 19.2}), Prompt: capability.Measure([]float64{413, 413})}, 2: {Decode: capability.Measure([]float64{38.4, 38.4}), Prompt: capability.Measure([]float64{826, 826})}}},
		{ID: cmp.ID, Model: model, Rates: map[int]planner.RateDistribution{1: {Decode: capability.Measure([]float64{10.6, 10.6}), Prompt: capability.Measure([]float64{62.5, 62.5})}}},
	}}
	rows := make([]*domain.Workload, 0, 2)
	for active := 0; active < 2; active++ {
		id := "pve-job-" + string(rune('0'+active))
		m.placementMu.Lock()
		if m.activePlacements == nil {
			m.activePlacements = make(map[string]activePlacement)
		}
		m.activePlacements[id] = activePlacement{targetID: pve.ID, model: model, workloadID: id, contextTokens: 2500, outputTokens: 500}
		m.placementMu.Unlock()
		started := time.Now().Add(-10 * time.Second)
		rows = append(rows, &domain.Workload{Request: domain.WorkloadRequest{ID: id}, Status: domain.WorkloadRunning, StartedAt: &started, ProgressTotal: 1000, ProgressCurrent: 500, Progress: .5})
		estimates := m.routeEFTs(context.Background(), []Target{cmp, pve}, model, 2000, 500, false)
		if estimates[pve.ID].finish >= estimates[cmp.ID].finish {
			t.Fatalf("request %d should prefer pve5: pve=%.1fs cmp=%.1fs", active+1, estimates[pve.ID].finish, estimates[cmp.ID].finish)
		}
	}
	ctx := context.WithValue(context.Background(), workloadSnapshotKey{}, newWorkloadSnapshot(rows, nil))
	pveEstimate := m.routeEFTs(ctx, []Target{pve}, model, 2000, 500, false)[pve.ID]
	cmpEstimate := m.routeEFTs(ctx, []Target{cmp}, model, 2000, 500, false)[cmp.ID]
	if pveEstimate.wait <= 0 || pveEstimate.wait > 75-32-math.Hypot(pveEstimate.spread, cmpEstimate.spread) {
		t.Fatalf("third request should wait for a near pve5 slot: %+v", pveEstimate)
	}
	if !eftWaitBeatsStartNow(pveEstimate, cmpEstimate) {
		t.Fatalf("expected pve5 wait to beat cmp170 beyond measured spread: pve=%+v cmp=%+v", pveEstimate, cmpEstimate)
	}
	if eftWaitBeatsStartNow(routeEFT{wait: 100, finish: 131, spread: 1}, routeEFT{finish: 75, spread: 2}) {
		t.Fatal("a route whose wait exceeds the specified 75-32 second window should not be preferred")
	}
}

func TestEFTAdmissionPassCostAgainstBaseline(t *testing.T) {
	const waiting, targetsPerModel, models = 60, 8, 3
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	targets := make([]Target, 0, targetsPerModel*models)
	for model := 0; model < models; model++ {
		name := fmt.Sprintf("model-%d", model)
		for route := 0; route < targetsPerModel; route++ {
			id := fmt.Sprintf("target-%d-%d", model, route)
			targets = append(targets, Target{ID: id, Slots: 4, Enabled: true, ResidentModels: []string{name}, ModelPools: map[string]ModelPool{name: {Slots: 4, MaxRequestTokens: 8192, DecodeTPS: 30, PromptTPS: 500}}})
		}
	}
	ctx := context.WithValue(context.Background(), workloadSnapshotKey{}, newWorkloadSnapshot(nil, nil))
	// Warm the pass cache once, like reconcilePass does before scoring waiters.
	m.routeEFTs(ctx, targets[:targetsPerModel], "model-0", 800, 200, false)
	baseline := func() {
		for job := 0; job < waiting; job++ {
			model := fmt.Sprintf("model-%d", job%models)
			candidates := make([]Target, 0, targetsPerModel)
			for _, target := range targets {
				if _, ok := target.ModelPools[model]; ok {
					candidates = append(candidates, target)
				}
			}
			sort.SliceStable(candidates, func(i, j int) bool { return candidates[i].ID < candidates[j].ID })
		}
	}
	eft := func() {
		for job := 0; job < waiting; job++ {
			model := fmt.Sprintf("model-%d", job%models)
			candidates := make([]Target, 0, targetsPerModel)
			for _, target := range targets {
				if _, ok := target.ModelPools[model]; ok {
					candidates = append(candidates, target)
				}
			}
			m.routeEFTs(ctx, candidates, model, 800, 200, false)
		}
	}
	baseAllocs := testing.AllocsPerRun(5, baseline)
	eftAllocs := testing.AllocsPerRun(5, eft)
	const timedPasses = 100
	started := time.Now()
	for i := 0; i < timedPasses; i++ {
		baseline()
	}
	baseTime := time.Since(started)
	started = time.Now()
	for i := 0; i < timedPasses; i++ {
		eft()
	}
	eftTime := time.Since(started)
	if eftTime > baseTime*20+10*time.Millisecond {
		t.Fatalf("EFT admission pass cost %s, baseline %s", eftTime, baseTime)
	}
	if eftAllocs > (baseAllocs+1)*20 {
		t.Fatalf("EFT admission allocations %.0f, baseline %.0f", eftAllocs, baseAllocs)
	}
	t.Logf("60 waiters × 8 targets × 3 models, %d passes: baseline %s/%.0f allocs per pass, EFT %s/%.0f allocs per pass", timedPasses, baseTime, baseAllocs, eftTime, eftAllocs)
}

func TestTryAdmitDoesNotWaitForPlannerLockAfterPassSnapshot(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	defer m.Close()
	ctx := context.Background()
	m.RegisterAdapter(newAdmissionLifecycleAdapter("llm"))
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "lock-test", OwnerID: "owner", Adapter: "llm", Payload: []byte(`{"model":"model"}`), QueuePolicy: domain.QueueWait,
		Bounds: domain.WorkloadBounds{ContextTokens: 1000, MaxOutput: 200}}, Status: domain.WorkloadQueued, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC()}
	if _, _, err := backing.CreateWorkload(ctx, w); err != nil {
		t.Fatal(err)
	}
	ctx = context.WithValue(ctx, workloadSnapshotKey{}, newWorkloadSnapshot([]*domain.Workload{w}, nil))
	m.admissionEFTInputs(ctx)
	done := make(chan struct{})
	m.planner.mu.Lock()
	go func() { m.tryAdmit(ctx, w); close(done) }()
	select {
	case <-done:
		m.planner.mu.Unlock()
	case <-time.After(time.Second):
		m.planner.mu.Unlock()
		t.Fatal("tryAdmit waited for planner.mu after pass inputs were cached")
	}
}

func TestEFTWaitEpisodeCannotExtendItsPredictionCap(t *testing.T) {
	if !isEFTWaitBlocker("waiting 12s for pve (finish 44s) instead of cmp now (finish 79s)") || isEFTWaitBlocker("waiting for the faster route") {
		t.Fatal("EFT wait episode detection accepted a non-EFT blocker")
	}
	now := time.Now()
	first := eftWaitDeadline(now, 20, 3, nil)
	rechecked := eftWaitDeadline(now.Add(10*time.Second), 40, 8, &first)
	if !rechecked.Equal(first) || rechecked.After(now.Add(23*time.Second)) {
		t.Fatalf("re-evaluation extended the original wait cap: first=%s rechecked=%s", first, rechecked)
	}
	if eftWaitFitsDeadline(now.Add(10*time.Second), 14, &first) || !eftWaitFitsDeadline(now.Add(10*time.Second), 13, &first) {
		t.Fatal("re-evaluation did not bound the remaining wait to the original cap")
	}
}

func TestEFTObjectivePricesIncumbentSlowdownOnlyForThroughput(t *testing.T) {
	const model = "m"
	target := Target{ID: "route", Slots: 4, Enabled: true, ResidentModels: []string{model}, ModelPools: map[string]ModelPool{model: {PoolTokens: 10000, Slots: 4, MaxRequestTokens: 10000, DecodeTPS: 10, PromptTPS: 100}}}
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	m.activePlacements = map[string]activePlacement{"running": {targetID: target.ID, model: model, workloadID: "running", contextTokens: 200, outputTokens: 100}}
	m.planner.snapshotCache = planner.Snapshot{Candidates: []planner.Placement{{ID: target.ID, Model: model,
		Rates: map[int]planner.RateDistribution{
			1: {Decode: capability.Measure([]float64{10, 10}), Prompt: capability.Measure([]float64{100, 100})},
			2: {Decode: capability.Measure([]float64{14, 14}), Prompt: capability.Measure([]float64{180, 180})},
		},
	}}}
	m.planner.objective = planner.Throughput
	throughput := m.routeEFTs(context.Background(), []Target{target}, model, 100, 100, false)[target.ID]
	m.planner.objective = planner.Latency
	latency := m.routeEFTs(context.Background(), []Target{target}, model, 100, 100, false)[target.ID]
	if !(throughput.finish > latency.finish) || math.Abs(throughput.finish-latency.finish) < 1 {
		t.Fatalf("throughput must include incumbent delay; throughput=%+v latency=%+v", throughput, latency)
	}
}

func TestEFTFiltersOversizedAndTextOnlyRoutes(t *testing.T) {
	const model = "vision-model"
	textOnly := false
	tooSmall := Target{ID: "small", Slots: 1, Enabled: true, ModelPools: map[string]ModelPool{model: {PoolTokens: 1000, Slots: 1, MaxRequestTokens: 1000, DecodeTPS: 10, PromptTPS: 100}}}
	noVision := Target{ID: "text-only", Slots: 1, Enabled: true, ModelPools: map[string]ModelPool{model: {PoolTokens: 10000, Slots: 1, MaxRequestTokens: 10000, DecodeTPS: 10, PromptTPS: 100, Vision: &textOnly}}}
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	if got := m.routeEFTs(context.Background(), []Target{tooSmall}, model, 2000, 500, false); len(got) != 0 {
		t.Fatalf("oversized context route was eligible: %+v", got)
	}
	if got := m.routeEFTs(context.Background(), []Target{noVision}, model, 2000, 500, true); len(got) != 0 {
		t.Fatalf("text-only route was eligible for an image request: %+v", got)
	}
}

func TestEFTUsesLiveMeasuredPromptRate(t *testing.T) {
	const model = "qwen3.8-27b"
	target := Target{ID: "cmp170-node-cmp170-llm-split", Slots: 4, Enabled: true,
		ModelPools: map[string]ModelPool{model: {PoolTokens: 20000, Slots: 4, MaxRequestTokens: 20000, DecodeTPS: 10, PromptTPS: 413}}}
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	m.speeds.mu.Lock()
	m.speeds.byKey = map[string]*learnedSpeed{learnedSpeedKey(target.ID, model): {decode: 10, prompt: 96, samples: learnedSpeedMinSamples}}
	m.speeds.mu.Unlock()
	estimate := m.routeEFTs(context.Background(), []Target{target}, model, 8778, 1, false)[target.ID]
	want := 8778.0/96 + 1.0/10
	if math.Abs(estimate.finish-want) > .01 {
		t.Fatalf("EFT ignored live prompt rate: got %.3f, want %.3f", estimate.finish, want)
	}
}
