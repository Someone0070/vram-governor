package workloads

import (
	"context"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestTargetsShareAccelerator(t *testing.T) {
	split := Target{ID: "split", AcceleratorID: "node-gpu0", CompanionAcceleratorIDs: []string{"node-gpu1"}}
	gpu0 := Target{ID: "gpu0", AcceleratorID: "node-gpu0"}
	gpu1 := Target{ID: "gpu1", AcceleratorID: "node-gpu1"}
	other := Target{ID: "other", AcceleratorID: "node-gpu2"}
	cloud := Target{ID: "cloud"}
	for _, tc := range []struct {
		a, b Target
		want bool
	}{{split, gpu0, true}, {split, gpu1, true}, {gpu1, split, true}, {gpu0, gpu1, false}, {split, other, false}, {cloud, gpu0, false}} {
		if got := targetsShareAccelerator(tc.a, tc.b); got != tc.want {
			t.Fatalf("share(%s, %s) = %v, want %v", tc.a.ID, tc.b.ID, got, tc.want)
		}
	}
}

// A split target holds its companion GPU while it has work: a per-card
// target cannot take that GPU's lease, and the companion is released once the
// split target has been idle for the grace period.
func TestCompanionLeaseBlocksSecondGPUUntilIdle(t *testing.T) {
	previousGrace := companionGrace
	companionGrace = 200 * time.Millisecond
	defer func() { companionGrace = previousGrace }()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, 300*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr.Start(ctx)
	split := Target{ID: "split", AcceleratorID: "node-gpu0", CompanionAcceleratorIDs: []string{"node-gpu1"}}

	reason, err := mgr.holdCompanionLeases(ctx, split)
	if err != nil || reason != "" {
		t.Fatalf("split target could not claim its companion: reason=%q err=%v", reason, err)
	}
	if _, acquired, err := backing.AcquireAcceleratorLease(ctx, "node-gpu1", "per-card-job", time.Second); err != nil || acquired {
		t.Fatalf("per-card job took the companion GPU while the split target holds it: acquired=%v err=%v", acquired, err)
	}
	// Claiming again while held is a no-op, not a conflict.
	if reason, err := mgr.holdCompanionLeases(ctx, split); err != nil || reason != "" {
		t.Fatalf("re-claim by the holder failed: reason=%q err=%v", reason, err)
	}

	// Idle past the grace period (and beyond the lease TTL, so renewal must
	// have kept it alive until then): the keeper releases the companion.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, acquired, err := backing.AcquireAcceleratorLease(ctx, "node-gpu1", "per-card-job", time.Second); err == nil && acquired {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("companion lease was never released after the split target went idle")
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Now the per-card job holds GPU 1: the split target must wait.
	reason, err = mgr.holdCompanionLeases(ctx, split)
	if err != nil || !strings.Contains(reason, "node-gpu1") || !strings.Contains(reason, "per-card-job") {
		t.Fatalf("split target did not report the busy companion: reason=%q err=%v", reason, err)
	}
}

// Renewal keeps the companion lease alive while the split target is active,
// even past several lease TTLs.
func TestCompanionLeaseRenewedWhileTargetActive(t *testing.T) {
	previousGrace := companionGrace
	companionGrace = 100 * time.Millisecond
	defer func() { companionGrace = previousGrace }()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, 300*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mgr.Start(ctx)
	split := Target{ID: "split", AcceleratorID: "node-gpu0", CompanionAcceleratorIDs: []string{"node-gpu1"}}
	if reason, err := mgr.holdCompanionLeases(ctx, split); err != nil || reason != "" {
		t.Fatalf("claim failed: %q %v", reason, err)
	}
	mgr.placementMu.Lock()
	mgr.targetActive["split"] = 1
	mgr.placementMu.Unlock()
	time.Sleep(1200 * time.Millisecond) // four lease TTLs
	if _, acquired, _ := backing.AcquireAcceleratorLease(ctx, "node-gpu1", "per-card-job", time.Second); acquired {
		t.Fatal("companion lease expired while the split target was active")
	}
	mgr.placementMu.Lock()
	delete(mgr.targetActive, "split")
	mgr.placementMu.Unlock()
}

// With a copy of a model on each GPU, the scheduler orders the faster copy
// first (it spills to the slower one when the faster is busy).
func TestPoolSpeedPreferenceOrdersFasterCopyFirst(t *testing.T) {
	fast := Target{ID: "gpu0", ModelPools: map[string]ModelPool{"m": {PoolTokens: 90000, Slots: 8, MaxRequestTokens: 90000, DecodeTPS: 138, PromptTPS: 5000}}}
	slow := Target{ID: "gpu1", ModelPools: map[string]ModelPool{"m": {PoolTokens: 120000, Slots: 8, MaxRequestTokens: 120000, DecodeTPS: 56, PromptTPS: 300}}}
	request := domain.WorkloadRequest{Bounds: domain.WorkloadBounds{MaxOutput: 256}}
	requirements := Requirements{Model: "m", ContextTokens: 2256}
	if got := poolSpeedPreference(fast, slow, request, requirements); got != -1 {
		t.Fatalf("faster copy not preferred: %d", got)
	}
	if got := poolSpeedPreference(slow, fast, request, requirements); got != 1 {
		t.Fatalf("order not symmetric: %d", got)
	}
	// A request too large for the faster copy gives no speed preference:
	// only the larger pool can take it.
	if got := poolSpeedPreference(fast, slow, request, Requirements{Model: "m", ContextTokens: 100000}); got != 0 {
		t.Fatalf("speed preferred a target whose pool cannot hold the request: %d", got)
	}
	// Unknown speeds: no preference.
	unknown := Target{ID: "x", ModelPools: map[string]ModelPool{"m": {PoolTokens: 90000, Slots: 8, MaxRequestTokens: 90000}}}
	if got := poolSpeedPreference(fast, unknown, request, requirements); got != 0 {
		t.Fatalf("preference without measured speeds: %d", got)
	}
}

func TestLearnedSpeedReplacesCalibrationAfterSamples(t *testing.T) {
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	target := Target{ID: "gpu0", ModelPools: map[string]ModelPool{"m": {PoolTokens: 8192, Slots: 1, MaxRequestTokens: 8192, DecodeTPS: 100, PromptTPS: 1000}}}
	job := &domain.Workload{Plan: &domain.ExecutionPlan{Model: "m"}, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{DecodeTPS: 40, PromptTPS: 400, CompletionTokens: 64}}}
	for i := 0; i < learnedSpeedMinSamples-1; i++ {
		mgr.observeSpeed(job, target)
	}
	if got := mgr.withLearnedSpeeds(target, "m").ModelPools["m"].DecodeTPS; got != 100 {
		t.Fatalf("calibration replaced before enough samples: %v", got)
	}
	mgr.observeSpeed(job, target)
	view := mgr.withLearnedSpeeds(target, "m")
	if got := view.ModelPools["m"].DecodeTPS; got != 40 {
		t.Fatalf("learned decode speed not used: %v", got)
	}
	if target.ModelPools["m"].DecodeTPS != 100 {
		t.Fatal("the registered target's pools were modified")
	}
}

// Evicting a neighbour across GPUs is fenced by the lease of the GPU the two
// share: the split target uses its companion lease on GPU 1 to evict the GPU 1
// router, and the GPU 1 router records its eviction of the split model on GPU 1.
func TestCrossGPUReclaimUsesSharedGPULease(t *testing.T) {
	previousGrace := companionGrace
	companionGrace = time.Hour
	defer func() { companionGrace = previousGrace }()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Minute)
	ctx := context.Background()
	split := Target{ID: "split", AcceleratorID: "node-gpu0", CompanionAcceleratorIDs: []string{"node-gpu1"}}
	gpu1 := Target{ID: "gpu1", AcceleratorID: "node-gpu1"}
	gpu0 := Target{ID: "gpu0", AcceleratorID: "node-gpu0"}
	primary, _, err := backing.AcquireAcceleratorLease(ctx, "node-gpu0", "split-job", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if reason, err := mgr.holdCompanionLeases(ctx, split); err != nil || reason != "" {
		t.Fatalf("companion: %q %v", reason, err)
	}
	if fence := mgr.reclaimLease(split, gpu1, primary); fence == nil || fence.AcceleratorID != "node-gpu1" {
		t.Fatalf("split evicting the GPU 1 router must use its GPU 1 companion lease, got %+v", fence)
	}
	if fence := mgr.reclaimLease(split, gpu0, primary); fence != primary {
		t.Fatalf("split evicting the GPU 0 router must use its own lease, got %+v", fence)
	}
	gpu1Lease := &domain.AcceleratorLease{AcceleratorID: "node-gpu1", WorkloadID: "gpu1-job", FencingToken: 7}
	if got := transitionAccelerator(split, gpu1Lease); got != "node-gpu1" {
		t.Fatalf("GPU 1 router evicting the split model must record it on GPU 1, got %s", got)
	}
	if got := transitionAccelerator(gpu0, gpu1Lease); got != "node-gpu0" {
		t.Fatalf("a lease on an unrelated GPU must not move the transition, got %s", got)
	}
}

// The 27B on three cards (41 tok/s) and on two of them (31 tok/s): the
// slower route sharing the fastest route's GPUs is not used, a route on
// other GPUs is.
func TestSlowerRouteOnTheFastestRoutesGPUsIsNotUsed(t *testing.T) {
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	mgr.planner.mu.Lock()
	mgr.planner.objective = "throughput"
	mgr.planner.mu.Unlock()
	pool := func(decode float64) map[string]ModelPool {
		return map[string]ModelPool{"27b": {PoolTokens: 100000, Slots: 8, MaxRequestTokens: 100000, DecodeTPS: decode, PromptTPS: 400}}
	}
	triple := Target{ID: "triple", Adapter: "llm", Enabled: true, AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1", "gpu2"}, ModelPools: pool(41)}
	split := Target{ID: "split", Adapter: "llm", Enabled: true, AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1"}, ModelPools: pool(31)}
	elsewhere := Target{ID: "other-node", Adapter: "llm", Enabled: true, AcceleratorID: "gpu9", ModelPools: pool(31)}
	views := map[string]Target{"triple": triple, "split": split, "other-node": elsewhere}
	w := &domain.Workload{Request: domain.WorkloadRequest{Adapter: "llm", Bounds: domain.WorkloadBounds{MaxOutput: 1000}}}
	req := Requirements{Model: "27b", ContextTokens: 9000}
	fastest := mgr.fastestPooledRoute([]Target{triple, split, elsewhere}, w, req)
	if fastest == nil || fastest.ID != "triple" {
		t.Fatalf("fastest route %v", fastest)
	}
	if blocked, _ := mgr.slowerRouteOnFastestGPUs(context.Background(), fastest, split, views, w, req, 9); !blocked {
		fastDrain, _, fastOK := mgr.routeAdmissionDrain(context.Background(), fastest.ID, req.Model, views[fastest.ID].ModelPools[req.Model], w, req, 9)
		slowDrain, _, slowOK := mgr.routeAdmissionDrain(context.Background(), split.ID, req.Model, views[split.ID].ModelPools[req.Model], w, req, 9)
		t.Fatalf("the slower route on the same GPUs would take the overflow: fast %.2f (%v), slow %.2f (%v)", fastDrain, fastOK, slowDrain, slowOK)
	}
	if blocked, _ := mgr.slowerRouteOnFastestGPUs(context.Background(), fastest, elsewhere, views, w, req, 9); blocked {
		t.Fatal("a route on other GPUs was refused")
	}
	// A fenced load must leave the overlapping route available.
	mgr.recordModelLoadFailure(triple, req.Model, "unable to allocate CUDA0 buffer")
	fastest = mgr.fastestPooledRoute([]Target{triple, split, elsewhere}, w, req)
	if fastest == nil || fastest.ID != "split" {
		t.Fatalf("fastest route while the 3-card route is fenced: %v", fastest)
	}
	if blocked, _ := mgr.slowerRouteOnFastestGPUs(context.Background(), fastest, split, views, w, req, 9); blocked {
		t.Fatal("the 2-card route was refused while the 3-card route is fenced")
	}
	// Retry the faster route once its load fence expires.
	mgr.mu.Lock()
	key := modelLoadFailureKey(triple.ID, req.Model)
	failure := mgr.modelLoadFailures[key]
	failure.until = time.Now().Add(-time.Second)
	mgr.modelLoadFailures[key] = failure
	mgr.mu.Unlock()
	if fastest := mgr.fastestPooledRoute([]Target{triple, split, elsewhere}, w, req); fastest == nil || fastest.ID != "triple" {
		t.Fatalf("fastest route after the load fence expires: %v", fastest)
	}
	// a fastest route cooling down after a failure does not hold the others back
	w.TargetRetryAfter = map[string]time.Time{"triple": time.Now().Add(time.Minute)}
	if fastest := mgr.fastestPooledRoute([]Target{triple, split, elsewhere}, w, req); fastest == nil || fastest.ID != "split" {
		t.Fatalf("fastest route while the 3-card route cools down: %v", fastest)
	}
}

func TestGemmaQueueThroughputAdmissionAndManualResidency(t *testing.T) {
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer mgr.Close()
	model := "gemma-4-31b-it"
	pool := func(slots int, decode, prompt float64) map[string]ModelPool {
		return map[string]ModelPool{model: {PoolTokens: 900000, Slots: slots, MaxRequestTokens: 65536, DecodeTPS: decode, PromptTPS: prompt}}
	}
	fast := Target{ID: "gpus0-1-2", Adapter: "llm", Enabled: true, AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1", "gpu2"}, ResidencyPolicy: domain.ResidencyAuto, ResidentModels: []string{model}, ModelPools: pool(5, 5.6, 300)}
	split := Target{ID: "split", Adapter: "llm", Enabled: true, AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1"}, ResidencyPolicy: domain.ResidencyAuto, ResidentModels: []string{model}, ModelPools: pool(4, 7.75, 327)}
	views := map[string]Target{fast.ID: fast, split.ID: split}
	mgr.parkWatch.mu.Lock()
	mgr.parkWatch.curves = map[string]map[int]*tpsStat{
		fast.ID:  {5: {model: model, mean: 28, count: curveMinSamples, last: time.Now()}},
		split.ID: {4: {model: model, mean: 31, count: curveMinSamples, last: time.Now()}},
	}
	mgr.parkWatch.mu.Unlock()
	w := &domain.Workload{Request: domain.WorkloadRequest{Adapter: "llm", Bounds: domain.WorkloadBounds{MaxOutput: 120}}}
	req := Requirements{Model: model, ContextTokens: 6120}
	fastest := &fast
	for _, tc := range []struct {
		target      string
		seconds     float64
		concurrency int
	}{{fast.ID, 60 * 5 / 5.06, 5}, {split.ID, 48, 4}} {
		if err := mgr.store.(store.CapabilityStore).AppendCapability(context.Background(), capability.Record{ID: tc.target, At: time.Now(), Kind: "speed", Speed: &capability.SpeedObservation{Model: model, TargetID: tc.target, Concurrency: tc.concurrency, PromptTPS: 300, DecodeTPS: 5, ActualSeconds: tc.seconds}}); err != nil {
			t.Fatal(err)
		}
	}
	if selected := mgr.fastestPooledRouteForDemand(context.Background(), []Target{split, fast}, w, req, views, 95); selected == nil || selected.ID != split.ID {
		t.Fatalf("prompt-heavy routes with measured equal throughput should choose fewer cards: %+v", selected)
	}
	selected := mgr.fastestPooledRouteForDemand(context.Background(), []Target{split, fast}, w, req, views, 95)
	blocked, comparison := mgr.slowerRouteOnFastestGPUs(context.Background(), selected, fast, views, w, req, 95)
	if !blocked || !strings.Contains(comparison, "equal within noise; fewer cards") {
		t.Fatalf("large queue gate: blocked=%v comparison=%q", blocked, comparison)
	}
	// Once split is selected, the freed GPU 2 route for model B is unrelated
	// to the selected model route and stays admissible in this same pass.
	modelB := Target{ID: "gpu2-model-b", AcceleratorID: "gpu2", Adapter: "llm", Enabled: true}
	if blocked, _ := mgr.slowerRouteOnFastestGPUs(context.Background(), &split, modelB, views, w, req, 95); blocked {
		t.Fatal("model B on freed gpu2 must remain admissible")
	}
	modelBModel := "model-b"
	modelB.ModelPools = map[string]ModelPool{modelBModel: {PoolTokens: 8192, Slots: 1, MaxRequestTokens: 8192, PromptTPS: 100, DecodeTPS: 20}}
	modelB.ResidentModels = []string{modelBModel}
	modelBRequest := Requirements{Model: modelBModel, ContextTokens: 1000}
	modelBWorkload := &domain.Workload{Request: domain.WorkloadRequest{Adapter: "llm", Bounds: domain.WorkloadBounds{ContextTokens: 1000, MaxOutput: 100}}}
	if selected := mgr.fastestPooledRouteForDemand(context.Background(), []Target{modelB}, modelBWorkload, modelBRequest, map[string]Target{modelB.ID: modelB}, 1); selected == nil || selected.ID != modelB.ID {
		t.Fatalf("model B should be admitted on gpu2 in the same pass: %+v", selected)
	}

	// Decode-heavy work should still favor the three-card route: 67.3 tok/s
	// aggregate at 12 slots versus 31 tok/s at 4 slots.
	decodeFast, decodeSplit := fast, split
	decodeFast.ModelPools = pool(12, 5.6, 300)
	decodeSplit.ModelPools = pool(4, 7.75, 327)
	decodeViews := map[string]Target{decodeFast.ID: decodeFast, decodeSplit.ID: decodeSplit}
	decodeMgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer decodeMgr.Close()
	decodeMgr.planner.mu.Lock()
	decodeMgr.planner.objective = "throughput"
	decodeMgr.planner.mu.Unlock()
	decodeMgr.parkWatch.mu.Lock()
	decodeMgr.parkWatch.curves = map[string]map[int]*tpsStat{}
	decodeMgr.parkWatch.curves[decodeFast.ID] = map[int]*tpsStat{12: {model: model, mean: 67.3, count: curveMinSamples, last: time.Now()}}
	decodeMgr.parkWatch.curves[decodeSplit.ID] = map[int]*tpsStat{4: {model: model, mean: 31, count: curveMinSamples, last: time.Now()}}
	decodeMgr.parkWatch.mu.Unlock()
	w.Request.Bounds.MaxOutput = 2000
	if selected := decodeMgr.fastestPooledRouteForDemand(context.Background(), []Target{decodeSplit, decodeFast}, w, req, decodeViews, 120); selected == nil || selected.ID != decodeFast.ID {
		t.Fatalf("decode-heavy mix should choose 3-card route: %+v", selected)
	}
	w.Request.Bounds.MaxOutput = 120
	if blocked, _ := mgr.slowerRouteOnFastestGPUs(context.Background(), &fast, split, views, w, req, 1); blocked {
		t.Fatal("single job should keep the split route's per-job preference")
	}
	if poolSpeedPreference(views[split.ID], views[fast.ID], w.Request, req) >= 0 {
		t.Fatal("single job should prefer split by its per-job calibration")
	}
	// Latency mode keeps the per-job preference even for a deep queue.
	mgr.planner.mu.Lock()
	mgr.planner.objective = "latency"
	mgr.planner.mu.Unlock()
	if blocked, _ := mgr.slowerRouteOnFastestGPUs(context.Background(), fastest, split, views, w, req, 95); blocked {
		t.Fatal("latency mode must not hold the per-job faster route for the deep-queue route")
	}
	mgr.planner.mu.Lock()
	mgr.planner.objective = "throughput"
	mgr.planner.mu.Unlock()
	// Production 22:10: the 3-card load OOMed repeatedly; while it retried, the
	// gate held split back and nothing ran. A failing route never holds others.
	mgr.recordModelLoadFailure(fast, model, "cudaMalloc failed: out of memory")
	if selected := mgr.fastestPooledRouteForDemand(context.Background(), []Target{split, fast}, w, req, views, 95); selected != nil && selected.ID == fast.ID {
		t.Fatal("a route with unrecovered load failures must not be selected to hold back others")
	}
	if blocked, _ := mgr.slowerRouteOnFastestGPUs(context.Background(), fastest, split, views, w, req, 95); blocked {
		t.Fatal("split must not wait for a route whose loads keep failing")
	}
	mgr.clearModelLoadFailure(fast.ID, model)
	split.ResidencyPolicy = domain.ResidencyManual
	split.ResidentModels = nil
	if selected := mgr.fastestPooledRoute([]Target{split, fast}, w, req); selected == nil || selected.ID != fast.ID {
		t.Fatalf("unloaded manual route blocked faster eligible route: %+v", selected)
	}
}

// A job that ran beside others reports a share of the route's speed, not
// the route's speed: it is not learned.
func TestLearnedSpeedIgnoresJobsThatRanBesideOthers(t *testing.T) {
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	target := Target{ID: "triple", ModelPools: map[string]ModelPool{"27b": {PoolTokens: 8192, Slots: 1, MaxRequestTokens: 8192, DecodeTPS: 41, PromptTPS: 400}}}
	job := &domain.Workload{Request: domain.WorkloadRequest{ID: "busy"}, Plan: &domain.ExecutionPlan{Model: "27b"}, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{DecodeTPS: 6, PromptTPS: 100, CompletionTokens: 1200}}}
	mgr.parkWatch.mu.Lock()
	mgr.parkWatch.shared = map[string]time.Time{"busy": time.Now()}
	mgr.parkWatch.mu.Unlock()
	for i := 0; i < learnedSpeedMinSamples+2; i++ {
		mgr.observeSpeed(job, target)
	}
	if got := mgr.withLearnedSpeeds(target, "27b").ModelPools["27b"].DecodeTPS; got != 41 {
		t.Fatalf("a shared job's speed was learned: %v", got)
	}
}

// A route that fails to admit (its reclaim was refused) must not keep its
// companion leases, or the per-card target it waits on can never run.
func TestFailedAdmissionDropsIdleCompanionHold(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	split := Target{ID: "split", AcceleratorID: "node-gpu0", CompanionAcceleratorIDs: []string{"node-gpu1"}}
	if reason, err := mgr.holdCompanionLeases(ctx, split); err != nil || reason != "" {
		t.Fatalf("claim: %q %v", reason, err)
	}
	if _, acquired, _ := backing.AcquireAcceleratorLease(ctx, "node-gpu1", "per-card", time.Second); acquired {
		t.Fatal("companion not held")
	}
	mgr.dropIdleCompanionHold(ctx, split.ID)
	if _, acquired, err := backing.AcquireAcceleratorLease(ctx, "node-gpu1", "per-card", time.Second); err != nil || !acquired {
		t.Fatalf("the idle failed route still holds its companion: acquired=%v err=%v", acquired, err)
	}
	// a route with running work keeps its companions
	busy := Target{ID: "busy", AcceleratorID: "node-gpu2", CompanionAcceleratorIDs: []string{"node-gpu3"}}
	if reason, err := mgr.holdCompanionLeases(ctx, busy); err != nil || reason != "" {
		t.Fatalf("claim busy: %q %v", reason, err)
	}
	mgr.placementMu.Lock()
	mgr.targetActive["busy"] = 1
	mgr.placementMu.Unlock()
	mgr.dropIdleCompanionHold(ctx, busy.ID)
	if _, acquired, _ := backing.AcquireAcceleratorLease(ctx, "node-gpu3", "per-card", time.Second); acquired {
		t.Fatal("a route with running work lost its companion")
	}
}

// pve5 serves gemma-4-31b-it without its vision projector (21 GB); image
// requests must never be routed there, text requests may.
func TestImageInputNeverRoutesToTextOnlyRuntime(t *testing.T) {
	cases := map[string]bool{
		`{"model":"m","messages":[{"role":"user","content":"hello image of a cat"}]}`:                                                false,
		`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`:                                         false,
		`{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,AA"}}]}]}`: true,
		`{"model":"m","input":[{"role":"user","content":[{"type":"input_image","image_url":"https://x/y.png"}]}]}`:                   true,
	}
	for payload, want := range cases {
		if got := payloadHasImageInput([]byte(payload)); got != want {
			t.Fatalf("payloadHasImageInput(%s) = %v, want %v", payload, got, want)
		}
	}
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer mgr.Close()
	textOnly, vision := false, true
	pool := func(v *bool) map[string]ModelPool {
		return map[string]ModelPool{"gemma": {PoolTokens: 16384, Slots: 2, MaxRequestTokens: 16384, DecodeTPS: 25, PromptTPS: 1100, Vision: v}}
	}
	pve5 := Target{ID: "pve5", Adapter: "llm", Enabled: true, ModelPools: pool(&textOnly)}
	cmp := Target{ID: "cmp", Adapter: "llm", Enabled: true, ModelPools: pool(&vision)}
	old := Target{ID: "old", Adapter: "llm", Enabled: true, ModelPools: pool(nil)}
	image := &domain.Workload{Request: domain.WorkloadRequest{Adapter: "llm", Payload: []byte(`{"messages":[{"content":[{"type":"image_url","image_url":{"url":"x"}}]}]}`)}}
	text := &domain.Workload{Request: domain.WorkloadRequest{Adapter: "llm", Payload: []byte(`{"messages":[{"content":"hi"}]}`)}}
	if !mgr.routeUnavailableSoon(image, pve5, "gemma") {
		t.Fatal("text-only runtime must be unavailable for image input")
	}
	if mgr.routeUnavailableSoon(text, pve5, "gemma") || mgr.routeUnavailableSoon(image, cmp, "gemma") || mgr.routeUnavailableSoon(image, old, "gemma") {
		t.Fatal("text input, vision runtimes and runtimes without the flag stay available")
	}
}
