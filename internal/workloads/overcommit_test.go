package workloads

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestComfyWorkloadAgesAfterMeasuredSharedLLMTurn(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	now := time.Now()
	m.RegisterTarget(Target{ID: "comfy", Adapter: "comfy", AcceleratorID: "gpu0", Enabled: true, Slots: 1})
	m.RegisterTarget(Target{ID: "llm", Adapter: "llamacpp", AcceleratorID: "gpu0", Enabled: true, Slots: 1})
	waiting := &domain.Workload{Request: domain.WorkloadRequest{ID: "comfy-wait", Adapter: "comfy"}, Status: domain.WorkloadWaiting, CreatedAt: now.Add(-3 * time.Second)}
	m.placementMu.Lock()
	m.activePlacements = make(map[string]activePlacement)
	m.activePlacements["llm-active"] = activePlacement{workloadID: "llm-active", targetID: "llm", acceleratorID: "gpu0", outputTokens: 20}
	m.placementMu.Unlock()
	m.parkWatch.mu.Lock()
	m.parkWatch.curves = make(map[string]map[int]*tpsStat)
	m.parkWatch.curves["llm"] = map[int]*tpsStat{1: {mean: 10, count: curveMinSamples, last: now}}
	m.parkWatch.mu.Unlock()
	if !m.workloadAgedForFairShare(waiting) {
		t.Fatal("Comfy did not age after one measured 2s LLM turn on the shared card")
	}
	waiting.CreatedAt = now.Add(-time.Second)
	if m.workloadAgedForFairShare(waiting) {
		t.Fatal("Comfy aged before one measured LLM turn elapsed")
	}
}

// parkingAdapter is a background-run adapter whose runs report set progress
// and record pauses.
type parkingAdapter struct {
	*MockAdapter
	mu       sync.Mutex
	progress map[string]LiveProgressSnapshot
	parked   []string
}

func (a *parkingAdapter) RunProgress(runID string) (LiveProgressSnapshot, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p, ok := a.progress[runID]
	return p, ok
}

func (a *parkingAdapter) ParkRun(runID string, _ Target, _ string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.parked = append(a.parked, runID)
	return true
}

func overcommitFixture(t *testing.T) (*Manager, *parkingAdapter, Target, ModelPool) {
	t.Helper()
	mgr := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	t.Cleanup(mgr.Close)
	adapter := &parkingAdapter{MockAdapter: NewMockAdapter(), progress: map[string]LiveProgressSnapshot{}}
	mgr.RegisterAdapter(adapter)
	pool := ModelPool{PoolTokens: 100000, Slots: 8, MaxRequestTokens: 100000, DecodeTPS: 40}
	target := Target{ID: "triple", Adapter: "mock", AcceleratorID: "gpu0", Enabled: true, ModelPools: map[string]ModelPool{"27b": pool}}
	mgr.RegisterTarget(target)
	return mgr, adapter, target, pool
}

// place puts a running job on target: prompt + output reserved, and the
// prompt and written tokens its run reports.
func place(mgr *Manager, adapter *parkingAdapter, target Target, id string, prompt, output int, written int64, parkable bool) {
	mgr.placementMu.Lock()
	mgr.activePlacements[id] = activePlacement{workloadID: id, targetID: target.ID, acceleratorID: target.AcceleratorID, model: "27b",
		contextTokens: prompt + output, outputTokens: output, parkable: parkable}
	mgr.placementMu.Unlock()
	adapter.mu.Lock()
	adapter.progress["run-"+id] = LiveProgressSnapshot{Tokens: written, PromptTotal: int64(prompt), PromptProcessed: int64(prompt)}
	adapter.mu.Unlock()
	mgr.rememberAsyncRun(id, adapter, &domain.ExecutionHandle{ExternalID: "run-" + id})
}

func TestPoolAdmitsOnActualUseWhenReservationsAreFull(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	// pipeline jobs reserve 8k prompt + 20k output and have written little
	for _, id := range []string{"a", "b", "c"} {
		place(mgr, adapter, target, id, 8000, 20000, 3000, true)
	}
	mgr.placementMu.Lock()
	defer mgr.placementMu.Unlock()
	over, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, true)
	if !over || reason != "" {
		t.Fatalf("84k reserved + 28k: want over-admitted on 33k in use, got over=%v reason=%q", over, reason)
	}
	if over, reason := mgr.poolAdmitLocked(target.ID, pool, 10000, 8000, true); over || reason != "" {
		t.Fatalf("a request that fits the reservations is admitted plainly: over=%v reason=%q", over, reason)
	}
	// the margin is the route's measured writing rate over its reaction time:
	// writing 15k tokens/s, the 67k free fill before a pause could act
	mgr.parkWatch.mu.Lock()
	mgr.parkWatch.initLocked()
	mgr.parkWatch.rate[target.ID] = 15000
	mgr.parkWatch.at[target.ID] = time.Now()
	mgr.parkWatch.mu.Unlock()
	if _, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, true); !strings.Contains(reason, "in use") {
		t.Fatalf("admitted although the pool fills before a pause could act: %q", reason)
	}
	mgr.parkWatch.mu.Lock()
	mgr.parkWatch.rate[target.ID] = 100
	mgr.parkWatch.mu.Unlock()
	// after a pause, nothing more is over-admitted until a job finishes
	mgr.parkHolds = map[string]parkHold{target.ID: {at: time.Now(), victim: "c"}}
	if _, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, true); !strings.Contains(reason, "paused") {
		t.Fatalf("over-admitted during a pause hold: %q", reason)
	}
	mgr.clearParkHoldLocked(target.ID, "c")
	if _, held := mgr.parkHolds[target.ID]; !held {
		t.Fatal("the paused job's own release lifted the hold")
	}
	mgr.clearParkHoldLocked(target.ID, "a")
	if _, held := mgr.parkHolds[target.ID]; held {
		t.Fatal("another job finishing did not lift the hold")
	}
}

func TestActorEngineQueuedLeasesDoNotConsumeContextOrTriggerParking(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	for _, id := range []string{"queued-a", "queued-b"} {
		mgr.placementMu.Lock()
		mgr.activePlacements[id] = activePlacement{workloadID: id, targetID: target.ID, acceleratorID: target.AcceleratorID, model: "27b", contextTokens: 60000, outputTokens: 20000, parkable: true, engineQueued: true}
		mgr.placementMu.Unlock()
	}
	mgr.placementMu.Lock()
	over, reason := mgr.poolAdmitLocked(target.ID, pool, 50000, 30000, true, "27b")
	mgr.placementMu.Unlock()
	if over || reason != "" {
		t.Fatalf("engine queue leases consumed context pool: over=%v reason=%q", over, reason)
	}
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	adapter.mu.Lock()
	defer adapter.mu.Unlock()
	if len(adapter.parked) != 0 {
		t.Fatalf("engine-queued requests were parked as context consumers: %v", adapter.parked)
	}
}

func TestPoolOverAdmitsWhenOnlyStreamsRun(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	place(mgr, adapter, target, "chat", 8000, 90000, 100, false)
	mgr.placementMu.Lock()
	defer mgr.placementMu.Unlock()
	if over, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, false); !over || reason != "" {
		t.Fatalf("stream-only pool should admit on actual use: over=%v reason=%q", over, reason)
	}
	if over, reason := mgr.poolAdmitLocked(target.ID, pool, 28000, 8000, true); !over || reason != "" {
		t.Fatalf("a pausable job should be over-admitted: over=%v reason=%q", over, reason)
	}
}

func TestPoolWatchdogPausesTheJobThatWroteLeast(t *testing.T) {
	mgr, adapter, target, _ := overcommitFixture(t)
	// 3 x 8k prompts + 30k + 40k + 15k written = 109k > 100k pool
	place(mgr, adapter, target, "old", 8000, 40000, 30000, true)
	place(mgr, adapter, target, "older", 8000, 40000, 40000, true)
	place(mgr, adapter, target, "young", 8000, 40000, 15000, true)
	place(mgr, adapter, target, "stream", 1000, 1000, 10, false)
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 1 || adapter.parked[0] != "run-young" {
		t.Fatalf("paused %v, want the pausable job that wrote least", adapter.parked)
	}
	mgr.placementMu.Lock()
	hold := mgr.parkHolds[target.ID]
	mgr.placementMu.Unlock()
	if hold.victim != "young" {
		t.Fatalf("hold %+v", hold)
	}
	// no second pause while the first is still freeing room
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 1 {
		t.Fatalf("paused again before the first pause freed room: %v", adapter.parked)
	}
	// the paused run ending measures the route's pause time
	time.Sleep(20 * time.Millisecond)
	mgr.placementMu.Lock()
	delete(mgr.activePlacements, "young")
	mgr.clearParkHoldLocked(target.ID, "young")
	gone := mgr.parkHolds[target.ID].victimGone
	mgr.placementMu.Unlock()
	mgr.parkWatch.mu.Lock()
	latency := mgr.parkWatch.latency[target.ID]
	mgr.parkWatch.mu.Unlock()
	if !gone || latency < 20*time.Millisecond || latency > time.Second {
		t.Fatalf("pause time not measured: gone=%v latency=%v", gone, latency)
	}
}

// A job that was paused carries what the pause cost it, so it is not chosen
// again ahead of jobs that have invested less.
func TestPausedJobIsNotAlwaysTheNextVictim(t *testing.T) {
	mgr, adapter, target, _ := overcommitFixture(t)
	place(mgr, adapter, target, "back", 8000, 40000, 1000, true) // restarted after losing 20k
	place(mgr, adapter, target, "mid", 8000, 40000, 5000, true)
	place(mgr, adapter, target, "big", 8000, 40000, 69500, true) // 500 free: under 3 jobs x 40 tok/s x 6 s
	mgr.parkWatch.mu.Lock()
	mgr.parkWatch.initLocked()
	mgr.parkWatch.parks["back"] = parkRecord{count: 1, written: 20000, last: time.Now()}
	mgr.parkWatch.mu.Unlock()
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 1 || adapter.parked[0] != "run-mid" {
		t.Fatalf("paused %v, want the job with least invested work (mid)", adapter.parked)
	}
}

func TestPoolWatchdogLeavesRoomyPoolsAlone(t *testing.T) {
	mgr, adapter, target, _ := overcommitFixture(t)
	place(mgr, adapter, target, "a", 8000, 40000, 5000, true)
	place(mgr, adapter, target, "b", 8000, 40000, 5000, true)
	place(mgr, adapter, target, "c", 8000, 40000, 5000, true)
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 0 {
		t.Fatalf("paused %v with 61k of 100k free", adapter.parked)
	}
}

func TestParkedRunIsRequeuedNotFailed(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Second)
	defer mgr.Close()
	target := Target{ID: "triple", Adapter: "mock", AcceleratorID: "gpu0", Enabled: true}
	work := &domain.Workload{Request: domain.WorkloadRequest{ID: "job", OwnerID: "o", Adapter: "mock"}, Status: domain.WorkloadRunning, ExecutionAttempts: 4}
	if _, _, err := backing.CreateWorkload(ctx, work); err != nil {
		t.Fatal(err)
	}
	if !mgr.retryProviderFailure(ctx, work, target, &BackendError{TargetID: target.ID, Retryable: true, Message: parkedMessage}) {
		t.Fatal("a paused job (not recoverable, 4 attempts) was not requeued")
	}
	latest, err := backing.GetWorkload(ctx, "job")
	if err != nil || latest.Status != domain.WorkloadQueued || !strings.Contains(latest.Decision.Blocker, "paused") || latest.ExecutionAttempts != 3 {
		t.Fatalf("workload %+v err=%v", latest, err)
	}
}

// feedCurve records n jobs writing at total tok/s for several clean ticks.
func feedCurve(mgr *Manager, targetID string, n int, total float64, start time.Time) time.Time {
	w := &mgr.parkWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	w.initLocked()
	jobs := make([]curveJob, n)
	at := start
	for tick := 0; tick <= curveMinSamples+1; tick++ {
		for i := range jobs {
			jobs[i] = curveJob{id: "curve-" + string(rune('a'+i)), written: int64(float64(tick) * total / float64(n)), writing: true}
		}
		w.sampleCurveLocked(targetID, jobs, at)
		at = at.Add(time.Second)
	}
	return at
}

func TestThroughputCurveLearnsCombinedSpeedFromCleanTicks(t *testing.T) {
	mgr, _, target, _ := overcommitFixture(t)
	now := feedCurve(mgr, target.ID, 4, 62, time.Now().Add(-time.Minute))
	stat := mgr.parkWatch.curves[target.ID][4]
	if stat == nil || stat.count < curveMinSamples || stat.mean < 55 || stat.mean > 70 {
		t.Fatalf("curve point for 4 jobs: %+v", stat)
	}
	// a job still reading its prompt makes the tick unclean
	mgr.parkWatch.mu.Lock()
	before := stat.count
	mgr.parkWatch.sampleCurveLocked(target.ID, []curveJob{{id: "curve-a", written: 9999, writing: true}, {id: "new", writing: false}}, now)
	mgr.parkWatch.mu.Unlock()
	if mgr.parkWatch.curves[target.ID][2] != nil || stat.count != before {
		t.Fatal("a tick with a job reading its prompt was sampled")
	}
}

func TestThroughputGovernorStopsAdmittingWhenMoreJobsAreSlower(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	start := time.Now().Add(-time.Minute)
	feedCurve(mgr, target.ID, 4, 62, start)
	feedCurve(mgr, target.ID, 5, 50, start)
	for _, id := range []string{"a", "b", "c", "d"} {
		place(mgr, adapter, target, id, 2000, 2000, 500, true)
	}
	mgr.placementMu.Lock()
	_, reason := mgr.poolAdmitLocked(target.ID, pool, 4000, 2000, true)
	mgr.placementMu.Unlock()
	if !strings.Contains(reason, "tok/s") {
		t.Fatalf("a fifth job was admitted although 5 jobs write slower than 4: %q", reason)
	}
	// an unknown point is explored
	mgr2, adapter2, target2, pool2 := overcommitFixture(t)
	feedCurve(mgr2, target2.ID, 4, 62, start)
	for _, id := range []string{"a", "b", "c", "d"} {
		place(mgr2, adapter2, target2, id, 2000, 2000, 500, true)
	}
	mgr2.placementMu.Lock()
	_, reason = mgr2.poolAdmitLocked(target2.ID, pool2, 4000, 2000, true)
	mgr2.placementMu.Unlock()
	if reason != "" {
		t.Fatalf("an untried job count was not explored: %q", reason)
	}
}

func TestThroughputGovernorAgesPastMeasuredFairShare(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	start := time.Now().Add(-time.Minute)
	feedCurve(mgr, target.ID, 4, 62, start)
	feedCurve(mgr, target.ID, 5, 50, start)
	for _, id := range []string{"a", "b", "c", "d"} {
		place(mgr, adapter, target, id, 2000, 2000, 500, true)
	}
	waiting := &domain.Workload{Request: domain.WorkloadRequest{ID: "starved", Priority: 1}, Status: domain.WorkloadWaiting, CreatedAt: time.Now().Add(-45 * time.Minute)}
	mgr.placementMu.Lock()
	_, reason := mgr.poolAdmitForWorkloadLocked(target.ID, pool, 4000, 2000, waiting, "qwen")
	mgr.placementMu.Unlock()
	if reason != "" {
		t.Fatalf("aged request did not receive the next free slot: %q", reason)
	}
}

func TestThroughputGovernorPausesWhenFewerJobsWereFaster(t *testing.T) {
	mgr, adapter, target, _ := overcommitFixture(t)
	start := time.Now().Add(-time.Minute)
	feedCurve(mgr, target.ID, 4, 62, start)
	feedCurve(mgr, target.ID, 5, 50, start)
	place(mgr, adapter, target, "a", 2000, 2000, 900, true)
	place(mgr, adapter, target, "b", 2000, 2000, 800, true)
	place(mgr, adapter, target, "c", 2000, 2000, 700, true)
	place(mgr, adapter, target, "d", 2000, 2000, 600, true)
	place(mgr, adapter, target, "e", 2000, 2000, 100, true)
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 1 || adapter.parked[0] != "run-e" {
		t.Fatalf("paused %v; want the least-invested job paused because 5 jobs are slower than 4", adapter.parked)
	}
}

// A transient failure of a job whose client does not stream is run again:
// the client gets the answer, not the error (Whisper ran out of GPU memory).
func TestTransientFailureIsRetriedWhenNothingWasDelivered(t *testing.T) {
	ctx := context.Background()
	for _, stream := range []bool{false, true} {
		backing := store.NewMemoryStore()
		mgr := NewManager(quietLogger(), backing, time.Second)
		target := Target{ID: "speech-gpu0", Adapter: "mock", AcceleratorID: "gpu0", Enabled: true}
		work := &domain.Workload{Request: domain.WorkloadRequest{ID: "asr", OwnerID: "o", Adapter: "mock", InteractiveStream: stream}, Status: domain.WorkloadRunning, ExecutionAttempts: 1}
		if _, _, err := backing.CreateWorkload(ctx, work); err != nil {
			t.Fatal(err)
		}
		oom := &BackendError{TargetID: target.ID, Status: 500, Retryable: true, RetryAfter: 5 * time.Second, Message: "speech server returned 500: OutOfMemoryError: CUDA out of memory"}
		retried := mgr.retryProviderFailure(ctx, work, target, oom)
		if retried == stream {
			t.Fatalf("stream=%v: retried=%v", stream, retried)
		}
		mgr.Close()
	}
}

// A controller restart ends a llama.cpp or speech run (an HTTP request held
// by the old process). With nothing delivered to a client that does not
// stream, the job runs again instead of failing; a streaming client's job
// still fails (its connection went with the controller).
func TestControllerRestartRerunsRequestBoundJobs(t *testing.T) {
	for _, stream := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		backing := store.NewMemoryStore()
		now := time.Now().UTC()
		request := domain.WorkloadRequest{ID: "restart-rerun", OwnerID: "owner", Adapter: "llamacpp", InteractiveStream: stream,
			Payload: json.RawMessage(`{"model":"m","messages":[{"role":"user","content":"hello"}]}`)}
		if _, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: request, Status: domain.WorkloadRunning,
			Plan:      &domain.ExecutionPlan{ID: "plan", WorkloadID: request.ID, TargetID: "llm", AcceleratorID: "gpu-0"},
			Execution: &domain.ExecutionHandle{ExternalID: "http-run-from-dead-controller", StartedAt: now},
			CreatedAt: now, UpdatedAt: now, StartedAt: &now, ExecutionAttempts: 1}); err != nil {
			t.Fatal(err)
		}
		manager := NewManager(quietLogger(), backing, time.Second)
		manager.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", nil))
		manager.Start(ctx)
		recovered, err := manager.Get(ctx, request.ID)
		failed := err == nil && recovered.Status == domain.WorkloadFailed
		if failed != stream {
			t.Fatalf("stream=%v: %+v err=%v", stream, recovered, err)
		}
		cancel()
		manager.Close()
	}
}

func TestPoolLearnsAnswerGrowthPerModel(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	place(mgr, adapter, target, "running", 8000, 90000, 100, true)
	mgr.learnAnswer(&domain.Workload{Request: domain.WorkloadRequest{Payload: json.RawMessage(`{"model":"27b"}`)}, Execution: &domain.ExecutionHandle{Performance: &domain.ExecutionPerformance{CompletionTokens: 90000}}})
	mgr.placementMu.Lock()
	defer mgr.placementMu.Unlock()
	if _, reason := mgr.poolAdmitLocked(target.ID, pool, 98000, 8000, false, "27b"); reason == "" {
		t.Fatal("ignored the model's learned answer length")
	}
	if over, reason := mgr.poolAdmitLocked(target.ID, pool, 98000, 8000, false, "other"); !over || reason != "" {
		t.Fatalf("another model inherited learning: %v %q", over, reason)
	}
}

func TestPoolStreamOnlyConcurrencyUsesActualContext(t *testing.T) {
	mgr, adapter, target, pool := overcommitFixture(t)
	pool.PoolTokens = 92000
	for i := 0; i < 8; i++ {
		mgr.placementMu.Lock()
		_, reason := mgr.poolAdmitLocked(target.ID, pool, 22000, 2000, false)
		mgr.placementMu.Unlock()
		if reason != "" {
			t.Fatalf("stream %d blocked with room in actual use: %s", i+1, reason)
		}
		place(mgr, adapter, target, string(rune('a'+i)), 2000, 20000, 100, false)
	}
}

func TestPoolWatchdogUsesReasoningOnlyAsLastResort(t *testing.T) {
	mgr, adapter, target, _ := overcommitFixture(t)
	for _, job := range []struct {
		id        string
		written   int64
		reasoning bool
	}{
		{"content", 1000, false}, {"reasoning", 10, true}, {"big", 96000, false},
	} {
		place(mgr, adapter, target, job.id, 1000, 99000, job.written, true)
		s := newStreamSession(func([]byte) error { return nil })
		s.poolResumeSupported = true
		field := "content"
		if job.reasoning {
			field = "reasoning_content"
		}
		s.recordForwardedLocked([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"" + field + "\":\"partial\"}}]}\n\n"))
		mgr.asyncRuns.Store(job.id, asyncRunRef{adapter: adapter, runID: "run-" + job.id, session: s})
	}
	mgr.checkOvercommittedPools(context.Background(), time.Now())
	if len(adapter.parked) != 1 || adapter.parked[0] != "run-content" {
		t.Fatalf("paused %v instead of content stream", adapter.parked)
	}
}
