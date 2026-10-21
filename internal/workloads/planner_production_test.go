package workloads

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"sync"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func productionPlannerSnapshot(t *testing.T) (*Manager, planner.Snapshot) {
	t.Helper()
	m, backing := outageFixture(t, 29)
	ctx := context.Background()
	// A stopped instance is present in the inventory without double-booking the
	// three cards occupied by the resident qwen router.
	instances, err := backing.ListInstances(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, instance := range instances {
		instance.State = "stopped"
		instance.DesiredState = "stopped"
		if err := backing.UpdateInstance(ctx, instance, instance.Revision); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 13; i++ {
		w, err := backing.GetWorkload(ctx, fmt.Sprint("job-", i))
		if err != nil {
			t.Fatal(err)
		}
		w.Status = domain.WorkloadRunning
		w.Plan = &domain.ExecutionPlan{TargetID: "route-0"}
		if _, err = backing.UpdateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	targets := m.Targets()
	for _, target := range targets {
		if target.ID == "route-0" {
			target.ResidentModels = []string{"qwen3.8-27b-q5_k_m"}
			target.Active = 13
			pool := target.ModelPools["qwen3.8-27b-q5_k_m"]
			pool.Slots = 16
			pool.PoolTokens = 131072
			target.ModelPools["qwen3.8-27b-q5_k_m"] = pool
			m.RegisterTarget(target)
		}
	}
	for _, adapter := range []string{"speech", "comfy"} {
		m.RegisterTarget(Target{ID: adapter, Adapter: adapter, NodeID: "780m", AcceleratorID: "780m-gpu0", Enabled: true, Slots: 1, StandaloneVRAMMB: 1024})
		if err := backing.AppendCapability(ctx, capability.Record{ID: adapter + "-load", At: time.Now(), Kind: "load", Load: &capability.LoadObservation{Model: adapter + ":*", TargetID: adapter, NodeID: "780m", Cards: []string{"780m-gpu0"}, WallSeconds: 3, Outcome: "loaded", Buffers: map[string]capability.Buffers{"780m-gpu0": {Model: 1024}}}}); err != nil {
			t.Fatal(err)
		}
	}
	s, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Jobs) != 29 {
		t.Fatalf("jobs=%d", len(s.Jobs))
	}
	// PostgreSQL persists new journal bodies outside the controller heap.
	// The MemoryStore fixture would instead retain every new full plan in Go.
	m.store = productionJournal{backing}
	return m, s
}

func TestPlannerProductionPeak(t *testing.T) {
	// Reproduce the reported controller footprint as well as the queue shape.
	controllerBaseline := make([]byte, 90<<20)
	defer runtime.KeepAlive(controllerBaseline)
	m, s := productionPlannerSnapshot(t)
	runtime.GC()
	var start runtime.MemStats
	runtime.ReadMemStats(&start)
	peak := start.HeapAlloc
	done := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		for {
			select {
			case <-done:
				return
			default:
			}
			var mem runtime.MemStats
			runtime.ReadMemStats(&mem)
			peak = max(peak, mem.HeapAlloc)
			runtime.Gosched()
		}
	}()
	var stopOnce sync.Once
	stopSampling := func() { stopOnce.Do(func() { close(done); <-sampled }) }
	defer stopSampling()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	envelope := productionMemoryEnvelope(t, start, 0)
	oldLimit := debug.SetMemoryLimit(int64(envelope.SoftLimit))
	defer debug.SetMemoryLimit(oldLimit)
	b := planner.BeginMeasuredPass(ctx, planner.Resources{MemoryBytes: envelope.Allocation, CPUShare: float64(runtime.GOMAXPROCS(0))})
	p := planner.SearchWithin(s, b)
	fullEnvelope := productionMemoryEnvelope(t, start, b.PeakEvaluationBytes())
	fullBudget := planner.BeginMeasuredPass(context.Background(), planner.Resources{MemoryBytes: fullEnvelope.Allocation, CPUShare: float64(runtime.GOMAXPROCS(0))})
	if err := m.plannerPass(planner.WithPassBudget(context.Background(), fullBudget)); err != nil {
		t.Fatal(err)
	}
	if len(m.planner.ramPlan.Assignments) != len(s.Jobs) || len(m.planner.ramPlan.Unplaced) != 0 {
		t.Fatal("full pass lost jobs")
	}
	stopSampling()
	var end runtime.MemStats
	runtime.ReadMemStats(&end)
	peak = max(peak, end.HeapAlloc, fullBudget.PeakHeapBytes(), b.PeakHeapBytes())
	if len(p.Assignments) != len(s.Jobs) || len(p.Unplaced) != 0 {
		t.Fatal("lost work")
	}
	if peak > start.HeapAlloc+b.AllocationCeiling() || peak > envelope.SoftLimit {
		t.Fatalf("peak=%d ceiling=%d soft=%d", peak, b.AllocationCeiling(), envelope.SoftLimit)
	}
	if end.TotalAlloc-start.TotalAlloc > b.AllocationCeiling() {
		t.Fatal("allocation ceiling exceeded")
	}
	t.Logf("envelope=%+v unplaced=%d", envelope, len(p.Unplaced))

	t.Logf("peak_heap=%d start_heap=%d allocated=%d evaluations=%d stop=%s candidates=%d placements=%d", peak, start.HeapAlloc, end.TotalAlloc-start.TotalAlloc, p.Evaluations, b.Reason(), len(s.Candidates), len(s.Placements))
}

func productionMemoryEnvelope(t *testing.T, baseline runtime.MemStats, evaluation uint64) planner.MemoryEnvelope {
	t.Helper()
	rss := baseline.Sys - baseline.HeapReleased
	files := map[string]string{
		"/proc/self/status":             "VmRSS: " + strconv.FormatUint((rss+1023)/1024, 10) + " kB\n",
		"/proc/meminfo":                 "MemTotal: 4194304 kB\n",
		"/sys/fs/cgroup/memory.max":     "4294967296",
		"/sys/fs/cgroup/memory.current": "1610612736",
	}
	envelope, known := planner.DeriveMemoryEnvelope(func(p string) ([]byte, error) {
		v, ok := files[filepath.ToSlash(p)]
		if !ok {
			return nil, os.ErrNotExist
		}
		return []byte(v), nil
	}, rss, evaluation)
	if !known {
		t.Fatal("missing memory envelope")
	}
	return envelope
}

func TestPlannerProduction1000Passes(t *testing.T) {
	m, s := productionPlannerSnapshot(t)
	ctx := context.Background()
	pass := func() uint64 {
		t.Helper()
		// Force actual search on every pass while preserving the non-empty queue.
		m.planner.mu.Lock()
		m.planner.lastDigest = ""
		m.planner.mu.Unlock()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		e := productionMemoryEnvelope(t, before, 0)
		b := planner.BeginMeasuredPass(ctx, planner.Resources{MemoryBytes: e.Allocation, CPUShare: float64(runtime.GOMAXPROCS(0))})
		if err := m.plannerPass(planner.WithPassBudget(ctx, b)); err != nil {
			t.Fatal(err)
		}
		runtime.ReadMemStats(&after)
		if len(m.planner.ramPlan.Assignments)+len(m.planner.ramPlan.Unplaced) != len(s.Jobs) {
			t.Fatalf("lost work: %+v", m.plannerHealthLocked())
		}
		if after.TotalAlloc-before.TotalAlloc > b.AllocationCeiling() {
			t.Fatal("pass exceeded allocation allowance")
		}
		return after.TotalAlloc - before.TotalAlloc
	}
	// Warm every documented cache before measuring retained growth.
	warm := max(pass(), pass())
	runtime.GC()
	var start, end runtime.MemStats
	runtime.ReadMemStats(&start)
	var first, last, peak uint64
	for i := 0; i < 1000; i++ {
		cost := pass()
		if i == 0 {
			first = cost
		}
		last = cost
		peak = max(peak, cost)
	}
	runtime.GC()
	runtime.ReadMemStats(&end)
	if end.HeapAlloc > start.HeapAlloc+warm {
		t.Fatalf("retained growth=%d measured warm pass=%d", end.HeapAlloc-start.HeapAlloc, warm)
	}
	capacity := m.plannerEvidenceCapacity()
	if len(m.planner.capRecords) > capacity || len(m.planner.historyRows) > capacity || len(m.planner.pendingScores) > capacity || len(m.planner.scatterRatios) > capacity {
		t.Fatal("cache bound exceeded")
	}
	t.Logf("1000 full passes first_alloc=%d last_alloc=%d max_alloc=%d retained_start=%d retained_end=%d warm_allowance=%d", first, last, peak, start.HeapAlloc, end.HeapAlloc, warm)
}

type productionJournal struct{ *store.MemoryStore }

func (productionJournal) SavePlannerDecision(context.Context, store.PlannerDecision) error {
	return nil
}
