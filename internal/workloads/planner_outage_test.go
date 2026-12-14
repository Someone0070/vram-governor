package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"runtime"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

// The fixture keeps historical plans as large as the live queue, as in the
// production journal. Its history must not be decoded on each admission signal.
func outageFixture(tb testing.TB, jobs int) (*Manager, *store.MemoryStore) {
	tb.Helper()
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	tb.Cleanup(m.Close)
	cards := []string{"cmp170-gpu0", "cmp170-gpu1", "cmp170-gpu2"}
	for _, n := range []*domain.Node{{ID: "cmp170", Accelerators: []domain.Accelerator{{ID: cards[0], VRAMTotalMB: 24000}, {ID: cards[1], VRAMTotalMB: 24000}, {ID: cards[2], VRAMTotalMB: 24000}}}, {ID: "780m", Accelerators: []domain.Accelerator{{ID: "780m-gpu0", VRAMTotalMB: 12000}}}} {
		if _, err := b.UpsertNode(ctx, n); err != nil {
			tb.Fatal(err)
		}
	}
	models := []string{"qwen3.8-27b-q5_k_m", "gemma-4-31b-it"}
	for i := len(models); i < 25; i++ {
		models = append(models, fmt.Sprintf("model-%d", i))
	}
	for i := 0; i < 12; i++ {
		cs, node := cards, "cmp170"
		if i%4 == 3 {
			cs, node = []string{"780m-gpu0"}, "780m"
		} else if i%3 != 0 {
			cs = cards[i%3 : i%3+1]
		}
		pools := map[string]ModelPool{}
		for _, model := range models {
			pools[model] = ModelPool{Slots: 4, PoolTokens: 32768, MaxRequestTokens: 8192, DecodeTPS: 40, PromptTPS: 400}
		}
		m.RegisterTarget(Target{ID: fmt.Sprintf("route-%d", i), NodeID: node, Adapter: "llamacpp", AcceleratorID: cs[0], CompanionAcceleratorIDs: cs[1:], Models: models, ModelPools: pools, Slots: 4, ContextLimit: 8192, Enabled: true, SupportsModelLifecycle: true})
	}
	for i := 0; i < 200; i++ {
		model := models[i%len(models)]
		target := fmt.Sprintf("route-%d", i%12)
		if err := b.AppendCapability(ctx, capability.Record{ID: fmt.Sprint("cap-", i), At: time.Now(), Kind: "load", Load: &capability.LoadObservation{Model: model, TargetID: target, NodeID: "cmp170", Cards: cards, Identity: capability.Identity{GGUF: capability.File{Path: model, Size: 20000000000}}, Config: capability.Config{Context: 32768, Slots: 4}, Outcome: "loaded", Tier: "disk", WallSeconds: 12, MemoryIncomplete: true}}); err != nil {
			tb.Fatal(err)
		}
	}
	spec := instanceTestResolved(3).Spec
	spec.NodeID = "cmp170"
	spec.ModelID = models[1]
	spec.Cards = cards
	spec.Context = 32768
	spec.Slots = 4
	spec.MaxRequestTokens = 8192
	instance, err := b.CreateInstance(ctx, spec)
	if err != nil {
		tb.Fatal(err)
	}
	instance.State = "ready"
	if err = b.UpdateInstance(ctx, instance, instance.Revision); err != nil {
		tb.Fatal(err)
	}
	var assignments []planner.Assignment
	for i := 0; i < jobs; i++ {
		id := fmt.Sprint("job-", i)
		if _, _, err := b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: id, Adapter: "llamacpp", Payload: json.RawMessage(fmt.Sprintf("{\"model\":\"%s\",\"max_tokens\":256}", models[0])), Bounds: domain.WorkloadBounds{MaxOutput: 256, ContextTokens: 1024}}, Status: domain.WorkloadWaiting, CreatedAt: time.Now()}); err != nil {
			tb.Fatal(err)
		}
		assignments = append(assignments, planner.Assignment{JobID: id, PlacementID: "route-0", Finish: float64(i + 1)})
	}
	for i := 0; i < 650; i++ {
		actual := float64(jobs) + float64(i%5)
		now := time.Now()
		if err := b.SavePlannerDecision(ctx, store.PlannerDecision{ID: fmt.Sprint("old-", i), At: time.Now().Add(-time.Duration(650-i) * time.Second), KeepMakespan: float64(jobs), PredictedMakespan: float64(jobs), ActualSeconds: &actual, ActualFinishedAt: &now, Plan: planner.Plan{Assignments: assignments}}); err != nil {
			tb.Fatal(err)
		}
	}
	return m, b
}

func BenchmarkPlannerOutageSnapshot(b *testing.B) {
	m, _ := outageFixture(b, 100)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := m.PlannerSnapshot(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkPlannerOutageSearch(b *testing.B) {
	m, _ := outageFixture(b, 100)
	s, err := m.PlannerSnapshot(context.Background())
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := planner.SearchWithBudget(s, 1)
		if len(p.Assignments)+len(p.Unplaced) != len(s.Jobs) {
			b.Fatal("lost work")
		}
	}
}

func TestPlannerOutageCalibration(t *testing.T) {
	m, b, _ := plannerExecutorFixture(t)
	defer m.Close()
	if err := m.plannerPass(context.Background()); err != nil {
		t.Fatal(err)
	}
	ds, _ := b.ListPlannerDecisions(context.Background(), time.Time{}, 1)
	t.Log("resources", planner.HostResources(), "health", m.PlannerHealth(), "interval", m.planner.queueIntervals, "cost", m.planner.evaluationSamples, "decisions", len(ds), "plan", m.planner.ramPlan.BudgetStop, m.planner.ramPlan.Evaluations)
	if len(ds) == 0 {
		t.Fatal("no decision")
	}
}

func TestPlannerOutageFlatAcross1000Passes(t *testing.T) {
	for _, jobs := range []int{50, 300} {
		t.Run(fmt.Sprint(jobs), func(t *testing.T) {
			m, _ := outageFixture(t, jobs)
			ctx := context.Background()
			for i := 0; i < 3; i++ {
				if _, err := m.PlannerSnapshot(ctx); err != nil {
					t.Fatal(err)
				}
			}
			runtime.GC()
			var start runtime.MemStats
			runtime.ReadMemStats(&start)
			var first, last uint64
			for block := 0; block < 10; block++ {
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				for i := 0; i < 100; i++ {
					s, err := m.PlannerSnapshot(ctx)
					if err != nil {
						t.Fatal(err)
					}
					if len(s.Jobs) != jobs {
						t.Fatal("lost queued jobs")
					}
					p := planner.SearchWithBudget(s, 1)
					if len(p.Assignments)+len(p.Unplaced) != jobs {
						t.Fatal("search lost jobs")
					}
				}
				runtime.ReadMemStats(&after)
				cost := (after.TotalAlloc - before.TotalAlloc) / 100
				if block == 0 {
					first = cost
				}
				last = cost
			}
			runtime.GC()
			var end runtime.MemStats
			runtime.ReadMemStats(&end)
			// Tolerance is the measured cost of one warm pass, not a machine-specific
			// byte threshold. A retained pass per call fails this by orders of magnitude.
			if end.HeapAlloc > start.HeapAlloc+first {
				t.Fatalf("retained growth %d exceeds one measured pass %d", end.HeapAlloc-start.HeapAlloc, first)
			}
			if last > first+first/10 {
				t.Fatalf("allocations grew: first=%d last=%d", first, last)
			}
			t.Logf("1000 passes jobs=%d bytes/pass first=%d last=%d retained start=%d end=%d", jobs, first, last, start.HeapAlloc, end.HeapAlloc)
		})
	}
}

func TestPlannerOutageIdleInstanceAdmissionFallback(t *testing.T) {
	for _, mode := range []string{"off", "shadow", "live"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			b := store.NewMemoryStore()
			m := NewManager(quietLogger(), b, time.Second)
			defer m.Close()
			if err := m.SetPlannerRuntime(ctx, mode, nil); err != nil {
				t.Fatal(err)
			}
			spec := instanceTestResolved(3).Spec
			spec.ModelID = "gemma"
			v, err := b.CreateInstance(ctx, spec)
			if err != nil {
				t.Fatal(err)
			}
			v.State = "ready"
			if err = b.UpdateInstance(ctx, v, v.Revision); err != nil {
				t.Fatal(err)
			}
			m.RegisterTarget(Target{ID: "qwen-route", NodeID: "n", Adapter: "llamacpp", AcceleratorID: spec.Cards[0], CompanionAcceleratorIDs: spec.Cards[1:], Models: []string{"qwen"}, Enabled: true})
			if _, _, err = b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "waiting", Adapter: "llamacpp", Payload: json.RawMessage("{\"model\":\"qwen\"}")}, Status: domain.WorkloadWaiting, CreatedAt: time.Now()}); err != nil {
				t.Fatal(err)
			}
			m.planner.mu.Lock()
			m.planner.passStarted = time.Now().Add(-time.Second)
			m.planner.passExpected = time.Millisecond
			m.planner.preferred = map[string]string{"qwen": "stale"}
			m.planner.mu.Unlock()
			status, err := m.PlannerStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if status["healthy"] != false {
				t.Fatal(status)
			}
			if m.plannerPreferred("qwen") != "" {
				t.Fatal("stale preference survived")
			}
			rows, err := m.refreshInstanceHolds(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || rows[0].DesiredState != "stopped" {
				t.Fatal("idle contested instance was not drained", rows)
			}
			m.mu.RLock()
			blocked := m.instanceTargetBlockerLocked(m.targets["qwen-route"])
			m.mu.RUnlock()
			if blocked == "" {
				t.Fatal("released cards before node stop")
			}
			m.SetNodeControl(func(context.Context, string, string, map[string]any, string) (map[string]any, error) {
				return map[string]any{}, nil
			})
			if err = m.advanceInstance(ctx, v.ID); err != nil {
				t.Fatal(err)
			}
			if _, err = m.refreshInstanceHolds(ctx); err != nil {
				t.Fatal(err)
			}
			m.mu.RLock()
			blocked = m.instanceTargetBlockerLocked(m.targets["qwen-route"])
			m.mu.RUnlock()
			if blocked != "" {
				t.Fatal("cards still blocked after stop", blocked)
			}
		})
	}
}

func TestPlannerOutageCacheIdentity(t *testing.T) {
	m, b := outageFixture(t, 50)
	for i := 0; i < 3; i++ {
		if _, err := m.PlannerSnapshot(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	key := m.planner.snapshotKey
	for i := 0; i < 5; i++ {
		if _, err := m.PlannerSnapshot(context.Background()); err != nil {
			t.Fatal(err)
		}
		if key != m.planner.snapshotKey {
			t.Fatal("unchanged facts invalidated snapshot")
		}
	}
	w, _ := b.GetWorkload(context.Background(), "job-0")
	w.Status = domain.WorkloadRunning
	if _, err := b.UpdateWorkload(context.Background(), w); err != nil {
		t.Fatal(err)
	}
	m.planner.derived.at = time.Time{} // Advance to the next admission cadence.
	if _, err := m.PlannerSnapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if key == m.planner.snapshotKey {
		t.Fatal("changed work reused stale snapshot")
	}
}

func TestPlannerOutageFallbackPreservesOwnQueuedAndRunningWork(t *testing.T) {
	for _, status := range []domain.WorkloadStatus{domain.WorkloadQueued, domain.WorkloadRunning} {
		t.Run(string(status), func(t *testing.T) {
			ctx := context.Background()
			b := store.NewMemoryStore()
			m := NewManager(quietLogger(), b, time.Second)
			defer m.Close()
			spec := instanceTestResolved(3).Spec
			v, err := b.CreateInstance(ctx, spec)
			if err != nil {
				t.Fatal(err)
			}
			v.State = "ready"
			if err = b.UpdateInstance(ctx, v, v.Revision); err != nil {
				t.Fatal(err)
			}
			m.RegisterTarget(Target{ID: "other", NodeID: "n", Adapter: "llamacpp", AcceleratorID: spec.Cards[0], Models: []string{"other"}, Enabled: true})
			for i, model := range []string{"m", "other"} {
				state := status
				if i == 1 {
					state = domain.WorkloadWaiting
				}
				_, _, err = b.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i), Adapter: "llamacpp", Payload: json.RawMessage(fmt.Sprintf("{\"model\":\"%s\"}", model))}, Status: state, CreatedAt: time.Now()})
				if err != nil {
					t.Fatal(err)
				}
			}
			rows, err := m.refreshInstanceHolds(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if rows[0].DesiredState == "stopped" {
				t.Fatal("stopped instance with own work")
			}
		})
	}
}

func BenchmarkPlannerOutageUnchangedPass(b *testing.B) {
	m, _ := outageFixture(b, 100)
	for i := 0; i < 3; i++ {
		if err := m.plannerPass(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := m.plannerPass(context.Background()); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPlannerOutageStateLockCannotBlockAdmissionOrHealth(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	if m.plannerPreferred("m") != "" {
		t.Fatal("used unavailable preference")
	}
	if m.plannerAssignedTarget(context.Background(), "job", "m") != "" {
		t.Fatal("used unavailable assignment")
	}
	if m.plannerAdmissionBlocked(Target{ID: "t"}, "m") {
		t.Fatal("unavailable planner fenced admission")
	}
	status, err := m.PlannerStatus(context.Background())
	if err != nil || status["healthy"] != false {
		t.Fatal(status, err)
	}
}
