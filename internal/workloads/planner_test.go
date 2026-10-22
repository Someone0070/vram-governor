package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func plannerFixture(t *testing.T) (*Manager, *store.MemoryStore) {
	t.Helper()
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	// This execution fixture models admission signals one second apart. Resource
	// exhaustion is exercised separately with explicitly exhausted budgets.
	m.planner.queueIntervals = capability.Measure([]float64{time.Second.Seconds()})
	if _, err := backing.UpsertNode(ctx, &domain.Node{ID: "n", Accelerators: []domain.Accelerator{{ID: "n-gpu0", VRAMTotalMB: 12000, VRAMFreeMB: 12000}, {ID: "n-gpu1", VRAMTotalMB: 16000, VRAMFreeMB: 16000}, {ID: "n-gpu2", VRAMTotalMB: 11000, VRAMFreeMB: 11000}}}); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{2, 3} {
		id := fmt.Sprintf("n-route%d", n)
		companions := []string{"n-gpu1"}
		speed := 31.0
		slots := 7
		if n == 3 {
			companions = append(companions, "n-gpu2")
			speed = 40.9
			slots = 16
		}
		resident := []string{}
		if n == 2 {
			resident = []string{"27B"}
		}
		m.RegisterTarget(Target{ID: id, NodeID: "n", Adapter: "llamacpp", AcceleratorID: "n-gpu0", CompanionAcceleratorIDs: companions, Models: []string{"27B"}, ResidentModels: resident, Enabled: true, SupportsModelLifecycle: true, ModelPools: map[string]ModelPool{"27B": {Slots: slots, PoolTokens: 60000, MaxRequestTokens: 60000, DecodeTPS: speed, PromptTPS: 1000}}})
		cards := append([]string{"n-gpu0"}, companions...)
		at := time.Now()
		o := capability.LoadObservation{NodeID: "n", TargetID: id, Model: "27B", Cards: cards, Outcome: "loaded", Tier: "disk", WallSeconds: 8}
		if err := backing.AppendCapability(ctx, capability.Record{ID: id, At: at, Kind: "load", Load: &o}); err != nil {
			t.Fatal(err)
		}
		m.parkWatch.mu.Lock()
		if m.parkWatch.curves == nil {
			m.parkWatch.curves = map[string]map[int]*tpsStat{}
		}
		m.parkWatch.curves[id] = map[int]*tpsStat{}
		for c := 1; c <= slots; c++ {
			rate := 31 + 3*float64(c-1)
			if n == 3 {
				rate = 40.9 + 6.5*float64(c-1)
			}
			m.parkWatch.curves[id][c] = &tpsStat{model: "27B", mean: rate, count: 10, last: at}
		}
		m.parkWatch.mu.Unlock()
	}
	for i := 0; i < 7; i++ {
		id := fmt.Sprintf("job-%d", i)
		_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: "owner", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"27B","max_tokens":1000}`), Bounds: domain.WorkloadBounds{MaxOutput: 1000}}, Status: domain.WorkloadWaiting, CreatedAt: time.Now().Add(-time.Duration(7-i) * time.Second)})
		if err != nil {
			t.Fatal(err)
		}
	}
	return m, backing
}
func TestPlannerShadowStoresScoresWithoutAdmissionMutation(t *testing.T) {
	m, b := plannerFixture(t)
	defer m.Close()
	ctx := context.Background()
	before, _ := b.ListWorkloads(ctx)
	targets := m.Targets()
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	decisions, err := b.ListPlannerDecisions(ctx, time.Time{}, 100)
	if err != nil || len(decisions) != 1 {
		t.Fatalf("decisions=%+v err=%v", decisions, err)
	}
	d := decisions[0]
	if d.PredictedMakespan >= d.KeepMakespan || len(d.Reasons) == 0 || d.Plan.Holds[0].Placement.ID != "n-route3" {
		t.Fatalf("decision=%+v", d)
	}
	after, _ := b.ListWorkloads(ctx)
	sort.Slice(before, func(i, j int) bool { return before[i].Request.ID < before[j].Request.ID })
	sort.Slice(after, func(i, j int) bool { return after[i].Request.ID < after[j].Request.ID })
	if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(targets, m.Targets()) {
		t.Fatal("shadow changed admission facts")
	}
	for _, card := range []string{"n-gpu0", "n-gpu1", "n-gpu2"} {
		if _, err := b.GetAcceleratorLease(ctx, card); err != store.ErrNotFound {
			t.Fatalf("shadow acquired lease %s: %v", card, err)
		}
	}
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	ds, _ := b.ListPlannerDecisions(ctx, time.Time{}, 100)
	if len(ds) != 1 {
		t.Fatal("duplicate snapshot decision")
	}
	done := d.At.Add(100 * time.Second)
	for _, w := range after {
		w.Status = domain.WorkloadSucceeded
		w.FinishedAt = &done
		if _, err := b.UpdateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	m.planner.scoresAt = time.Time{} // Next admission cadence observes completed outcomes.
	m.planner.derived.at = time.Time{}
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	ds, _ = b.ListPlannerDecisions(ctx, time.Time{}, 100)
	if ds[0].ActualSeconds == nil || *ds[0].ActualSeconds != 100 || ds[0].PredictionErrorSeconds == nil {
		t.Fatalf("unscored: %+v", ds)
	}
}
func TestPlannerSignalSeparateAndOff(t *testing.T) {
	m, b := plannerFixture(t)
	defer m.Close()
	if err := m.ConfigurePlanner("bad"); err == nil {
		t.Fatal("invalid mode accepted")
	}
	if err := m.ConfigurePlanner("off"); err != nil {
		t.Fatal(err)
	}
	m.signal()
	select {
	case <-m.kick:
	default:
		t.Fatal("admission lost signal")
	}
	select {
	case <-m.planner.kick:
	default:
		t.Fatal("planner lost signal")
	}
	if err := m.plannerPass(context.Background()); err != nil {
		t.Fatal(err)
	}
	ds, _ := b.ListPlannerDecisions(context.Background(), time.Time{}, 10)
	if len(ds) != 0 {
		t.Fatal("off stored decision")
	}
}
func TestPlannerShadowLoopDebouncesAndStops(t *testing.T) {
	m, b := plannerFixture(t)
	defer m.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { m.plannerLoop(ctx); close(done) }()
	for i := 0; i < 20; i++ {
		m.signal()
	}
	deadline := time.After(4 * time.Second)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		ds, _ := b.ListPlannerDecisions(ctx, time.Time{}, 10)
		if len(ds) > 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("shadow loop did not store")
		case <-tick.C:
		}
	}
	select {
	case <-m.kick:
	default:
		t.Fatal("shadow consumed admission wakeup")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shadow loop did not stop")
	}
}

func TestPlannerSnapshotIncludesStartingInstanceBeforeAdvertisement(t *testing.T) {
	ctx := context.Background()
	b := store.NewMemoryStore()
	m := NewManager(quietLogger(), b, time.Second)
	defer m.Close()
	_, err := b.UpsertNode(ctx, &domain.Node{ID: "n", Accelerators: []domain.Accelerator{{ID: "n-gpu0", VRAMTotalMB: 8000, VRAMFreeMB: 8000}}})
	if err != nil {
		t.Fatal(err)
	}
	instance, err := b.CreateInstance(ctx, domain.InstanceSpec{NodeID: "n", ModelID: "m", ModelPath: "/m.gguf", Cards: []string{"n-gpu0"}, Devices: []string{"CUDA0"}, TensorSplit: []float64{1}, Context: 4096, Slots: 1})
	if err != nil {
		t.Fatal(err)
	}
	instance.State = "starting"
	if err := b.UpdateInstance(ctx, instance, instance.Revision); err != nil {
		t.Fatal(err)
	}
	s, err := m.PlannerSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Placements) != 1 || s.Placements[0].ID != instance.TargetID || s.Placements[0].LoadingSeconds != -1 || !s.Placements[0].SpeedUnknown || s.Placements[0].Context != 4096 {
		t.Fatalf("missing starting instance: %+v", s)
	}
	if len(m.Targets()) != 0 {
		t.Fatal("snapshot registered an instance target")
	}
}
