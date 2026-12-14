package workloads

import (
	"context"
	"math"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestFleetAggregationFakeClock(t *testing.T) {
	now := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	since := now.Add(-time.Hour)
	at := func(minutes float64) *time.Time {
		v := since.Add(time.Duration(minutes * float64(time.Minute)))
		return &v
	}
	row := func(id, model string, start, end float64, status domain.WorkloadStatus, ttft float64) store.TraceRow {
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: id}, Status: status, CreatedAt: *at(start - 1), StartedAt: at(start), Plan: &domain.ExecutionPlan{Model: model, TargetID: "split", AcceleratorID: "a"}, Execution: &domain.ExecutionHandle{StartedAt: *at(start), Performance: &domain.ExecutionPerformance{TTFTMS: ttft}}}
		var finish *time.Time
		if status != domain.WorkloadRunning {
			finish = at(end)
			w.FinishedAt = finish
		}
		return store.TraceRow{Workload: w, Reservations: []store.TraceReservation{{AdmittedAt: *at(start), ReleasedAt: finish, Model: model, TargetID: "split", AcceleratorIDs: []string{"a", "b"}, Concurrency: 1}}}
	}
	rows := []store.TraceRow{
		row("old", "A", -10, 10, domain.WorkloadSucceeded, 1000),
		row("overlap", "A", 5, 15, domain.WorkloadSucceeded, 1000),
		row("next", "B", 20, 30, domain.WorkloadSucceeded, 2000),
		row("running", "C", 50, 60, domain.WorkloadRunning, 1000),
		{Workload: &domain.Workload{Request: domain.WorkloadRequest{ID: "q1", Payload: []byte(`{"model":"B"}`)}, Status: domain.WorkloadQueued, CreatedAt: *at(-60)}},
		{Workload: &domain.Workload{Request: domain.WorkloadRequest{ID: "q2", Payload: []byte(`{"model":"B"}`)}, Status: domain.WorkloadWaiting, CreatedAt: *at(45)}},
	}
	// Outside-window work never contributes failures or busy time.
	rows = append(rows, row("ancient", "A", -30, -20, domain.WorkloadFailed, 1000))
	for i := 0; i < 7; i++ {
		rows = append(rows, store.TraceRow{Workload: &domain.Workload{Request: domain.WorkloadRequest{ID: string(rune('f' + i))}, Status: domain.WorkloadCancelled, CreatedAt: *at(30), FinishedAt: at(31 + float64(i)), Error: "stream client disconnected"}})
	}
	nodes := []*domain.Node{{Accelerators: []domain.Accelerator{{ID: "a", Model: "GPU A", VRAMUsedMB: 4000, VRAMFreeMB: 8000}, {ID: "b", Model: "GPU B", VRAMUsedMB: 3000, VRAMFreeMB: 9000}, {ID: "idle", Model: "Idle", VRAMFreeMB: 12000}}}}
	targets := []Target{{ID: "split", AcceleratorID: "a", CompanionAcceleratorIDs: []string{"b"}, ResidentModels: []string{"C"}}}
	loads := []*domain.ResidencyTransition{
		{Model: "B", ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionSucceeded, StartedAt: at(18), FinishedAt: at(20)},
		{Model: "B", ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionSucceeded, StartedAt: at(25), FinishedAt: at(29)},
		{Model: "A", ToTier: domain.ResidencyWarmRAM, Status: domain.ResidencyTransitionSucceeded, StartedAt: at(10), FinishedAt: at(11)},
	}
	got := AggregateFleet(now, time.Hour, nodes, targets, rows, loads)
	if len(got.Cards) != 3 {
		t.Fatalf("cards=%+v", got.Cards)
	}
	for _, c := range got.Cards {
		want := 35.0 / 60
		if c.ID == "idle" {
			want = 0
		}
		if math.Abs(c.BusyShare-want) > 1e-9 {
			t.Fatalf("%s busy=%f want %f", c.ID, c.BusyShare, want)
		}
	}
	if got.Cards[0].UsedVRAMMB != 4000 || got.Cards[0].FreeVRAMMB != 8000 || len(got.Cards[1].Models) != 1 || got.Cards[1].Models[0] != "C" {
		t.Fatalf("live cards=%+v", got.Cards)
	}
	if len(got.Queue) != 2 || got.Queue[0].Model != "B" || got.Queue[0].Queued != 2 || got.Queue[0].OldestWait != 7200 || got.Queue[1].Running != 1 {
		t.Fatalf("queue=%+v", got.Queue)
	}
	// A's last overlapping job ends at 15m. B's first token is at 20m+2s.
	if len(got.SwitchGaps) != 4 || got.SwitchGaps[0].Seconds != 302 || got.SwitchGaps[2].Seconds != 1201 {
		t.Fatalf("gaps=%+v", got.SwitchGaps)
	}
	if got.SwitchMedian == nil || *got.SwitchMedian != 751.5 || got.SwitchP90 == nil || *got.SwitchP90 != 1201 {
		t.Fatalf("median=%v p90=%v", got.SwitchMedian, got.SwitchP90)
	}
	if len(got.Loads) != 1 || got.Loads[0].Count != 2 || got.Loads[0].MedianSeconds != 180 {
		t.Fatalf("loads=%+v", got.Loads)
	}
	if got.FailureCounts["cancelled-by-client"] != 7 || len(got.Failures) != 5 || !got.Failures[0].At.Equal(*at(37)) {
		t.Fatalf("failures=%+v counts=%+v", got.Failures, got.FailureCounts)
	}
}

func TestFleetUnknownFirstTokenAndReservationRequeues(t *testing.T) {
	now := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	start := now.Add(-time.Hour)
	a := start.Add(10 * time.Minute)
	b := start.Add(20 * time.Minute)
	c := start.Add(40 * time.Minute)
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "retry"}, Status: domain.WorkloadRunning, StartedAt: &c, Plan: &domain.ExecutionPlan{Model: "B", AcceleratorID: "a"}}
	rows := []store.TraceRow{{Workload: w, Reservations: []store.TraceReservation{{AdmittedAt: a, ReleasedAt: &b, Model: "A", AcceleratorIDs: []string{"a"}}, {AdmittedAt: c, Model: "B", AcceleratorIDs: []string{"a"}}}}}
	got := AggregateFleet(now, time.Hour, nil, nil, rows, nil)
	if len(got.SwitchGaps) != 0 || got.SwitchMedian != nil || math.Abs(got.Cards[0].BusyShare-.5) > 1e-9 {
		t.Fatalf("unknown timing or retry interval fabricated: %+v", got)
	}
}

func TestFleetSnapshotIncludesOldQueueAndCompletedLongLoad(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	now := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	end := now.Add(-time.Minute)
	start := now.Add(-2 * time.Hour)
	_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "queued", Payload: []byte(`{"model":"m"}`)}, CreatedAt: start, Status: domain.WorkloadWaiting})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = backing.CreateResidencyTransition(ctx, &domain.ResidencyTransition{ID: "long", IdempotencyKey: "long", TargetID: "t", Model: "m", ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionSucceeded, CreatedAt: start, StartedAt: &start, FinishedAt: &end})
	if err != nil {
		t.Fatal(err)
	}
	var manager *Manager
	got, err := manager.FleetSnapshot(ctx, backing, nil, now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Queue) != 1 || got.Queue[0].OldestWait != 7200 || len(got.Loads) != 1 || got.Loads[0].MedianSeconds != 7140 {
		t.Fatalf("snapshot=%+v", got)
	}
}

func TestFleetSwitchAcrossWindowBoundary(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	now := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	since := now.Add(-time.Hour)
	create := func(id, model string, start, end time.Time) {
		_, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: id}, Status: domain.WorkloadSucceeded, CreatedAt: start, StartedAt: &start, FinishedAt: &end, Plan: &domain.ExecutionPlan{TargetID: "split", Model: model, AcceleratorID: "a"}, Execution: &domain.ExecutionHandle{StartedAt: start, Performance: &domain.ExecutionPerformance{TTFTMS: 2000}}})
		if err != nil {
			t.Fatal(err)
		}
		if err := backing.RecordTraceAdmission(ctx, id, store.TraceReservation{AdmittedAt: start, ReleasedAt: &end, Model: model, TargetID: "split", AcceleratorIDs: []string{"a", "b"}, Concurrency: 1}); err != nil {
			t.Fatal(err)
		}
	}
	create("previous", "A", since.Add(-20*time.Minute), since.Add(-5*time.Minute))
	create("next", "B", since.Add(time.Minute), since.Add(10*time.Minute))
	var manager *Manager
	got, err := manager.FleetSnapshot(ctx, backing, []*domain.Node{{Accelerators: []domain.Accelerator{{ID: "a"}, {ID: "b"}}}}, now, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.SwitchGaps) != 2 || got.SwitchGaps[0].Seconds != 362 || got.Cards[0].BusyShare != .15 {
		t.Fatalf("boundary snapshot=%+v", got)
	}
}

func TestTraceManagerRecordsAdmissionAndRelease(t *testing.T) {
	backing := store.NewMemoryStore()
	manager := newStreamAttachmentManager(t, backing)
	ctx := context.Background()
	row, _, err := manager.Submit(ctx, domain.WorkloadRequest{ID: "trace-stream", OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: []byte(`{"model":"model","messages":[{"role":"user","content":"private"}],"stream":true}`)})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool {
		active, err := backing.ListFleetActive(ctx)
		return err == nil && len(active) == 1 && len(active[0].Reservations) == 1
	})
	active, err := backing.ListFleetActive(ctx)
	if err != nil || len(active) != 1 || len(active[0].Reservations) != 1 {
		t.Fatalf("missing admission: %+v %v", active, err)
	}
	fact := active[0].Reservations[0]
	if fact.Concurrency != 1 || len(fact.AcceleratorIDs) != 1 || fact.AcceleratorIDs[0] != "gpu" {
		t.Fatalf("admission facts=%+v", fact)
	}
	if _, err := manager.RunStream(ctx, row.Request.ID, func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	manager.waitTraceWrites()
	finished, err := backing.ListTracePage(ctx, time.Time{}, time.Now().Add(time.Minute), store.TraceCursor{}, 10)
	if err != nil || len(finished) != 1 || finished[0].Reservations[0].ReleasedAt == nil {
		t.Fatalf("missing release: %+v %v", finished, err)
	}
}

func waitFor(t *testing.T, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(time.Millisecond)
	}
}
