package workloads

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

func TestDiskModeDefaultPersistenceAndIndependence(t *testing.T) {
	m, b := plannerFixture(t)
	defer m.Close()
	ctx := context.Background()
	if m.DiskMode() != "shadow" {
		t.Fatal("disk live by default")
	}
	if e := m.SetDiskMode(ctx, "live"); e != nil {
		t.Fatal(e)
	}
	if e := m.SetPlannerRuntime(ctx, "off", nil); e != nil {
		t.Fatal(e)
	}
	v, e := b.GetPlannerRuntime(ctx)
	if e != nil || v.DiskMode != "live" {
		t.Fatal(v, e)
	}
	other := NewManager(quietLogger(), b, time.Second)
	defer other.Close()
	if e := other.ConfigurePlanner("shadow"); e != nil {
		t.Fatal(e)
	}
	if e := other.ConfigureDisk(ctx, "shadow"); e != nil {
		t.Fatal(e)
	}
	if other.DiskMode() != "live" || other.PlannerMode() != "off" {
		t.Fatal(other.PlannerRuntime())
	}
	if e := m.SetDiskMode(ctx, "unsafe"); e == nil {
		t.Fatal("invalid mode accepted")
	}
}
func TestDiskSnapshotRequiresCopyBeforePlacement(t *testing.T) {
	m, b := plannerFixture(t)
	defer m.Close()
	dir := t.TempDir()
	inv := planner.DiskInventory{NodeID: "n", At: time.Now(), BytesPerSecond: 100, InstanceGateway: true, Directories: []planner.DiskDirectory{{Path: dir, FreeBytes: 10000}}, Sources: []planner.DiskSource{{ID: "nas", Reachable: true, Files: []planner.DiskFile{{Model: "27B", Path: filepath.Join(dir, "source", "m.gguf"), Identity: planner.DiskIdentity{Size: 1000, SHA256: strings.Repeat("a", 64)}}}}}}
	m.ObserveDisk(inv)
	// The resident route is already loaded; the nonresident route must fetch.
	snapshot, e := m.PlannerSnapshot(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	fetched := false
	for _, p := range snapshot.Candidates {
		if p.ID == "n-route3" {
			fetched = p.Fetch != nil
		}
	}
	if !fetched {
		t.Fatal("missing copy was treated as an immediately loadable placement")
	}
	plan := planner.Search(snapshot)
	d := store.PlannerDecision{ID: "fetch", Plan: plan, KeepMakespan: 999, PredictedMakespan: 1}
	if e := m.SetPlannerRuntime(context.Background(), "live", nil); e != nil {
		t.Fatal(e)
	}
	if e := m.acceptPlannerDecision(context.Background(), b, d, snapshot); e != nil {
		t.Fatal(e)
	}
	actions, _ := b.ListPlannerActions(context.Background(), true, 0)
	if len(actions) != 0 {
		t.Fatal("started instance before fetch completion", actions)
	}
	inv.Files = []planner.DiskFile{{Model: "27B", Path: filepath.Join(dir, "m.gguf"), Identity: inv.Sources[0].Files[0].Identity}}
	m.ObserveDisk(inv)
	snapshot, e = m.PlannerSnapshot(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	for _, p := range snapshot.Candidates {
		if p.ID == "n-route3" && p.Fetch != nil {
			t.Fatal("completed copy still requires fetch")
		}
	}
}
func TestDiskSnapshotStaleAndOff(t *testing.T) {
	m, _ := plannerFixture(t)
	defer m.Close()
	m.ObserveDisk(planner.DiskInventory{NodeID: "n", At: time.Now().Add(-time.Hour)})
	s, e := m.PlannerSnapshot(context.Background())
	if e != nil {
		t.Fatal(e)
	}
	if len(s.Disks) != 0 {
		t.Fatal("stale disk measurement retained")
	}
	for _, p := range s.Candidates {
		if p.ID == "n-route3" {
			t.Fatal("stale inventory made a missing copy available")
		}
	}
	if e := m.SetDiskMode(context.Background(), "off"); e != nil {
		t.Fatal(e)
	}
	if m.DiskMode() != "off" {
		t.Fatal(m.DiskMode())
	}
}

func TestDiskDispatchShadowAndOffNeverMutate(t *testing.T) {
	m, _ := plannerFixture(t)
	defer m.Close()
	ctx := context.Background()
	desired := wsproto.DiskSync{LeaseSeconds: 30, Fetches: []planner.DiskFetch{{Model: "m"}}, Evictions: []planner.DiskFile{{Model: "cold"}}}
	if e := m.SetPlannerRuntime(ctx, "live", nil); e != nil {
		t.Fatal(e)
	}
	if got := m.DiskDispatch(desired); len(got.Fetches) != 0 || len(got.Evictions) != 0 {
		t.Fatal("shadow dispatched mutations")
	}
	if e := m.SetDiskMode(ctx, "live"); e != nil {
		t.Fatal(e)
	}
	if got := m.DiskDispatch(desired); len(got.Fetches) != 1 || len(got.Evictions) != 1 {
		t.Fatal("live failed to dispatch")
	}
	if e := m.SetPlannerRuntime(ctx, "off", nil); e != nil {
		t.Fatal(e)
	}
	if got := m.DiskDispatch(desired); len(got.Fetches) != 0 || len(got.Evictions) != 0 {
		t.Fatal("planner off dispatched mutations")
	}
}

func TestDiskSnapshotLivenessInvalidationRequiresNewReport(t *testing.T) {
	m, b := plannerFixture(t)
	defer m.Close()
	ctx := context.Background()
	m.ObserveDisk(planner.DiskInventory{NodeID: "n", At: time.Now(), InstanceGateway: true, Files: []planner.DiskFile{{Model: "27B"}}})
	assertCandidate := func(want bool) {
		t.Helper()
		s, err := m.PlannerSnapshot(ctx)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, p := range s.Candidates {
			if p.ID == "n-route3" {
				found = true
			}
		}
		if found != want {
			t.Fatalf("candidate=%v want=%v", found, want)
		}
	}
	assertCandidate(true)
	nodes, err := b.ListNodes(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n := nodes[0]
	n.Observed.Connectivity = domain.ConnectivityLost
	if _, err := b.UpsertNode(ctx, n); err != nil {
		t.Fatal(err)
	}
	assertCandidate(false)
	assertCandidate(false)
	n.Observed.Connectivity = domain.ConnectivityConnected
	if _, err := b.UpsertNode(ctx, n); err != nil {
		t.Fatal(err)
	}
	assertCandidate(false)
	m.ObserveDisk(planner.DiskInventory{NodeID: "n", At: time.Now(), InstanceGateway: true, Files: []planner.DiskFile{{Model: "27B"}}})
	assertCandidate(true)
}
