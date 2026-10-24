package planner

import (
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func diskFixture(t *testing.T, seconds float64) Snapshot {
	t.Helper()
	dir := t.TempDir()
	a := Placement{ID: "resident", NodeID: "busy", Model: "m", Cards: []string{"busy-card"}, Slots: 1, Context: 4096, DecodeTPS: 10, PromptTPS: 100, LoadSeconds: 1}
	b := a
	b.ID = "new-copy"
	b.NodeID = "destination"
	b.Cards = []string{"destination-card"}
	b.LoadSeconds = 2
	b.DecodeTPS = 20
	f := DiskFetch{NodeID: b.NodeID, Model: "m", Directory: dir, Name: "m.gguf", SourceID: "nas", SourcePath: filepath.Join(dir, "source", "m.gguf"), Identity: DiskIdentity{Size: 1000, MtimeNS: 1, SHA256: strings.Repeat("a", 64)}, Seconds: seconds}
	b.Fetch = &f
	return Snapshot{Nodes: []Node{{ID: a.NodeID, Cards: []Card{{ID: a.Cards[0]}}}, {ID: b.NodeID, Cards: []Card{{ID: b.Cards[0]}}}}, Placements: []Placement{a}, Candidates: []Placement{b}, Jobs: []Job{{ID: "running", Model: "m", OutputTokens: 1000, Context: 4096, Running: true, PlacementID: a.ID}, {ID: "queued", Model: "m", OutputTokens: 1000, Context: 4096}}, Disks: []DiskInventory{{NodeID: b.NodeID, Directories: []DiskDirectory{{Path: dir, FreeBytes: 2000, ReserveBytes: 100}}}}}
}
func TestDiskFetchOnlyForRealQueueGain(t *testing.T) {
	for _, tc := range []struct {
		name    string
		seconds float64
		want    bool
	}{{"fast", 10, true}, {"slow", 200, false}, {"equal", 148, false}} {
		t.Run(tc.name, func(t *testing.T) {
			s := diskFixture(t, tc.seconds)
			before := Digest(s)
			p := Search(s)
			fetch := false
			for _, a := range p.Actions {
				if a.Kind == "fetch" {
					fetch = true
					if !strings.Contains(a.Reason, "improves queue finish") {
						t.Fatal(a)
					}
				}
			}
			if fetch != tc.want {
				t.Fatalf("fetch=%v plan=%+v", fetch, p)
			}
			if Digest(s) != before {
				t.Fatal("mutated caller snapshot")
			}
			for _, a := range p.Assignments {
				if a.JobID == "running" && a.PlacementID != "resident" {
					t.Fatal("moved running work during fetch")
				}
				if a.PlacementID == "new-copy" && a.Start < tc.seconds+2 {
					t.Fatalf("placement available before fetch/load: %+v", a)
				}
			}
		})
	}
}
func TestDiskNoTwoNodeAssumption(t *testing.T) {
	s := diskFixture(t, 10)
	for i := 0; i < 5; i++ {
		s.Nodes = append(s.Nodes, Node{ID: fmt.Sprintf("other-%d", i), Cards: []Card{{ID: fmt.Sprintf("card-%d", i)}}})
	}
	if p := Search(s); p.Makespan >= 200 {
		t.Fatal(p)
	}
	s.Nodes = s.Nodes[:1]
	s.Candidates = nil
	s.Disks = nil
	if p := Search(s); p.Makespan != 200 {
		t.Fatalf("one node: %+v", p)
	}
}
func TestDiskEvictionOrderAndSafety(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	files := []DiskFile{}
	for i, name := range []string{"old", "recent", "loaded", "pinned", "only", "demand", "outside", "unmanaged"} {
		f := DiskFile{Model: name, Path: filepath.Join(dir, name+".gguf"), Directory: dir, Identity: DiskIdentity{Size: 100}, Managed: true, LastUsed: now.Add(time.Duration(i) * time.Hour)}
		switch name {
		case "loaded":
			f.Loaded = true
		case "pinned":
			f.Pinned = true
		case "only":
			f.Advertised = true
		case "demand":
			f.DemandWithinHorizon = true
		case "outside":
			f.Path = filepath.Join(dir, "..", "master.gguf")
		case "unmanaged":
			f.Managed = false
		}
		files = append(files, f)
	}
	inv := DiskInventory{Directories: []DiskDirectory{{Path: dir, FreeBytes: 120, ReserveBytes: 100}}, Files: files}
	got, ok := DiskEvictions(inv, dir, 150, nil)
	if !ok || len(got) != 2 || got[0].Model != "old" || got[1].Model != "recent" {
		t.Fatalf("%+v %v", got, ok)
	}
	if _, ok := DiskEvictions(inv, dir, 250, nil); ok {
		t.Fatal("reclaimed a protected file")
	}
	inv.Directories[0].FreeBytes = 50
	if got, ok := DiskEvictions(inv, dir, 100, nil); !ok || len(got) != 2 {
		t.Fatalf("cannot reclaim below reserve: %+v %v", got, ok)
	}
}
func TestDiskAttachReachabilityThroughputAndResume(t *testing.T) {
	s := diskFixture(t, 1)
	f := *s.Candidates[0].Fetch
	s.Candidates[0].Fetch = nil
	inv := &s.Disks[0]
	// A legacy scalar report has explicit unidentified scatter.
	inv.BytesPerSecond = 100
	inv.Sources = []DiskSource{{ID: f.SourceID, Reachable: true, Files: []DiskFile{{Model: "m", Path: f.SourcePath, Identity: f.Identity}}}}
	got := AttachDisk(s)
	if len(got.Candidates) != 1 || got.Candidates[0].Fetch.Seconds != 20 {
		t.Fatal(got)
	}
	inv.Copies = []DiskCopy{{Fetch: f, Bytes: 500, State: "paused"}}
	got = AttachDisk(s)
	if got.Candidates[0].Fetch.Seconds != 10 {
		t.Fatal(got)
	}
	inv.BytesPerSecond = 0
	if len(AttachDisk(s).Candidates) != 0 {
		t.Fatal("invented throughput")
	}
	inv.BytesPerSecond = 100
	inv.Sources[0].Reachable = false
	if len(AttachDisk(s).Candidates) != 0 {
		t.Fatal("unreachable NAS used")
	}
}
func TestDiskFetchesSerializePerNodeAndShareFreeSpace(t *testing.T) {
	s := diskFixture(t, 10)
	p := s.Candidates[0]
	q := p
	q.ID = "second"
	q.Model = "other"
	f := *p.Fetch
	f.Model = q.Model
	f.Name = "other.gguf"
	q.Fetch = &f
	ready, actions, ok := scheduleDisk(s, []Placement{p, q})
	if ok {
		t.Fatal("overcommitted disk reserve", ready, actions)
	}
	s.Disks[0].Directories[0].FreeBytes = 3000
	ready, _, ok = scheduleDisk(s, []Placement{p, q})
	if !ok || ready[p.NodeID+"/other"] != 20 {
		t.Fatal(ready, ok)
	}
}
func TestDiskCanonicalInventoryOrder(t *testing.T) {
	a := Snapshot{Disks: []DiskInventory{{NodeID: "z"}, {NodeID: "a"}}}
	b := a
	b.Disks = append([]DiskInventory{}, a.Disks...)
	b.Disks[0], b.Disks[1] = b.Disks[1], b.Disks[0]
	if !reflect.DeepEqual(Canonical(a), Canonical(b)) {
		t.Fatal("map iteration changes digest")
	}
}

func TestDiskReportedPathsAcrossNodeOperatingSystems(t *testing.T) {
	for _, root := range []string{"/models", "C:\\models"} {
		inside := diskReportedJoin(root, "file.gguf")
		if diskReportedBase(inside) != "file.gguf" || !diskReportedWithin(root, inside) || diskReportedWithin(root, diskReportedJoin(root, "../nas/master.gguf")) {
			t.Fatal(root, inside)
		}
	}
}

func TestDiskEvictionProtectsLastAdvertisedCopyAcrossDirectories(t *testing.T) {
	dir := t.TempDir()
	inv := DiskInventory{Directories: []DiskDirectory{{Path: dir, FreeBytes: 0}}, Files: []DiskFile{
		{Model: "advertised", Path: filepath.Join(dir, "old.gguf"), Directory: dir, Managed: true, Advertised: true, Identity: DiskIdentity{Size: 100}},
		{Model: "advertised", Path: filepath.Join(dir, "new.gguf"), Directory: dir, Managed: true, Advertised: true, Identity: DiskIdentity{Size: 100}},
	}}
	evict, ok := DiskEvictions(inv, dir, 200, nil)
	if ok || len(evict) != 1 {
		t.Fatal("evicted final advertised copy", evict, ok)
	}
}

func TestDiskEvictionTreatsModelDirectoryAsOneUnit(t *testing.T) {
	dir := t.TempDir()
	modelPath := filepath.Join(dir, "glm-ocr")
	now := time.Now()
	files := []DiskFile{
		{Model: "glm-ocr", Path: filepath.Join(modelPath, "GLM-OCR-f16.gguf"), ModelPath: modelPath, Directory: dir, Managed: true, Identity: DiskIdentity{Size: 100}, LastUsed: now.Add(-time.Hour)},
		{Model: "glm-ocr", Path: filepath.Join(modelPath, "mmproj-GLM-OCR-Q8_0.gguf"), ModelPath: modelPath, Directory: dir, Managed: true, Identity: DiskIdentity{Size: 50}, LastUsed: now},
	}
	inv := DiskInventory{Directories: []DiskDirectory{{Path: dir, FreeBytes: 0}}, Files: files}

	got, ok := DiskEvictions(inv, dir, 100, nil)
	if !ok || len(got) != 2 {
		t.Fatalf("expected whole model unit, got %+v, ok=%v", got, ok)
	}
	got, ok = DiskEvictions(inv, dir, 151, nil)
	if ok || len(got) != 2 {
		t.Fatalf("expected unavailable space with the whole unit listed, got %+v, ok=%v", got, ok)
	}
	standalone := DiskFile{Model: "cold-single", Path: filepath.Join(dir, "cold-single.gguf"), Directory: dir, Managed: true, Identity: DiskIdentity{Size: 200}, LastUsed: now.Add(-30 * time.Minute)}
	inv.Files = append(inv.Files, standalone)
	got, ok = DiskEvictions(inv, dir, 200, nil)
	if !ok || len(got) != 1 || got[0].Path != standalone.Path {
		t.Fatalf("directory unit did not use its newest member timestamp: %+v, ok=%v", got, ok)
	}
	inv.Files = inv.Files[:2]

	inv.Files[0].Advertised = true
	inv.Files[1].Advertised = true
	if got, ok := DiskEvictions(inv, dir, 1, nil); ok || len(got) != 0 {
		t.Fatalf("evicted only advertised directory unit: %+v, ok=%v", got, ok)
	}

	inv.Files[0].Advertised = false
	inv.Files[1].Advertised = false
	inv.Files[1].Loaded = true
	if got, ok := DiskEvictions(inv, dir, 1, nil); ok || len(got) != 0 {
		t.Fatalf("loaded member did not protect whole model unit: %+v, ok=%v", got, ok)
	}
}

// An unconfigured inventory (no directories, no files) is unknown, not absent:
// it must not remove on-demand instance candidates (production 2026-10-22).
func TestAttachDiskUnconfiguredInventoryKeepsCandidates(t *testing.T) {
	s := Snapshot{
		Disks:      []DiskInventory{{NodeID: "n"}},
		Candidates: []Placement{{ID: "n-instance-m", NodeID: "n", Model: "m"}},
	}
	out := AttachDisk(s)
	if len(out.Candidates) != 1 || len(out.Removed) != 0 {
		t.Fatalf("candidates=%+v removed=%+v", out.Candidates, out.Removed)
	}
}
