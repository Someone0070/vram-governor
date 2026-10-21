package planner

import (
	"testing"
	"vram-governor/internal/capability"
)

func TestMeasuredDiskPartitionReplicasShareFetch(t *testing.T) {
	for _, objective := range []Objective{Throughput, Latency} {
		t.Run(string(objective), func(t *testing.T) {
			s := diskFixture(t, 10)
			s.Objective = objective
			s.Nodes[1].Cards = []Card{{ID: "a"}, {ID: "b"}, {ID: "c"}, {ID: "d"}, {ID: "e"}, {ID: "f"}}
			p := s.Candidates[0]
			p.Cards = []string{"a", "b", "c"}
			q := p
			q.ID = "second-partition"
			q.Cards = []string{"d", "e", "f"}
			s.Candidates = []Placement{p, q}
			s.Jobs = append(s.Jobs, Job{ID: "another", Model: "m", OutputTokens: 1000, Context: 4096})
			before := Digest(s)
			plan := SearchWithBudget(s, 32)
			fetches := 0
			copies := map[string]bool{}
			for _, a := range plan.Actions {
				if a.Kind == "fetch" {
					fetches++
				}
			}
			for _, a := range plan.Assignments {
				if a.JobID == "running" && a.PlacementID != "resident" {
					t.Fatal("moved running work", plan)
				}
				if a.PlacementID != "resident" {
					copies[a.PlacementID] = true
					if a.Start < 12 {
						t.Fatal("ran before transfer and load", a)
					}
				}
			}
			if fetches != 1 || len(copies) != 2 || len(plan.Unplaced) != 0 {
				t.Fatalf("replicas must share one node/model copy: %+v", plan)
			}
			if plan.Objective != objective || Digest(s) != before {
				t.Fatal("objective or purity lost", plan)
			}
		})
	}
}

func TestMeasuredDiskTransferScatterPricesRisk(t *testing.T) {
	s := diskFixture(t, 10)
	p := s.Candidates[0]
	low := evaluate(s, []group{{model: "m", jobs: s.Jobs[1:]}}, []Placement{p})
	f := *p.Fetch
	f.Duration = capability.Distribution{Mean: 10, Spread: 100, Count: 2}
	p.Fetch = &f
	high := evaluate(s, []group{{model: "m", jobs: s.Jobs[1:]}}, []Placement{p})
	if high.CostSpread <= low.CostSpread || ShouldChange(Plan{ExpectedCost: 80}, high) {
		t.Fatal("transfer risk ignored", low, high)
	}
}

func TestMeasuredDiskCompletedPartialHasNoDurationFloor(t *testing.T) {
	s := diskFixture(t, 1)
	f := *s.Candidates[0].Fetch
	s.Candidates[0].Fetch = nil
	s.Disks[0].Throughput = capability.Distribution{Mean: 100, Count: 2}
	s.Disks[0].Sources = []DiskSource{{ID: f.SourceID, Reachable: true, Files: []DiskFile{{Model: f.Model, Path: f.SourcePath, Identity: f.Identity}}}}
	s.Disks[0].Copies = []DiskCopy{{Fetch: f, Bytes: f.Identity.Size, State: "paused"}}
	s = AttachDisk(s)
	if len(s.Candidates) != 1 || s.Candidates[0].Fetch.Seconds != 0 {
		t.Fatal("invented transfer floor", s)
	}
	if _, _, ok := scheduleDisk(s, s.Candidates); !ok {
		t.Fatal("zero remaining transfer rejected")
	}
}
