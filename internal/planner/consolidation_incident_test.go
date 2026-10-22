package planner

import (
	"fmt"
	"testing"
)

// Production CT200 route geometry: a resident two-card copy, measured batching
// curves, a warm RAM reload, and twenty-five queued 27B requests.
func TestConsolidateResident27BToMeasuredThreeCardRoute(t *testing.T) {
	old := Placement{ID: "split", NodeID: "ct200", Model: "qwen3.8-27b-q5_k_m", Cards: []string{"gpu0", "gpu1"}, Slots: 7, Context: 7 * 4096, MaxContext: 4096, DecodeTPS: 31, PromptTPS: 1000, LoadSeconds: 6, UnloadSeconds: 1, ParkSeconds: 1, ResumeSeconds: 1, Efficiency: 1}
	dest := old
	dest.ID = "gpus0-1-2"
	dest.Cards = []string{"gpu0", "gpu1", "gpu2"}
	dest.Slots = 13
	dest.Context = 13 * 4096
	dest.DecodeTPS = 41
	for n := 1; n <= old.Slots; n++ {
		old.Curve = append(old.Curve, Speed{Concurrency: n, DecodeTPS: 31 * float64(n), PromptTPS: 1000 * float64(n)})
	}
	dest.Curve = nil
	for n := 1; n <= dest.Slots; n++ {
		dest.Curve = append(dest.Curve, Speed{Concurrency: n, DecodeTPS: 41 * float64(n), PromptTPS: 1000 * float64(n)})
	}
	s := Snapshot{Objective: Throughput, Nodes: []Node{{ID: "ct200", Cards: []Card{{ID: "gpu0", TotalMiB: 24000}, {ID: "gpu1", TotalMiB: 24000}, {ID: "gpu2", TotalMiB: 24000}}}}, Placements: []Placement{old}, Candidates: []Placement{dest}}
	for i := 0; i < 25; i++ {
		s.Jobs = append(s.Jobs, Job{ID: fmt.Sprintf("queued-%02d", i), Model: old.Model, PromptTokens: 256, OutputTokens: 1024, Context: 4096})
	}
	baseline := Keep(s)
	plan := Search(s)
	if len(plan.Unplaced) != 0 || len(plan.Holds) != 1 || plan.Holds[0].Placement.ID != dest.ID || !(plan.Makespan < baseline.Makespan) {
		t.Fatalf("did not consolidate: baseline=%+v plan=%+v", baseline, plan)
	}
	if plan.Holds[0].Start < old.UnloadSeconds {
		t.Fatalf("switch omitted release: %+v", plan)
	}
	// A measured gain smaller than the actual switch cost must retain custody.
	dest.LoadSeconds = baseline.Makespan
	s.Candidates = []Placement{dest}
	if plan := Search(s); len(plan.Holds) != 1 || plan.Holds[0].Placement.ID != old.ID {
		t.Fatalf("switched despite cost: %+v", plan)
	}
}
