package planner

import (
	"fmt"
	"math"
	"testing"
	"vram-governor/internal/capability"
)

func TestInstanceCandidatesRetainMeasuredTwelveSlotShape(t *testing.T) {
	cards := []string{"n-gpu0", "n-gpu1", "n-gpu2"}
	config := capability.Config{Slots: 12, Context: 65536, TensorSplit: "24,24,48"}
	view := CapabilityView{Model: "gemma-4-31b-it", Cards: cards, Config: config, Fit: capability.Model{Devices: map[string]capability.Coefficients{}}, LoadTime: map[string]float64{"disk": 14.972}, CombinedCurve: []capability.SpeedPoint{{Concurrency: 12, DecodeTPS: 67.3, Count: 1}}, SpeedCurve: []capability.SpeedPoint{{Concurrency: 12, DecodeTPS: 67.3 / 12, PromptTPS: 1000, Count: 1}}}
	node := Node{ID: "n"}
	for _, id := range cards {
		node.Cards = append(node.Cards, Card{ID: id, TotalMiB: 24000})
		view.Fit.Devices[id] = capability.Coefficients{Fixed: 16000, PerToken: .1, Count: 1}
	}
	view.Loads = []capability.LoadObservation{{Outcome: "loaded", Config: config}}
	view.Config.Slots, view.Config.Context = 1, 4096
	var jobs []Job
	for i := 0; i < 64; i++ {
		jobs = append(jobs, Job{ID: fmt.Sprint(i), Model: view.Model, Context: 3463, OutputTokens: 1000})
	}
	candidates := Candidates([]Node{node}, []CapabilityView{view}, jobs, nil)
	for _, p := range candidates {
		if p.Slots == 12 && p.Context == 65536 {
			if p.Config.TensorSplit != config.TensorSplit {
				t.Fatal("lost measured split", p.Config)
			}
			if got := RateEstimate(p, 12, false).Mean; math.Abs(got-67.3) > 1e-9 {
				t.Fatalf("aggregate speed %g", got)
			}
			if p.SpeedUnknown {
				t.Fatal("batch-only observation discarded", p)
			}
			return
		}
	}
	t.Fatalf("missing measured 12-slot/65k shape: %+v", candidates)
}
func TestParkAndMoveRequiresMakespanGainBeyondMeasuredError(t *testing.T) {
	before := Plan{Makespan: 100, ExpectedCost: 100, CostSpread: 8}
	after := Plan{Makespan: 95, ExpectedCost: 95, CostSpread: 6, Actions: []Action{{Kind: "park-and-move"}}, ExplorationValue: 1000}
	if ShouldChange(before, after) {
		t.Fatal("gain within prediction error accepted")
	}
	after.Makespan, after.ExpectedCost = 80, 80
	if !ShouldChange(before, after) {
		t.Fatal("measured improvement rejected")
	}
	after.Makespan, after.ExpectedCost = 120, 120
	if ShouldChange(before, after) {
		t.Fatal("slower move accepted for exploration")
	}
}
