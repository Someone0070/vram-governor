package planner

import (
	"fmt"
	"math"
	"testing"
	"time"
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

func TestPlannerScatterUsesRatioErrorAroundOne(t *testing.T) {
	scatter := capability.Distribution{Mean: .91, Spread: .27, Count: 512}
	plan := finishObjective(Snapshot{PredictionScatter: scatter}, Plan{Makespan: 100, ExpectedCost: 100})
	want := 100 * math.Sqrt(math.Pow(scatter.Mean-1, 2)+scatter.PredictiveVariance())
	if math.Abs(plan.CostSpread-want) > 1e-9 {
		t.Fatalf("cost spread %v want %v", plan.CostSpread, want)
	}
}

func TestLiveQwenQueueKeepsMeasuredResidentAndRejectsUnknownInstance(t *testing.T) {
	const model = "qwen3.8-27b-q5_k_m"
	cards := []string{"gpu0", "gpu1", "gpu2"}
	node := Node{ID: "cmp170-node"}
	for _, card := range cards {
		node.Cards = append(node.Cards, Card{ID: card, TotalMiB: 80000})
	}
	resident := Placement{ID: "cmp170-node-cmp170-llm-gpus0-1-2", NodeID: node.ID, Model: model, Cards: cards, Slots: 13, Context: 13 * 65536, MaxContext: 65536, DecodeTPS: 14, PromptTPS: 900, DecodeEvidence: 1, PromptEvidence: 1, CurveEvidence: 1, Rates: map[int]RateDistribution{8: {Decode: capability.Distribution{Mean: 14, Count: 6}, Prompt: capability.Distribution{Mean: 900, Count: 6}}}}
	unknown := Placement{ID: "cmp170-node-instance-qwen3.8-27b-q5_k_m-176-1-10758", NodeID: node.ID, Model: model, Cards: cards, Slots: 1, Context: 65536, MaxContext: 65536, DecodeTPS: .03, PromptTPS: 1, DecodeEvidence: 4, PromptEvidence: 4, SpeedUnknown: true, LoadSeconds: 2, LoadEvidence: "estimated"}
	s := Snapshot{Objective: Throughput, Nodes: []Node{node}, Placements: []Placement{resident}, Candidates: []Placement{unknown}}
	for i := 0; i < 20; i++ {
		j := Job{ID: fmt.Sprintf("qwen-%02d", i), Model: model, PromptTokens: 200, OutputTokens: 1000, Context: 1200}
		if i < 8 {
			j.Running = true
			j.PlacementID = resident.ID
		}
		s.Jobs = append(s.Jobs, j)
	}
	keep := Keep(s)
	if len(keep.Holds) != 1 || keep.Holds[0].Placement.ID != resident.ID {
		t.Fatalf("Keep lost serving resident: %+v", keep.Holds)
	}
	plan := Search(s)
	for _, a := range plan.Assignments {
		if a.PlacementID == unknown.ID {
			t.Fatalf("assigned measured work to unknown instance: %+v", a)
		}
	}
	if plan.Makespan >= time.Hour.Seconds() {
		t.Fatalf("measured 13-slot drain should be minutes, got %v seconds", plan.Makespan)
	}
	for _, a := range plan.Assignments {
		if a.JobID == "qwen-00" && a.PlacementID != resident.ID {
			t.Fatalf("running job placement lost: %+v", a)
		}
	}
}
