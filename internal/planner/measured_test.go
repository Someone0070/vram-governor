package planner

import (
	"fmt"
	"math"
	"testing"
	"vram-governor/internal/capability"
)

func measured(mean, spread float64, count int) capability.Distribution {
	return capability.Distribution{Mean: mean, Spread: spread, Count: count}
}
func sixCards(fullRate float64) Snapshot {
	s := Snapshot{}
	n := Node{ID: "rig"}
	for i := 0; i < 6; i++ {
		n.Cards = append(n.Cards, Card{ID: fmt.Sprint(i), TotalMiB: 12000})
	}
	s.Nodes = []Node{n}
	makePlacement := func(id string, cards []string, rate float64) Placement {
		return Placement{ID: id, NodeID: n.ID, Model: "30GB", Cards: cards, Slots: 2, Context: 4096, MaxContext: 2048, DecodeTPS: rate / 2, PromptTPS: 1000, LoadSeconds: 2, UnloadSeconds: 1, Decode: measured(rate/2, 0, 100), Prompt: measured(1000, 0, 100), Rates: map[int]RateDistribution{1: {Decode: measured(rate/2, 0, 100), Prompt: measured(1000, 0, 100)}, 2: {Decode: measured(rate, 0, 100), Prompt: measured(1500, 0, 100)}}}
	}
	s.Candidates = []Placement{makePlacement("all", []string{"0", "1", "2", "3", "4", "5"}, fullRate), makePlacement("left", []string{"0", "1", "2"}, 60), makePlacement("right", []string{"3", "4", "5"}, 60)}
	for i := 0; i < 12; i++ {
		s.Jobs = append(s.Jobs, Job{ID: fmt.Sprint(i), Model: "30GB", OutputTokens: 1000, PromptTokens: 20, Context: 1020})
	}
	return s
}
func TestMeasuredSixCardReplicasVersusWholeNode(t *testing.T) {
	for _, tc := range []struct {
		rate   float64
		copies int
	}{{70, 2}, {200, 1}} {
		s := sixCards(tc.rate)
		p := Search(s)
		if len(p.Unplaced) > 0 || len(p.Holds) != tc.copies {
			t.Fatalf("rate %v: %+v", tc.rate, p)
		}
		seen := map[string]bool{}
		for _, h := range p.Holds {
			for _, card := range h.Placement.Cards {
				if seen[card] {
					t.Fatal("overlapping replicas")
				}
				seen[card] = true
			}
		}
		if len(p.Assignments) != len(s.Jobs) {
			t.Fatal("lost work")
		}
	}
}
func TestMeasuredModelSpecialization(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "fast"}, {ID: "special"}}}}}
	for _, model := range []string{"A", "B"} {
		for _, card := range []string{"fast", "special"} {
			speed := 10.0
			if model == "A" && card == "fast" || model == "B" && card == "special" {
				speed = 100
			}
			s.Candidates = append(s.Candidates, Placement{ID: model + card, Model: model, NodeID: "n", Cards: []string{card}, Slots: 1, Context: 2000, DecodeTPS: speed, LoadSeconds: 1})
		}
		for i := 0; i < 8; i++ {
			s.Jobs = append(s.Jobs, Job{ID: fmt.Sprintf("%s-%d", model, i), Model: model, OutputTokens: 1000})
		}
	}
	p := Search(s)
	for _, h := range p.Holds {
		if h.Placement.ID != "Afast" && h.Placement.ID != "Bspecial" {
			t.Fatalf("not specialized: %+v", p)
		}
	}
	if len(p.Holds) != 2 {
		t.Fatal(p)
	}
}
func TestMeasuredMultiNodeReplicas(t *testing.T) {
	s := sixCards(70)
	s.Candidates = s.Candidates[1:]
	s.Candidates[1].NodeID = "other"
	s.Nodes = append(s.Nodes, Node{ID: "other", Cards: []Card{{ID: "3"}, {ID: "4"}, {ID: "5"}}})
	s.Nodes[0].Cards = s.Nodes[0].Cards[:3]
	p := Search(s)
	if len(p.Holds) != 2 || p.Holds[0].Placement.NodeID == p.Holds[1].Placement.NodeID {
		t.Fatal(p)
	}
}
func TestMeasuredExplorationDependsOnRemainingValue(t *testing.T) {
	build := func(count int) Snapshot {
		s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "old"}, {ID: "trial"}}}}}
		old := Placement{ID: "old", Model: "m", NodeID: "n", Cards: []string{"old"}, Slots: 1, Context: 2000, DecodeTPS: 10, LoadSeconds: 8, UnloadSeconds: 2}
		trial := old
		trial.ID = "trial"
		trial.Cards = []string{"trial"}
		trial.DecodeTPS = 20
		trial.Decode = measured(20, 15, 2)
		trial.Exploration = true
		s.Placements = []Placement{old}
		s.Candidates = []Placement{old, trial}
		for i := 0; i < count; i++ {
			s.Jobs = append(s.Jobs, Job{ID: fmt.Sprint(i), Model: "m", OutputTokens: 100})
		}
		return s
	}
	short, long := Search(build(1)), Search(build(100))
	if short.ExplorationValue > 0 {
		t.Fatalf("short queue explored: %+v", short)
	}
	found := false
	for _, h := range long.Holds {
		found = found || h.Placement.Exploration
	}
	if !found || long.ExplorationValue <= 0 {
		t.Fatalf("long queue did not explore: %+v", long)
	}
}
func TestMeasuredChangeRuleUsesDistributions(t *testing.T) {
	before := Plan{ExpectedCost: 100}
	after := Plan{ExpectedCost: 99, Actions: []Action{{Kind: "load", Finish: 5}}}
	if !ShouldChange(before, after) {
		t.Fatal("deterministic profitable switch refused")
	}
	after.CostSpread = 20
	if ShouldChange(before, after) {
		t.Fatal("expected reversal loss ignored")
	}
	after.ExpectedCost = 40
	if !ShouldChange(before, after) {
		t.Fatal("large gain ignored")
	}
	for _, scale := range []float64{.01, 1000} {
		a, b := before, after
		a.ExpectedCost *= scale
		b.ExpectedCost *= scale
		b.CostSpread *= scale
		b.Actions = []Action{{Kind: "load", Finish: 5 * scale}}
		if !ShouldChange(a, b) {
			t.Fatal("unit-dependent threshold")
		}
	}
}
func TestMeasuredLatencyKeepsModelsResident(t *testing.T) {
	s := Snapshot{Objective: Latency, Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}, {ID: "b"}}}}}
	for _, model := range []string{"A", "B"} {
		p := Placement{ID: model, Model: model, NodeID: "n", Cards: []string{map[string]string{"A": "a", "B": "b"}[model]}, Slots: 1, Context: 1000, DecodeTPS: 20, PromptTPS: 100, LoadSeconds: 30}
		s.Placements = append(s.Placements, p)
		s.Candidates = append(s.Candidates, p)
		s.Jobs = append(s.Jobs, Job{ID: model, Model: model, PromptTokens: 100, OutputTokens: 100})
	}
	plan := Search(s)
	if len(plan.Holds) != 2 || plan.MeanFirstToken <= 0 || plan.P90Completion <= 0 {
		t.Fatal(plan)
	}
	for _, a := range plan.Actions {
		if a.Kind != "keep" {
			t.Fatal("unnecessary reload", a)
		}
	}
}
func TestMeasuredSearchAllowanceIsIndependentOfCardCutoffs(t *testing.T) {
	s := sixCards(70)
	s.EvaluationCost = measured(.002, 0, 20)
	s.QueueChange = measured(.02, 0, 5)
	if EvaluationBudget(s) != 10 {
		t.Fatal(EvaluationBudget(s))
	}
	p := Search(s)
	if p.Evaluations > 10 {
		t.Fatal(p.Evaluations)
	}
	s.Nodes[0].Cards = append(s.Nodes[0].Cards, make([]Card, 20)...)
	if EvaluationBudget(s) != 10 {
		t.Fatal("card cutoff")
	}
}
func TestMeasuredSingletonUncertaintyAndPooling(t *testing.T) {
	one := capability.Measure([]float64{10})
	many := capability.Measure([]float64{9, 10, 11, 10})
	if one.PredictiveVariance() <= many.PredictiveVariance() {
		t.Fatal("sparse evidence not wider")
	}
	pooled := capability.Pool(capability.Measure([]float64{8, 12}), capability.Measure([]float64{10, 14}))
	direct := capability.Measure([]float64{8, 12, 10, 14})
	if pooled.Count != direct.Count || math.Abs(pooled.Spread-direct.Spread) > 1e-12 {
		t.Fatal(pooled, direct)
	}
}

func TestMeasuredLatencyRetainsIdleResidentOnDisjointCards(t *testing.T) {
	s := Snapshot{Objective: Latency, Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}, {ID: "b"}}}}}
	for _, model := range []string{"a", "b"} {
		p := Placement{ID: model, Model: model, NodeID: "n", Cards: []string{model}, Slots: 1, Context: 1000, DecodeTPS: 20, PromptTPS: 100, LoadSeconds: 30}
		s.Placements = append(s.Placements, p)
		s.Candidates = append(s.Candidates, p)
	}
	s.Jobs = []Job{{ID: "j", Model: "a", OutputTokens: 100}}
	p := Search(s)
	if len(p.Holds) != 2 {
		t.Fatal("idle residency discarded without a competing use", p)
	}
	for _, a := range p.Actions {
		if a.Kind != "keep" {
			t.Fatal(a)
		}
	}
}

func TestMeasuredReplicaSplitFitsOneEvaluationBudget(t *testing.T) {
	p := SearchWithBudget(sixCards(70), 1)
	if p.Evaluations != 1 || len(p.Holds) != 2 || len(p.Unplaced) > 0 {
		t.Fatal("budget was exhausted before considering the replica split", p)
	}
}
