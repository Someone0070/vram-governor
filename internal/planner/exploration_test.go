package planner

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"testing"
	"time"
	"vram-governor/internal/capability"
)

func explorationBudget() *PassBudget {
	return NewPassBudget(context.Background(), time.Hour, Resources{MemoryBytes: 64 << 20, CPUShare: float64(runtime.GOMAXPROCS(0))})
}
func productionGemma() Snapshot {
	two := Placement{ID: "split-two", NodeID: "node", Model: "gemma-4-31b-it", Cards: []string{"4070S", "6900XT"}, Slots: 12, Context: 32768, MaxContext: 32768, DecodeTPS: 10, PromptTPS: 1000, LoadSeconds: 4, UnloadSeconds: 1, Curve: []Speed{{Concurrency: 1, DecodeTPS: 10}, {Concurrency: 12, DecodeTPS: 40.1}}}
	three := two
	three.ID = "instance-three"
	three.Cards = []string{"4070S", "6900XT", "2080Ti"}
	three.Curve = []Speed{{Concurrency: 1, DecodeTPS: 15}, {Concurrency: 12, DecodeTPS: 67.3}}
	s := Snapshot{Nodes: []Node{{ID: "node", Cards: []Card{{ID: "4070S", TotalMiB: 12 * 1024}, {ID: "6900XT", TotalMiB: 16 * 1024}, {ID: "2080Ti", TotalMiB: 11 * 1024}}}}, Placements: []Placement{two}, Candidates: []Placement{two, three}}
	for i := 0; i < 14; i++ {
		s.Jobs = append(s.Jobs, Job{ID: fmt.Sprint(i), Model: two.Model, OutputTokens: 400, Context: 400})
	}
	return s
}
func TestExplorationProductionGemmaMovesThreeCards(t *testing.T) {
	s := productionGemma()
	keep := Keep(s)
	p := SearchWithin(s, explorationBudget(), keep)
	if len(p.Holds) != 1 || p.Holds[0].Placement.ID != "instance-three" || !ShouldChange(keep, p) {
		t.Fatalf("did not move: %+v", p)
	}
	if p.FloorOptions != 2 || p.FloorCovered != 2 || p.Evaluations < 2 || !p.AlternativeEvaluated || p.BestAlternativeGain <= 0 {
		t.Fatalf("missing diagnostics: %+v", p)
	}
}
func TestExplorationZeroFirstGainCompletesFloor(t *testing.T) {
	s := productionGemma()
	// Keep ranks first; even a losing second option must be evaluated.
	s.Candidates[1].LoadSeconds = 10000
	b := explorationBudget()
	p := SearchWithin(s, b, Keep(s))
	if p.FloorCovered != 2 || p.FloorOptions != 2 || p.Evaluations < 2 {
		t.Fatalf("zero gain stopped floor: %+v", p)
	}
	if !p.AlternativeEvaluated || p.BestAlternativeGain >= 0 {
		t.Fatalf("losing alternative hidden: %+v", p)
	}
	if b.Curve().Outcomes < 2 || b.Curve().ObjectiveM2 <= 0 {
		t.Fatalf("loss did not contribute outcome variance: %+v", b.Curve())
	}
}
func replicaFloorSnapshot() Snapshot {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}, {ID: "b"}, {ID: "c"}}}}}
	for _, card := range []string{"a", "b", "c"} {
		s.Candidates = append(s.Candidates, Placement{ID: card, NodeID: "n", Model: "m", Cards: []string{card}, Slots: 1, Context: 1000, DecodeTPS: 10, LoadSeconds: 1})
	}
	router := s.Candidates[0]
	router.ID = "router"
	s.Candidates = append(s.Candidates, router)
	for i := 0; i < 3; i++ {
		s.Jobs = append(s.Jobs, Job{ID: fmt.Sprint(i), Model: "m", OutputTokens: 100, Context: 100})
	}
	return s
}
func TestExplorationFloorRotatesAcrossHardBudgets(t *testing.T) {
	for _, reason := range []string{"wall/CPU budget", "memory budget"} {
		t.Run(reason, func(t *testing.T) {
			s := replicaFloorSnapshot()
			state := &ExplorationState{}
			seen := map[string]bool{}
			// Four single targets, five disjoint pairs and two three-replica sets.
			const options = 11
			for pass := 0; pass < options; pass++ {
				b := explorationBudget()
				b.UseExplorationState(state)
				b.ctx = &stopAfterEvaluation{context.Background(), b, reason}
				p := SearchWithin(s, b, Keep(s))
				if p.BudgetStop != reason || p.FloorCovered != 1 || p.FloorOptions != options {
					t.Fatalf("pass %d: %+v", pass, p)
				}
				key := fmt.Sprint(state.cursor.indices)
				if seen[key] {
					t.Fatalf("floor repeated before covering all: %s", key)
				}
				seen[key] = true
			}
			if len(seen) != options {
				t.Fatalf("covered %d options", len(seen))
			}
		})
	}
}
func TestExplorationFloorRanksMeasuredSpeed(t *testing.T) {
	s := Canonical(productionGemma())
	s.budget = explorationBudget()
	s.budget.floorPending = true
	state := &ExplorationState{}
	var candidates []Placement
	for _, g := range groups(s) {
		candidates = append(candidates, g.candidates...)
	}
	w := newFloorWalker(s, candidates, state)
	option, ok := w.nextFloor(state)
	if !ok || candidates[option.indices[0]].ID != "instance-three" {
		t.Fatalf("wrong first option: %+v", option)
	}
}
func TestExplorationOutcomeVarianceIncludesTiesAndLosses(t *testing.T) {
	b := explorationBudget()
	b.floorPending = true
	for _, cost := range []float64{100, 100, 140} {
		b.ObserveObjective(cost)
		b.ObserveImprovement(0)
	}
	c := b.Curve()
	if c.Gain != 0 || c.Outcomes != 3 || math.Abs(c.ObjectiveM2-3200.0/3) > 1e-9 || !c.worthwhile(ImprovementCurve{}, .01, 0) {
		t.Fatalf("zero improvements erased spread: %+v", c)
	}
}
func TestUnknownLoadUsesAnyMeasuredModelTier(t *testing.T) {
	views := []CapabilityView{{Model: "gemma", Cards: []string{"elsewhere"}, Loads: []capability.LoadObservation{{Outcome: "loaded", Tier: "ram", WallSeconds: 1}, {Outcome: "loaded", Tier: "ram", WallSeconds: 4}, {Outcome: "loaded", Tier: "ram", WallSeconds: 7}}}}
	seconds, evidence := LoadEstimate("gemma", []string{"new"}, views, "disk")
	if seconds != 4 || evidence != "same-model-measured-load" {
		t.Fatalf("load=%v evidence=%s", seconds, evidence)
	}
	p := ResolveEstimates(Placement{Model: "gemma", Cards: []string{"new"}, DecodeTPS: 10, PromptTPS: 100}, views, "disk")
	if p.LoadSeconds != 4 {
		t.Fatalf("resolved load lost fallback: %+v", p)
	}
}

func TestExplorationPriorLearnsAcrossSingleEvaluationPasses(t *testing.T) {
	c := ImprovementCurve{Evaluations: 1, Outcomes: 1, ObjectiveMean: 100, Seconds: .01}
	recent := ImprovementCurve{Evaluations: 1, Outcomes: 1, ObjectiveMean: 140, Seconds: .01}
	if !c.worthwhile(recent, .01, 0) {
		t.Fatal("single-evaluation pass outcomes lost between-pass variance")
	}
}

func TestExplorationIncludesTargetsEligibleForPartOfModelQueue(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a", TotalMiB: 1000}, {ID: "b", TotalMiB: 1000}}}}}
	for _, id := range []string{"a", "b"} {
		s.Candidates = append(s.Candidates, Placement{ID: id, NodeID: "n", Model: "speech:*", RuntimeClass: "speech", Cards: []string{id}, Slots: 1, Context: 1, LoadSeconds: 1, VRAMMiB: map[string]float64{id: 100}})
		s.Jobs = append(s.Jobs, Job{ID: id, Model: "speech:*", TargetID: id, ServiceSeconds: 3})
	}
	p := SearchWithin(s, explorationBudget(), Keep(s))
	if p.FloorCovered != 3 || p.FloorOptions != 3 || len(p.Assignments) != 2 || len(p.Unplaced) != 0 {
		t.Fatalf("eligible targets were discarded: %+v", p)
	}
}

func TestExplorationOrdersModelsByGainVersusKeep(t *testing.T) {
	a := Placement{ID: "keep-a", NodeID: "n", Model: "a", Cards: []string{"a"}, Slots: 1, DecodeTPS: 10}
	b := Placement{ID: "keep-b", NodeID: "n", Model: "b", Cards: []string{"b"}, Slots: 1, DecodeTPS: 1}
	fasterA, fasterB := a, b
	fasterA.ID, fasterA.DecodeTPS, fasterA.LoadSeconds = "new-a", 20, 1
	fasterB.ID, fasterB.DecodeTPS, fasterB.LoadSeconds = "new-b", 10, 1
	s := Snapshot{Placements: []Placement{a, b}, Jobs: []Job{{Model: "a", OutputTokens: 100}, {Model: "b", OutputTokens: 1000}}}
	state := &ExplorationState{}
	candidates := []Placement{fasterA, fasterB}
	w := newFloorWalker(s, candidates, state)
	option, ok := w.nextFloor(state)
	if !ok || candidates[option.indices[0]].Model != "b" {
		t.Fatalf("ranked absolute cost instead of gain: %+v", option)
	}
}

func TestExplorationRotationSurvivesLiveEvidenceAndQueueChanges(t *testing.T) {
	s := replicaFloorSnapshot()
	state := &ExplorationState{}
	seen := map[string]bool{}
	for pass := 0; pass < 11; pass++ {
		for i := range s.Candidates {
			s.Candidates[i].DecodeTPS = float64(1 + (i+pass)%len(s.Candidates))
		}
		s.Jobs = append(s.Jobs, Job{ID: fmt.Sprint("new-", pass), Model: "m", OutputTokens: 100, Context: 100})
		b := explorationBudget()
		b.UseExplorationState(state)
		b.ctx = &stopAfterEvaluation{context.Background(), b, "wall/CPU budget"}
		p := SearchWithin(s, b, Keep(s))
		if p.FloorCovered != 1 || p.FloorOptions != 11 {
			t.Fatalf("pass %d: %+v", pass, p)
		}
		key := fmt.Sprint(state.cursor.indices)
		if seen[key] {
			t.Fatalf("live evidence reset rotation at pass %d: %s", pass, key)
		}
		seen[key] = true
	}
}
