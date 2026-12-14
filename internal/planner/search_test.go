package planner

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"testing"
	"vram-governor/internal/capability"
)

func scenario27(n int, output float64) Snapshot {
	two := Placement{ID: "gpus0-1", NodeID: "node", Model: "qwen3.8-27b-q5_k_m", Cards: []string{"gpu0", "gpu1"}, Slots: 7, Context: 57000, MaxContext: 57000, DecodeTPS: 31, PromptTPS: 1000, LoadSeconds: 8, UnloadSeconds: 1, ParkSeconds: 2, ResumeSeconds: 1, Efficiency: .25}
	three := two
	three.ID = "gpus0-1-2"
	three.Cards = []string{"gpu0", "gpu1", "gpu2"}
	three.Slots = 16
	three.Context = 60000
	three.DecodeTPS = 40.9
	for i := 1; i <= 16; i++ {
		three.Curve = append(three.Curve, Speed{Concurrency: i, DecodeTPS: 40.9 + 6.5*float64(i-1), PromptTPS: 1000})
		if i <= 7 {
			two.Curve = append(two.Curve, Speed{Concurrency: i, DecodeTPS: 31 + 3*float64(i-1), PromptTPS: 1000})
		}
	}
	s := Snapshot{Nodes: []Node{{ID: "node", Cards: []Card{{ID: "gpu0"}, {ID: "gpu1"}, {ID: "gpu2"}}}}, Placements: []Placement{two}, Candidates: []Placement{two, three}}
	for i := 0; i < n; i++ {
		s.Jobs = append(s.Jobs, Job{ID: fmt.Sprintf("job-%02d", i), Model: two.Model, OutputTokens: output, Context: int(output)})
	}
	return s
}
func TestPlanner27BMovesAndShortQueueStays(t *testing.T) {
	for _, tc := range []struct {
		n      int
		output float64
		want   string
	}{{7, 1000, "gpus0-1-2"}, {1, 20, "gpus0-1"}} {
		s := scenario27(tc.n, tc.output)
		p := Search(s)
		if len(p.Holds) != 1 || p.Holds[0].Placement.ID != tc.want {
			t.Fatalf("n=%d plan=%+v", tc.n, p)
		}
		if tc.n > 1 && p.Makespan >= Keep(s).Makespan {
			t.Fatalf("move did not pay: %+v", p)
		}
		for _, a := range p.Actions {
			if a.Reason == "" {
				t.Fatal("missing action explanation")
			}
		}
	}
}
func TestPlannerBigContextUsesExpectedFinish(t *testing.T) {
	s := scenario27(1, 58000)
	p3 := s.Candidates[1]
	p3.MaxContext = 60000
	s.Candidates[1] = p3
	p4 := p3
	p4.ID = "four"
	p4.Cards = append(append([]string(nil), p3.Cards...), "gpu3")
	p4.DecodeTPS = 1000
	p4.Context = 100000
	s.Nodes[0].Cards = append(s.Nodes[0].Cards, Card{ID: "gpu3"})
	s.Candidates = append(s.Candidates, p4)
	p := Search(s)
	if len(p.Holds) != 1 || p.Makespan > Keep(s).Makespan {
		t.Fatalf("big context: %+v", p)
	}
}
func TestPlannerPacksCompetingModels(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}, {ID: "b"}}}}, Jobs: []Job{{ID: "a", Model: "A", OutputTokens: 100, Context: 100}, {ID: "b", Model: "B", OutputTokens: 100, Context: 100}}}
	for _, m := range []string{"A", "B"} {
		for _, card := range []string{"a", "b"} {
			s.Candidates = append(s.Candidates, Placement{ID: m + card, NodeID: "n", Model: m, Cards: []string{card}, Slots: 1, Context: 1000, DecodeTPS: 10, LoadSeconds: 1})
		}
	}
	p := Search(s)
	if len(p.Holds) != 2 || p.Makespan != 11 || overlap(p.Holds[0].Placement, p.Holds[1].Placement) {
		t.Fatalf("did not pack: %+v", p)
	}
}
func TestPlannerFleetShapesAndDeterminism(t *testing.T) {
	for _, n := range []int{1, 5} {
		s := Snapshot{Jobs: []Job{{ID: "j", Model: "m", OutputTokens: 10, Context: 10}}}
		for _, node := range []string{"one", "two"} {
			pn := Node{ID: node}
			cards := []string{}
			for i := 0; i < n; i++ {
				id := fmt.Sprintf("%s-gpu%d", node, i)
				pn.Cards = append(pn.Cards, Card{ID: id})
				cards = append(cards, id)
			}
			s.Nodes = append(s.Nodes, pn)
			s.Candidates = append(s.Candidates, Placement{ID: node, NodeID: node, Model: "m", Cards: cards, Slots: 1, Context: 100, DecodeTPS: 10, LoadSeconds: 1})
		}
		before, _ := json.Marshal(s)
		want := Search(s)
		for i := 0; i < 20; i++ {
			if p := Search(s); !reflect.DeepEqual(want, p) {
				t.Fatal("nondeterministic plan")
			}
		}
		s.Nodes[0], s.Nodes[1] = s.Nodes[1], s.Nodes[0]
		s.Candidates[0], s.Candidates[1] = s.Candidates[1], s.Candidates[0]
		if !reflect.DeepEqual(want, Search(s)) {
			t.Fatal("input ordering changed plan")
		}
		if len(want.Unplaced) > 0 || len(want.Holds[0].Placement.Cards) != n {
			t.Fatalf("fleet %d: %+v", n, want)
		}
		s.Nodes[0], s.Nodes[1] = s.Nodes[1], s.Nodes[0]
		s.Candidates[0], s.Candidates[1] = s.Candidates[1], s.Candidates[0]
		after, _ := json.Marshal(s)
		if string(before) != string(after) {
			t.Fatal("input mutated")
		}
	}
}
func TestPlannerRejectsCrossNodeAndBlockedCards(t *testing.T) {
	s := scenario27(1, 100)
	s.Nodes[0].Cards[2].Blocked = true
	p := Search(s)
	if p.Holds[0].Placement.ID != "gpus0-1" {
		t.Fatal(p)
	}
	s.Candidates[0].Cards = []string{"other-node-gpu0"}
	s.Placements = nil
	s.Candidates = s.Candidates[:1]
	if p := Search(s); len(p.Unplaced) != 1 {
		t.Fatal("accepted absent/cross-node card", p)
	}
}
func TestPlannerRunningMoveIncludesParkAndResume(t *testing.T) {
	s := scenario27(7, 2000)
	s.Jobs[0].Running = true
	s.Jobs[0].PlacementID = s.Placements[0].ID
	p := Search(s)
	if p.Holds[0].Placement.ID != "gpus0-1-2" || p.Assignments[0].Start < 12 {
		t.Fatalf("free switch: %+v", p)
	}
}
func TestPlannerPromptAndContextPool(t *testing.T) {
	p := Placement{ID: "p", Slots: 2, Context: 100, DecodeTPS: 10, PromptTPS: 10, Efficiency: 1}
	a, f := Drain(p, []Job{{ID: "a", PromptTokens: 40, OutputTokens: 20, Context: 60}, {ID: "b", PromptTokens: 40, OutputTokens: 20, Context: 60}}, 0, 2)
	if len(a) != 2 || f != 12 || a[1].Start != 6 {
		t.Fatalf("context ignored: %v %.1f", a, f)
	}
}
func BenchmarkPlanner(b *testing.B) {
	s := scenario27(7, 1000)
	for i := 0; i < b.N; i++ {
		Search(s)
	}
}

func TestPlannerKeepsMultipleRunningCopiesInBaseline(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}, {ID: "b"}}}}}
	for _, card := range []string{"a", "b"} {
		p := Placement{ID: card, NodeID: "n", Model: "m", Cards: []string{card}, Slots: 1, Context: 1000, DecodeTPS: 10, ParkSeconds: 10, LoadSeconds: 10, ResumeSeconds: 10}
		s.Placements = append(s.Placements, p)
		s.Candidates = append(s.Candidates, p)
		s.Jobs = append(s.Jobs, Job{ID: card, Model: "m", OutputTokens: 100, Context: 100, Running: true, PlacementID: card})
	}
	keep := Keep(s)
	if len(keep.Holds) != 2 || keep.Makespan != 10 {
		t.Fatalf("baseline migrated work: %+v", keep)
	}
	if p := Search(s); p.Makespan > keep.Makespan {
		t.Fatalf("regressed resident copies: %+v", p)
	}
}
func TestPlannerCardsAreLocalToTheirNodes(t *testing.T) {
	s := Snapshot{}
	for _, node := range []string{"a", "b"} {
		s.Nodes = append(s.Nodes, Node{ID: node, Cards: []Card{{ID: "gpu0"}}})
		s.Candidates = append(s.Candidates, Placement{ID: node, NodeID: node, Model: node, Cards: []string{"gpu0"}, Slots: 1, Context: 100, DecodeTPS: 10, LoadSeconds: 1})
		s.Jobs = append(s.Jobs, Job{ID: node, Model: node, OutputTokens: 100, Context: 100})
	}
	if p := Search(s); p.Makespan != 11 || len(p.Unplaced) != 0 {
		t.Fatalf("serialized independent nodes: %+v", p)
	}
}
func TestPlannerTransientCardUnavailableUntilUnloadFinishes(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a", AvailableAfter: 9}}}}, Candidates: []Placement{{ID: "p", NodeID: "n", Model: "m", Cards: []string{"a"}, Slots: 1, Context: 100, DecodeTPS: 10, LoadSeconds: 1}}, Jobs: []Job{{ID: "j", Model: "m", OutputTokens: 100, Context: 100}}}
	if p := Search(s); p.Assignments[0].Start != 10 || p.Makespan != 20 {
		t.Fatalf("borrowed unavailable card: %+v", p)
	}
}

func TestPlannerCompletionTimeBreaksEqualMakespan(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}}}}, Candidates: []Placement{{ID: "p", NodeID: "n", Model: "m", Cards: []string{"a"}, Slots: 1, Context: 1000, DecodeTPS: 10, LoadSeconds: 1}}, Jobs: []Job{{ID: "a-long", Model: "m", OutputTokens: 100, Context: 100}, {ID: "z-short", Model: "m", OutputTokens: 10, Context: 10}}}
	p := Search(s)
	if p.Makespan != 12 || p.Assignments[0].JobID != "z-short" || p.MeanCompletion != 7 {
		t.Fatalf("completion tie-break ignored: %+v", p)
	}
}

func TestSearchWithBudgetCapsWorkAndRemainsDeterministic(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}, {ID: "b"}}}}, Jobs: []Job{{ID: "one", Model: "m", OutputTokens: 100, Context: 100}, {ID: "two", Model: "other", OutputTokens: 100, Context: 100}}}
	for _, model := range []string{"m", "other"} {
		for _, card := range []string{"a", "b"} {
			s.Candidates = append(s.Candidates, Placement{ID: model + card, NodeID: "n", Model: model, Cards: []string{card}, Slots: 1, Context: 1000, LoadSeconds: 1, DecodeTPS: 10})
		}
	}
	a := SearchWithBudget(s, 1)
	if a.Evaluations > 1 || len(a.Unplaced) > 0 {
		t.Fatalf("work cap or baseline lost: %+v", a)
	}
	b := SearchWithBudget(s, 1)
	if !reflect.DeepEqual(a, b) {
		t.Fatal("work cap depends on execution timing")
	}
}

func TestKeepMakespanUsesPerJobDurationAcrossSlots(t *testing.T) {
	p := Placement{ID: "split", NodeID: "node", Model: "gemma-4-31b-it", Cards: []string{"gpu0", "gpu1", "gpu2"}, Slots: 4, Context: 10000, MaxContext: 10000, DecodeTPS: 5, Efficiency: 1, Rates: map[int]RateDistribution{4: {Decode: capability.Distribution{Mean: 20}}}}
	s := Snapshot{Nodes: []Node{{ID: "node", Cards: []Card{{ID: "gpu0"}, {ID: "gpu1"}, {ID: "gpu2"}}}}, Placements: []Placement{p}}
	for i := 0; i < 9; i++ {
		s.Jobs = append(s.Jobs, Job{ID: fmt.Sprintf("gemma-%d", i), Model: p.Model, OutputTokens: 1500, Context: 1500})
	}
	keep := Keep(s)
	want := float64(len(s.Jobs)) * 300 / float64(p.Slots)
	if len(keep.Unplaced) != 0 || math.Abs(keep.Makespan-want) > 300 {
		t.Fatalf("keep makespan=%v want approximately %v, plan=%+v", keep.Makespan, want, keep)
	}
}
