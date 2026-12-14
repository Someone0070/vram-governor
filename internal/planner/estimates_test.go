package planner

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
	"vram-governor/internal/capability"
)

func measuredView(model, card string, size int64, decode, prompt, load float64) CapabilityView {
	return CapabilityView{Model: model, Cards: []string{card}, Identity: capability.Identity{GGUF: capability.File{Path: "/" + model, Size: size}}, Config: capability.Config{Context: 1000, Slots: 1}, Fit: capability.Model{Devices: map[string]capability.Coefficients{card: {Fixed: 100, Count: 1}}}, SpeedCurve: []capability.SpeedPoint{{Concurrency: 1, DecodeTPS: decode, PromptTPS: prompt}}, LoadTime: map[string]float64{"disk": load}}
}
func TestPlacementSpeedEvidenceOrderAndBandwidth(t *testing.T) {
	views := []CapabilityView{measuredView("gemma", "cmp170-gpu0", 10e9, 20, 200, 10), measuredView("other", "cmp170-gpu1", 5e9, 80, 800, 5)}
	p := Placement{Model: "gemma", Cards: []string{"cmp170-gpu0"}, DecodeTPS: 7, PromptTPS: 70, DecodeEvidence: 1, PromptEvidence: 1}
	p = ResolveEstimates(p, views, "disk")
	if p.DecodeTPS != 7 || p.DecodeEvidence != 1 {
		t.Fatal(p)
	}
	p.DecodeEvidence, p.PromptEvidence = 0, 0
	p = ResolveEstimates(p, views, "disk")
	if p.DecodeTPS != 20 || p.DecodeEvidence != 2 {
		t.Fatal(p)
	}
	p = ResolveEstimates(Placement{Model: "gemma", Cards: []string{"cmp170-gpu1"}, DecodeTPS: 9, PromptTPS: 90}, views, "disk")
	if p.DecodeTPS != 9 || p.DecodeEvidence != 3 {
		t.Fatal(p)
	}
	p = ResolveEstimates(Placement{Model: "gemma", Cards: []string{"cmp170-gpu1"}}, views, "disk")
	if p.DecodeTPS != 40 || p.PromptTPS != 400 || p.DecodeEvidence != 4 {
		t.Fatal(p)
	}
	p = ResolveEstimates(Placement{Model: "gemma", Cards: []string{"cmp170-gpu2"}}, views, "disk")
	if !p.SpeedUnknown || p.DecodeEvidence != 0 {
		t.Fatal(p)
	}
}
func TestPlacementLoadEvidenceTiersAndUnknown(t *testing.T) {
	views := []CapabilityView{measuredView("gemma", "n-gpu0", 10e9, 20, 200, 10), measuredView("other", "n-gpu1", 5e9, 80, 800, 20)}
	views[1].LoadTime["ram"] = 2
	for _, tc := range []struct {
		model, card, tier, evidence string
		want                        float64
	}{
		{"gemma", "n-gpu0", "disk", "capability:disk", 10},
		{"gemma", "n-gpu1", "disk", "same-model-bytes:disk", 10},
		{"gemma", "n-gpu0", "ram", "tier-median-per-GB:ram", 4},
		{"missing", "n-gpu0", "ram", "unknown:ram", -1},
	} {
		got, evidence := LoadEstimate(tc.model, []string{tc.card}, views, tc.tier)
		if got != tc.want || evidence != tc.evidence {
			t.Fatalf("%+v: %v %s", tc, got, evidence)
		}
	}
}
func TestProductionGemmaUnknownInstanceWithOneQueuedJobKeeps(t *testing.T) {
	cards := []string{"cmp170-node-gpu0", "cmp170-node-gpu1", "cmp170-node-gpu2"}
	p := Placement{ID: "cmp170-node-inst-gemma", NodeID: "cmp170-node", Model: "gemma-4-31b-it", Cards: cards, Slots: 1, Context: 8192}
	s := Snapshot{Placements: []Placement{p}, Jobs: []Job{{ID: "queued", Model: p.Model, OutputTokens: 512, Context: 512}}}
	for _, id := range cards {
		if len(s.Nodes) == 0 {
			s.Nodes = append(s.Nodes, Node{ID: p.NodeID})
		}
		s.Nodes[0].Cards = append(s.Nodes[0].Cards, Card{ID: id, TotalMiB: 16000})
	}
	for _, policy := range []func(Snapshot) Plan{Keep, Search} {
		plan := policy(s)
		if !plan.PredictionUnknown || plan.Makespan != -1 || len(plan.Holds) != 1 || plan.Holds[0].Placement.ID != p.ID {
			t.Fatal(plan)
		}
		for _, a := range plan.Actions {
			if a.Kind != "keep" || !strings.Contains(a.Reason, "unknown") {
				t.Fatal(a)
			}
		}
		if _, err := json.Marshal(plan); err != nil {
			t.Fatal(err)
		}
	}
}
func TestMovesRequireStrictFasterDrainIncludingSwitch(t *testing.T) {
	old := Placement{ID: "old", NodeID: "n", Model: "m", Cards: []string{"n-gpu0"}, Slots: 1, Context: 1000, DecodeTPS: 10, PromptTPS: 100, UnloadSeconds: 1}
	dest := old
	dest.ID = "new"
	dest.DecodeTPS = 20
	dest.LoadSeconds = 10
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "n-gpu0", TotalMiB: 1000}}}}, Placements: []Placement{old}, Candidates: []Placement{dest}, Jobs: []Job{{ID: "j", Model: "m", OutputTokens: 100, Context: 100}}}
	plan := Search(s)
	if len(plan.Holds) != 1 || plan.Holds[0].Placement.ID != old.ID {
		t.Fatal(plan)
	}
	dest.LoadSeconds = 1
	s.Candidates = []Placement{dest}
	plan = Search(s)
	if len(plan.Holds) != 1 || plan.Holds[0].Placement.ID != dest.ID || math.Abs(plan.Makespan-7) > 1e-6 {
		t.Fatal(plan)
	}
}

func TestUnknownLoadNeverCreatesFreeSwitch(t *testing.T) {
	p := Placement{ID: "p", NodeID: "n", Model: "m", Cards: []string{"a"}, Slots: 1, Context: 100, DecodeTPS: 10}
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a"}}}}, Candidates: []Placement{p}, Jobs: []Job{{ID: "j", Model: "m", OutputTokens: 10, Context: 10}}}
	if got := Search(s); len(got.Holds) != 0 || len(got.Unplaced) != 1 {
		t.Fatalf("unknown load treated as free: %+v", got)
	}
}

func TestSameModelLoadWithoutSizeMetadata(t *testing.T) {
	views := []CapabilityView{{Model: "speech", Cards: []string{"n-gpu0"}, LoadTime: map[string]float64{"disk": 7}}}
	got, why := LoadEstimate("speech", []string{"n-gpu2"}, views, "disk")
	if got != 7 || why != "same-model-bytes:disk" {
		t.Fatalf("lost same-model measured load without weights: %v %s", got, why)
	}
}
