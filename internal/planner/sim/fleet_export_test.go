package sim

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
	"vram-governor/internal/trace"
)

func TestThreeCardExportBusyCardsAndTodayUsesIdleCards(t *testing.T) {
	var views []planner.CapabilityView
	for i := 0; i < 3; i++ {
		card := fmt.Sprintf("cmp170-gpu%d", i)
		model := "calibration"
		if i == 0 {
			model = "gemma"
		}
		views = append(views, planner.CapabilityView{Model: model, Cards: []string{card}, Identity: capability.Identity{GGUF: capability.File{Path: "/" + model, Size: 1e9}}, Config: capability.Config{Context: 1000, Slots: 1}, Fit: capability.Model{Devices: map[string]capability.Coefficients{card: {Fixed: 1000, Count: 1}}}, SpeedCurve: []capability.SpeedPoint{{Concurrency: 1, DecodeTPS: 10, PromptTPS: 100}}, LoadTime: map[string]float64{"disk": 1}})
	}
	// Round-trip the exact export schema consumed by cmd/plansim.
	b, err := json.Marshal(views)
	if err != nil {
		t.Fatal(err)
	}
	views = nil
	if err = json.Unmarshal(b, &views); err != nil {
		t.Fatal(err)
	}
	nodes := planner.ExportNodes(views)
	if len(nodes) != 1 || len(nodes[0].Cards) != 3 {
		t.Fatal(nodes)
	}
	jobs := []planner.Job{{ID: "running", Model: "gemma", OutputTokens: 1000, Context: 1000}}
	candidates := planner.Candidates(nodes, views, jobs, nil)
	cards := map[string]bool{}
	var old planner.Placement
	for _, p := range candidates {
		for _, c := range p.Cards {
			cards[c] = true
		}
		if p.Cards[0] == "cmp170-gpu0" && p.Context == 1000 {
			old = p
		}
	}
	if len(cards) != 3 {
		t.Fatalf("only %d busy-able cards: %+v", len(cards), candidates)
	}
	old.Model = "busy"
	old.ID = "resident-gpu0"
	jobs[0].Model = "busy"
	jobs[0].Running = true
	jobs[0].PlacementID = old.ID
	fleet := planner.Snapshot{Nodes: nodes, Candidates: candidates, Placements: []planner.Placement{old}, Jobs: jobs}
	arrivals := []trace.Arrival{{Model: "gemma", MaxOutput: 100, Offset: time.Second}}
	result, err := Replay(fleet, arrivals, "today")
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Unplaced) > 0 || result.CardBusyShare["cmp170-gpu1"] <= 0 {
		t.Fatalf("today ignored idle gpu1: %+v", result)
	}
	old.Cards = []string{"cmp170-gpu0", "cmp170-gpu1"}
	fleet.Placements = []planner.Placement{old}
	result, err = Replay(fleet, arrivals, "today")
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Unplaced) > 0 || result.CardBusyShare["cmp170-gpu2"] <= 0 {
		t.Fatalf("today ignored idle gpu2: %+v", result)
	}
}

func TestExportInventoryAndAdvertisedTargetsWithoutCardSetFits(t *testing.T) {
	v := planner.CapabilityView{Model: "gemma", Cards: []string{"cmp170-gpu0"}, Identity: capability.Identity{GGUF: capability.File{Path: "/gemma", Size: 1e9}}, Config: capability.Config{Context: 1000, Slots: 1}, Fit: capability.Model{Devices: map[string]capability.Coefficients{"cmp170-gpu0": {Fixed: 1000, Count: 1}}}, SpeedCurve: []capability.SpeedPoint{{Concurrency: 1, DecodeTPS: 10, PromptTPS: 100}}, LoadTime: map[string]float64{"disk": 1}}
	n := planner.Node{ID: "cmp170"}
	for i := 0; i < 3; i++ {
		card := fmt.Sprintf("cmp170-gpu%d", i)
		n.Cards = append(n.Cards, planner.Card{ID: card, TotalMiB: 8000})
		v.Targets = append(v.Targets, planner.Placement{ID: fmt.Sprintf("route%d", i), Model: "gemma", NodeID: n.ID, Cards: []string{card}, Slots: 1, Context: 1000, DecodeTPS: 10, PromptTPS: 100})
	}
	v.Nodes = []planner.Node{n}
	views := []planner.CapabilityView{v}
	nodes := planner.ExportNodes(views)
	candidates := planner.Candidates(nodes, views, []planner.Job{{Model: "gemma", OutputTokens: 100, Context: 100}}, nil)
	cards := map[string]bool{}
	for _, p := range candidates {
		for _, c := range p.Cards {
			cards[c] = true
		}
	}
	if len(nodes) != 1 || len(nodes[0].Cards) != 3 || len(cards) != 3 {
		t.Fatalf("inventory or advertised targets missing: nodes=%+v candidates=%+v", nodes, candidates)
	}
}
