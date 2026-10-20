package planner

import (
	"testing"
	"time"
	"vram-governor/internal/capability"
)

func TestRAMDemandRanksQueuedSlowModelAboveIdleSmall(t *testing.T) {
	now := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	s := Snapshot{Candidates: []Placement{{ID: "big", NodeID: "n", Model: "gemma", Cards: []string{"gpu"}}, {ID: "small", NodeID: "n", Model: "idle", Cards: []string{"gpu"}}}, Jobs: []Job{{ID: "q", Model: "gemma", OutputTokens: 1000}}}
	views := []CapabilityView{
		{Model: "gemma", Cards: []string{"gpu"}, Identity: capability.Identity{GGUF: capability.File{Size: 20 << 30}}, LoadTime: map[string]float64{"disk": 40, "ram": 7}},
		{Model: "idle", Cards: []string{"gpu"}, Identity: capability.Identity{GGUF: capability.File{Size: 1 << 30}}, LoadTime: map[string]float64{"disk": 2, "ram": 1}},
	}
	uses := []RAMUse{
		{Model: "gemma", NodeID: "n", Arrival: now.Add(-3 * time.Minute), UsedAt: now.Add(-3 * time.Minute), Work: 1000},
		{Model: "gemma", NodeID: "n", Arrival: now.Add(-time.Minute), UsedAt: now.Add(-time.Minute), Work: 1000},
	}
	pins := RankRAM(now, now.Add(-24*time.Hour), s, Plan{}, views, uses, nil)["n"]
	if len(pins) != 2 || pins[0].Model != "gemma" || pins[0].Value <= pins[1].Value || pins[0].Probability != 1 || pins[0].SavedSeconds != 33 || pins[0].HorizonSeconds != 120 || pins[0].EstimatedLoad {
		t.Fatalf("ranking = %+v", pins)
	}
	// Emptying the queue leaves arrival-driven benefit, avoiding a cold reload.
	s.Jobs = nil
	idle := RankRAM(now, now.Add(-24*time.Hour), s, Plan{}, views, uses, nil)["n"][0]
	if idle.Value <= 0 || idle.Probability <= 0 || idle.Probability >= 1 {
		t.Fatalf("lost historical demand: %+v", idle)
	}
	later := RankRAM(now.Add(time.Hour), now.Add(-23*time.Hour), s, Plan{}, views, uses, nil)["n"][0]
	if later.Value >= idle.Value {
		t.Fatalf("arrival rate did not decay: now=%+v later=%+v", idle, later)
	}
}

func TestRAMDemandPlanAttributionAndMeasuredMedian(t *testing.T) {
	now := time.Now()
	a := Placement{ID: "a", NodeID: "one", Model: "m"}
	b := Placement{ID: "b", NodeID: "two", Model: "m"}
	s := Snapshot{Candidates: []Placement{a, b}, Jobs: []Job{{ID: "q", Model: "m", OutputTokens: 100}}}
	plan := Plan{Holds: []Hold{{Placement: b, Start: 2}}, Assignments: []Assignment{{JobID: "q", PlacementID: "b", Start: 2}}}
	uses := []RAMUse{
		{Model: "m", Arrival: now.Add(-100 * time.Second), UsedAt: now.Add(-100 * time.Second)},
		{Model: "m", Arrival: now.Add(-90 * time.Second), UsedAt: now.Add(-90 * time.Second)},
		{Model: "m", Arrival: now.Add(-60 * time.Second), UsedAt: now.Add(-60 * time.Second)},
	}
	out := RankRAM(now, now.Add(-time.Hour), s, plan, nil, uses, nil)
	one, two := out["one"][0], out["two"][0]
	if two.Probability != 1 || one.Probability >= 1 || two.Value <= one.Value || two.HorizonSeconds != 20 || !two.EstimatedLoad {
		t.Fatalf("one=%+v two=%+v", one, two)
	}
	// A planned load beyond the use horizon must not be treated as certain.
	plan.Holds[0].Start = 100
	plan.Assignments[0].Start = 100
	out = RankRAM(now, now.Add(-time.Hour), s, plan, nil, uses, nil)
	if out["two"][0].Probability == 1 {
		t.Fatal("future plan outside horizon became certain")
	}
}

func TestRAMDemandFallbackUsesMeasuredFileSizes(t *testing.T) {
	now := time.Now()
	s := Snapshot{Candidates: []Placement{{ID: "a", NodeID: "n", Model: "small"}, {ID: "b", NodeID: "n", Model: "large"}}, Jobs: []Job{{ID: "s", Model: "small", OutputTokens: 100}, {ID: "l", Model: "large", OutputTokens: 100}}}
	out := RankRAM(now, now.Add(-time.Hour), s, Plan{}, nil, nil, map[string]map[string]int64{"n": {"small": 1 << 20, "large": 10 << 30}})["n"]
	if len(out) != 2 || out[0].Model != "large" || out[0].Bytes != 10<<30 || !out[0].EstimatedLoad || out[0].SavedSeconds <= out[1].SavedSeconds {
		t.Fatalf("size fallback=%+v", out)
	}
}
