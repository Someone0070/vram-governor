package planner

import (
	"testing"
	"vram-governor/internal/capability"
)

func TestPlannerCapabilityFitWarmCostsAndAggregateSpeed(t *testing.T) {
	view := CapabilityView{Model: "m", Cards: []string{"n-gpu0"}, Config: capability.Config{Slots: 2, Context: 1000}, Fit: capability.Model{Devices: map[string]capability.Coefficients{"n-gpu0": {Fixed: 100, PerToken: 1, PerSlot: 10, Count: 3}}}, LoadTime: map[string]float64{"disk": 20, "ram": 3}, SpeedCurve: []capability.SpeedPoint{{Model: "m", Concurrency: 1, DecodeTPS: 10, PromptTPS: 100, Count: 2}, {Model: "m", Concurrency: 2, DecodeTPS: 8, PromptTPS: 80, Count: 2}}}
	nodes := []Node{{ID: "n", Cards: []Card{{ID: "n-gpu0", TotalMiB: 1120}}}}
	jobs := []Job{{ID: "a", Model: "m", OutputTokens: 100, Context: 100}, {ID: "b", Model: "m", OutputTokens: 100, Context: 100}}
	ps := Candidates(nodes, []CapabilityView{view}, jobs, map[string]bool{"n/m": true})
	if len(ps) == 0 {
		t.Fatal("no fitting candidates")
	}
	for _, p := range ps {
		if p.LoadSeconds != 3 || p.Efficiency != .8 || Rate(p, 2, false) != 16 {
			t.Fatalf("wrong speed/tier: %+v", p)
		}
	}
	view.CombinedCurve = []capability.SpeedPoint{{Model: "m", Concurrency: 2, DecodeTPS: 12, Count: 5}}
	ps = Candidates(nodes, []CapabilityView{view}, jobs, nil)
	if ps[0].LoadSeconds != 20 || Rate(ps[0], 2, false) != 12 {
		t.Fatal("aggregate sample did not override job speed", ps[0])
	}
	nodes[0].Cards[0].TotalMiB = 100
	if ps := Candidates(nodes, []CapabilityView{view}, jobs, nil); len(ps) != 0 {
		t.Fatal("ignored memory fit", ps)
	}
}
func TestPlannerCombinedCurveRequiresMeasurements(t *testing.T) {
	rows := []capability.SpeedObservation{{Model: "m", TargetID: "p", Concurrency: 2, DecodeTPS: 999}}
	for i := 0; i < 4; i++ {
		rows = append(rows, capability.SpeedObservation{Model: "m", TargetID: "p", Concurrency: 2, DecodeTPS: 12, Curve: true})
	}
	if points := CombinedCurve(rows); len(points) != 1 || points[0].Decode.Count != 4 {
		t.Fatal("sparse observations lost", points)
	}
	rows = append(rows, capability.SpeedObservation{Model: "m", TargetID: "p", Concurrency: 2, DecodeTPS: 12, Curve: true})
	points := CombinedCurve(rows)
	if len(points) != 1 || points[0].DecodeTPS != 12 {
		t.Fatal(points)
	}
}
