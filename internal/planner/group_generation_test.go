package planner

import (
	"fmt"
	"testing"
	"vram-governor/internal/capability"
)

func TestMeasuredMemoryGeneratesThreeCardGroupsForThirtyGB(t *testing.T) {
	n := Node{ID: "n"}
	v := CapabilityView{Model: "30GB", Identity: capability.Identity{GGUF: capability.File{Path: "/30.gguf", Size: 30 << 30}}, Config: capability.Config{Context: 8192, Slots: 2, Flags: map[string]string{"mtp": "true"}}, Fit: capability.Model{Devices: map[string]capability.Coefficients{}}, LoadTime: map[string]float64{"disk": 10}, SpeedCurve: []capability.SpeedPoint{{Concurrency: 1, DecodeTPS: 50, PromptTPS: 1000, Count: 20}}}
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("n-gpu%d", i)
		n.Cards = append(n.Cards, Card{ID: id, TotalMiB: 12000})
		v.Cards = append(v.Cards, id)
		v.Fit.Devices[id] = capability.Coefficients{Fixed: 5120, PerToken: .1, Count: 10}
	}
	jobs := []Job{{ID: "1", Model: v.Model, PromptTokens: 200, OutputTokens: 1000}, {ID: "2", Model: v.Model, PromptTokens: 100, OutputTokens: 100}}
	candidates := Candidates([]Node{n}, []CapabilityView{v}, jobs, nil)
	found := false
	for _, p := range candidates {
		if len(p.Cards) < 3 {
			t.Fatal("weights do not fit", p)
		}
		if len(p.Cards) == 3 {
			found = true
			if !p.SpeedUnknown || p.Decode.Count != 0 || p.DecodeTPS != 0 || p.PromptTPS != 0 || p.Config.MTPState() != "true" {
				t.Fatal("memory-only transfer fabricated speed or lost flags", p)
			}
		}
		if p.Slots == 2 && p.Context == 1400 && p.MaxContext != 1200 {
			t.Fatal("per-request versus pooled context", p)
		}
	}
	if !found {
		t.Fatal("no three-card candidates")
	}
}
