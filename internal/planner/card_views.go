package planner

import "vram-governor/internal/capability"

// A measured single-card memory fit can be evaluated on another card's real
// capacity; speed transfer still requires independent bandwidth observations.
func expandCardViews(nodes []Node, views []CapabilityView) []CapabilityView {
	out := append([]CapabilityView(nil), views...)
	seen := map[string]bool{}
	for _, v := range views {
		seen[v.Model+"/"+capability.CardKey(v.Cards)] = true
	}
	for _, v := range views {
		if len(v.Cards) != 1 {
			continue
		}
		b, ok := v.Fit.Devices[v.Cards[0]]
		if !ok || b.Count == 0 {
			continue
		}
		for _, n := range nodes {
			for _, c := range n.Cards {
				key := v.Model + "/" + c.ID
				if seen[key] || c.Blocked || c.TotalMiB <= 0 {
					continue
				}
				p := ResolveEstimates(Placement{Model: v.Model, Cards: []string{c.ID}}, views, "disk")
				if p.DecodeEvidence != 4 {
					continue
				}
				copy := v
				copy.Cards = []string{c.ID}
				copy.Fit = capability.Model{Devices: map[string]capability.Coefficients{c.ID: b}}
				copy.SpeedCurve = nil
				copy.CombinedCurve = nil
				out = append(out, copy)
				seen[key] = true
			}
		}
	}
	return out
}
