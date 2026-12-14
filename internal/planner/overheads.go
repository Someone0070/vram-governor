package planner

import "vram-governor/internal/capability"

func withCardOverheads(nodes []Node, views []CapabilityView) []Node {
	out := append([]Node(nil), nodes...)
	samples := map[string][]float64{}
	for _, v := range views {
		for _, o := range v.Loads {
			if o.Outcome != "loaded" || o.MemoryIncomplete {
				continue
			}
			for id, b := range o.Buffers {
				card := id
				if mapped := o.DeviceAccelerators[id]; mapped != "" {
					card = mapped
				}
				samples[card] = append(samples[card], b.Compute+b.Output)
			}
		}
	}
	for i := range out {
		out[i].Cards = append([]Card(nil), nodes[i].Cards...)
		for j := range out[i].Cards {
			c := &out[i].Cards[j]
			if len(samples[c.ID]) > 0 {
				c.FixedOverhead = capability.Measure(samples[c.ID])
			}
		}
	}
	return out
}
