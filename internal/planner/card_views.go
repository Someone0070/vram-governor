package planner

import (
	"math"
	"time"
	"vram-governor/internal/capability"
)

// expandCardViews enumerates node-local card groups, transferring the measured
// structural memory model. Counts and residuals remain those of its evidence.
// A transferred speed is an exploration prior, never an observed curve.
func expandCardViews(nodes []Node, views []CapabilityView) []CapabilityView {
	return expandCardViewsUntil(nodes, views, time.Time{})
}
func expandCardViewsUntil(nodes []Node, views []CapabilityView, deadline time.Time) []CapabilityView {
	nodes = withCardOverheads(nodes, views)
	out := append([]CapabilityView(nil), views...)
	seen := map[string]bool{}
	for _, v := range views {
		seen[v.Model+"/"+v.Config.FlagKey()+"/"+capability.CardKey(v.Cards)] = true
	}
	for _, v := range views {
		if !deadline.IsZero() && time.Now().After(deadline) {
			break
		}
		if len(v.Fit.Devices) == 0 {
			continue
		}
		aggregate := capability.Coefficients{}
		known := true
		for _, c := range v.Fit.Devices {
			known = known && c.Count > 0
			aggregate.Fixed += c.Fixed
			aggregate.PerToken += c.PerToken
			aggregate.PerSlot += c.PerSlot
			aggregate.ResidualMiB = math.Hypot(aggregate.ResidualMiB, c.ResidualMiB)
			if aggregate.Count == 0 {
				aggregate.Count = c.Count
			} else {
				aggregate.Count = min(aggregate.Count, c.Count)
			}
		}
		if !known {
			continue
		}
		sourceOverhead := 0.0
		for _, o := range v.Loads {
			if o.Outcome == "loaded" && !o.MemoryIncomplete {
				one := 0.0
				for _, b := range o.Buffers {
					one += b.Compute + b.Output
				}
				sourceOverhead += one
			}
		}
		if len(v.Loads) > 0 {
			sourceOverhead /= float64(len(v.Loads))
		}
		aggregate.Fixed = math.Max(0, aggregate.Fixed-sourceOverhead)
		sourceCapacity := 0.0
		for _, n := range nodes {
			for _, c := range n.Cards {
				for _, id := range v.Cards {
					if c.ID == id {
						sourceCapacity += c.TotalMiB
					}
				}
			}
		}
		for _, n := range nodes {
			var visit func(int, []Card)
			visit = func(i int, group []Card) {
				if !deadline.IsZero() && time.Now().After(deadline) {
					return
				}
				if i < len(n.Cards) {
					visit(i+1, group)
					if !n.Cards[i].Blocked && n.Cards[i].TotalMiB > 0 {
						visit(i+1, append(append([]Card(nil), group...), n.Cards[i]))
					}
					return
				}
				if len(group) == 0 {
					return
				}
				ids := []string{}
				capacity := 0.0
				for _, c := range group {
					ids = append(ids, c.ID)
					capacity += capability.FreedCapacity(c.CapacityMiB(), c.FixedOverhead)
				}
				key := v.Model + "/" + v.Config.FlagKey() + "/" + capability.CardKey(ids)
				if seen[key] || capacity <= 0 {
					return
				}
				copy := v
				copy.Cards = ids
				copy.Transferred = true
				copy.Loads = nil
				copy.SpeedCurve = nil
				copy.CombinedCurve = nil
				copy.Targets = nil
				copy.Config.Devices = nil
				copy.Config.TensorSplit = ""
				copy.Fit = capability.Model{Devices: map[string]capability.Coefficients{}}
				for _, c := range group {
					share := capability.FreedCapacity(c.CapacityMiB(), c.FixedOverhead) / capacity
					b := aggregate
					b.Fixed = aggregate.Fixed*share + c.FixedOverhead.Mean
					b.PerToken *= share
					b.PerSlot *= share
					b.ResidualMiB *= share
					b.Method = "transferred-structural"
					copy.Fit.Devices[c.ID] = b
				}
				// Independent per-card bandwidth takes precedence. If absent, scale the
				// donor by measured group capacity and retain unidentified transfer scatter.
				dest, source := bandwidthDistribution(ids, views), bandwidthDistribution(v.Cards, views)
				d, pr := transfer(speedDistribution(v, false), dest, source), transfer(speedDistribution(v, true), dest, source)
				if d.Mean <= 0 && sourceCapacity > 0 {
					d = speedDistribution(v, false).Scale(capacity / sourceCapacity)
					pr = speedDistribution(v, true).Scale(capacity / sourceCapacity)
					d.Spread = math.Hypot(d.Spread, d.Mean)
					pr.Spread = math.Hypot(pr.Spread, pr.Mean)
				}
				if d.Mean <= 0 {
					return
				}
				copy.SpeedCurve = []capability.SpeedPoint{{Concurrency: 1, DecodeTPS: d.Mean, PromptTPS: pr.Mean, Count: d.Count, Decode: d, Prompt: pr}}
				out = append(out, copy)
				seen[key] = true
			}
			visit(0, nil)
		}
	}
	return out
}
