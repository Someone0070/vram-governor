package planner

import (
	"math"
	"sort"
	"vram-governor/internal/capability"
)

// Evidence levels are ordered: exact learned, card-set capability, advertised,
// measured bandwidth transfer. Zero explicitly means unknown.
func positive(v float64) bool { return v > 0 && !math.IsNaN(v) && !math.IsInf(v, 0) }
func weightBytes(v CapabilityView) float64 {
	n := float64(v.Identity.GGUF.Size)
	if v.Identity.MMProj != nil {
		n += float64(v.Identity.MMProj.Size)
	}
	return n
}
func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	sort.Float64s(v)
	n := len(v)
	if n%2 == 1 {
		return v[n/2]
	}
	return (v[n/2-1] + v[n/2]) / 2
}
func viewSpeed(v CapabilityView, prompt bool) float64 {
	var values []float64
	for _, s := range v.SpeedCurve {
		if s.Concurrency == 1 {
			n := s.DecodeTPS
			if prompt {
				n = s.PromptTPS
			}
			if positive(n) {
				values = append(values, n)
			}
		}
	}
	if len(values) == 0 {
		for _, s := range v.CombinedCurve {
			if s.Concurrency == 1 {
				n := s.DecodeTPS
				if prompt {
					n = s.PromptTPS
				}
				if positive(n) {
					values = append(values, n)
				}
			}
		}
	}
	if len(values) == 0 {
		// Batch-only measurements still provide per-request service rates.
		// Preserve the measured aggregate separately in Rates.
		for _, sp := range v.SpeedCurve {
			n := sp.DecodeTPS
			if prompt {
				n = sp.PromptTPS
			}
			if positive(n) {
				values = append(values, n)
			}
		}
		if len(values) == 0 {
			for _, sp := range v.CombinedCurve {
				n := sp.DecodeTPS
				if prompt {
					n = sp.PromptTPS
				}
				if positive(n) && sp.Concurrency > 0 {
					values = append(values, n/float64(sp.Concurrency))
				}
			}
		}
	}
	return median(values)
}

// bandwidth uses independent single-card observations of any model. Splitting
// aggregate observations evenly would invent per-card measurements.
func bandwidth(cards []string, views []CapabilityView) float64 {
	var aggregate []float64
	for _, v := range views {
		if len(cards) > 0 && capability.CardKey(v.Cards) == capability.CardKey(cards) && weightBytes(v) > 0 {
			if d := viewSpeed(v, false); positive(d) {
				aggregate = append(aggregate, d*weightBytes(v))
			}
		}
	}
	if b := median(aggregate); positive(b) {
		return b
	}
	total := 0.0
	for _, card := range cards {
		var samples []float64
		for _, v := range views {
			if len(v.Cards) == 1 && v.Cards[0] == card && weightBytes(v) > 0 {
				if d := viewSpeed(v, false); positive(d) {
					samples = append(samples, d*weightBytes(v))
				}
			}
		}
		b := median(samples)
		if !positive(b) {
			return 0
		}
		total += b
	}
	return total
}

// ResolveEstimates fills each phase independently, retaining its provenance.
// Missing load estimates are -1 seconds, never a free model switch.
func ResolveEstimates(p Placement, views []CapabilityView, tier string) Placement {
	resolve := func(prompt bool, advertised float64, level int) (float64, int) {
		if level == 1 && positive(advertised) {
			return advertised, 1
		}
		var exact []float64
		for _, v := range views {
			if v.Model == p.Model && capability.CardKey(v.Cards) == capability.CardKey(p.Cards) {
				if n := viewSpeed(v, prompt); positive(n) {
					exact = append(exact, n)
				}
			}
		}
		if n := median(exact); positive(n) {
			return n, 2
		}
		if positive(advertised) {
			if level >= 2 && level <= 4 {
				return advertised, level
			}
			return advertised, 3
		}
		dest := bandwidth(p.Cards, views)
		if !positive(dest) {
			return 0, 0
		}
		var estimates []float64
		for _, v := range views {
			if v.Model == p.Model && capability.CardKey(v.Cards) != capability.CardKey(p.Cards) {
				speed := viewSpeed(v, prompt)
				source := bandwidth(v.Cards, views)
				if positive(speed) && positive(source) {
					estimates = append(estimates, speed*dest/source)
				}
			}
		}
		if n := median(estimates); positive(n) {
			return n, 4
		}
		return 0, 0
	}
	p.DecodeTPS, p.DecodeEvidence = resolve(false, p.DecodeTPS, p.DecodeEvidence)
	p.PromptTPS, p.PromptEvidence = resolve(true, p.PromptTPS, p.PromptEvidence)
	// A capability curve is valid only on its measured card set. Do not copy a
	// source curve when transferring single-stream speed across cards.
	if len(p.Curve) == 0 && p.DecodeEvidence == 2 {
		for _, v := range views {
			if v.Model != p.Model || capability.CardKey(v.Cards) != capability.CardKey(p.Cards) {
				continue
			}
			p.CurveEvidence = 2
			for _, s := range v.SpeedCurve {
				p.Curve = append(p.Curve, Speed{s.Concurrency, s.DecodeTPS * float64(s.Concurrency), s.PromptTPS * float64(s.Concurrency)})
			}
			for _, s := range v.CombinedCurve {
				for i := range p.Curve {
					if p.Curve[i].Concurrency == s.Concurrency {
						p.Curve[i].DecodeTPS = s.DecodeTPS
					}
				}
			}
			break
		}
	}
	p = AttachDistributions(p, views, tier)
	p.SpeedUnknown = !positive(p.DecodeTPS) || !positive(p.PromptTPS)
	p.LoadSeconds, p.LoadEvidence = LoadEstimate(p.Model, p.Cards, views, tier)
	if p.LoadEvidence == "same-model-measured-load" {
		var samples []float64
		for _, v := range views {
			if v.Model != p.Model {
				continue
			}
			for _, o := range v.Loads {
				if o.Outcome == "loaded" && positive(o.WallSeconds) {
					samples = append(samples, o.WallSeconds)
				}
			}
		}
		p.Load = capability.Measure(samples)
		// Use the measured median for transferred tiers, retaining scatter and
		// sample count rather than an unrelated model's donor distribution.
		p.Load.Spread = math.Hypot(p.Load.Spread, p.Load.Mean-p.LoadSeconds)
		p.Load.Mean = p.LoadSeconds
	}
	if p.Load.Count > 0 {
		p.LoadSeconds = p.Load.Mean
	}
	return p
}

func LoadEstimate(model string, cards []string, views []CapabilityView, tier string) (float64, string) {
	var exact, same, all, modelLoads []float64
	bytes := 0.0
	for _, v := range views {
		if v.Model == model && weightBytes(v) > 0 {
			if bytes == 0 || capability.CardKey(cards) == capability.CardKey(v.Cards) {
				bytes = weightBytes(v)
			}
			if capability.CardKey(cards) == capability.CardKey(v.Cards) {
				break
			}
		}
	}
	for _, v := range views {
		if v.Model == model {
			for _, o := range v.Loads {
				if o.Outcome == "loaded" && positive(o.WallSeconds) {
					modelLoads = append(modelLoads, o.WallSeconds)
				}
			}
			if len(v.Loads) == 0 {
				for _, seconds := range v.LoadTime {
					if positive(seconds) {
						modelLoads = append(modelLoads, seconds)
					}
				}
			}
		}
		seconds := v.LoadTime[tier]
		var samples []float64
		for _, o := range v.Loads {
			if o.Outcome == "loaded" && o.Tier == tier && positive(o.WallSeconds) {
				samples = append(samples, o.WallSeconds)
			}
		}
		if len(samples) > 0 {
			seconds = median(samples)
		}
		if !positive(seconds) {
			continue
		}
		if v.Model == model && capability.CardKey(cards) == capability.CardKey(v.Cards) {
			exact = append(exact, seconds)
		}
		if v.Model == model {
			if bytes > 0 && weightBytes(v) > 0 {
				same = append(same, seconds*bytes/weightBytes(v))
			} else {
				same = append(same, seconds)
			}
		}
		size := weightBytes(v)
		if size > 0 && bytes > 0 {
			scaled := seconds * bytes / size
			all = append(all, scaled)
			if v.Model == model {
				same = append(same, scaled)
			}
		}
	}
	if n := median(exact); positive(n) {
		return n, "capability:" + tier
	}
	if n := median(same); positive(n) {
		return n, "same-model-bytes:" + tier
	}
	if n := median(all); positive(n) {
		return n, "tier-median-per-GB:" + tier
	}
	if n := median(modelLoads); positive(n) {
		return n, "same-model-measured-load"
	}
	return -1, "unknown:" + tier
}
