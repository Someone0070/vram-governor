package planner

import (
	"math"
	"vram-governor/internal/capability"
)

func pointDistribution(p capability.SpeedPoint, prompt bool) capability.Distribution {
	d, value := p.Decode, p.DecodeTPS
	if prompt {
		d, value = p.Prompt, p.PromptTPS
	}
	if d.Count == 0 {
		d = capability.Distribution{Mean: value, Count: p.Count}
	}
	return d
}
func speedDistribution(v CapabilityView, prompt bool) capability.Distribution {
	var ds []capability.Distribution
	for _, sp := range v.SpeedCurve {
		if sp.Concurrency == 1 {
			ds = append(ds, pointDistribution(sp, prompt))
		}
	}
	if len(ds) == 0 {
		for _, sp := range v.CombinedCurve {
			if sp.Concurrency == 1 {
				ds = append(ds, pointDistribution(sp, prompt))
			}
		}
	}
	d := capability.Pool(ds...)
	if d.Mean <= 0 {
		d.Mean = viewSpeed(v, prompt)
	}
	return d
}
func bandwidthDistribution(cards []string, views []CapabilityView) capability.Distribution {
	var ds []capability.Distribution
	for _, v := range views {
		if capability.CardKey(cards) == capability.CardKey(v.Cards) && weightBytes(v) > 0 {
			ds = append(ds, speedDistribution(v, false).Scale(weightBytes(v)))
		}
	}
	if d := capability.Pool(ds...); d.Mean > 0 {
		return d
	}
	var out capability.Distribution
	for _, card := range cards {
		var one []capability.Distribution
		for _, v := range views {
			if len(v.Cards) == 1 && v.Cards[0] == card && weightBytes(v) > 0 {
				one = append(one, speedDistribution(v, false).Scale(weightBytes(v)))
			}
		}
		d := capability.Pool(one...)
		if d.Mean <= 0 {
			return capability.Distribution{}
		}
		out.Mean += d.Mean
		out.Spread = math.Hypot(out.Spread, d.Spread)
		if out.Count == 0 {
			out.Count = d.Count
		} else {
			out.Count = min(out.Count, d.Count)
		}
	}
	return out
}

// Transfer preserves donor sample counts and propagates uncertainty in both
// numerator and denominator of measured bandwidth scaling (delta method).
func transfer(d, dest, source capability.Distribution) capability.Distribution {
	if d.Mean <= 0 || dest.Mean <= 0 || source.Mean <= 0 {
		return capability.Distribution{}
	}
	out := d.Scale(dest.Mean / source.Mean)
	variance := d.PredictiveVariance()/(d.Mean*d.Mean) + dest.PredictiveVariance()/(dest.Mean*dest.Mean) + source.PredictiveVariance()/(source.Mean*source.Mean)
	out.Spread = out.Mean * math.Sqrt(variance)
	if dest.Count > 0 {
		out.Count = min(out.Count, dest.Count)
	}
	if source.Count > 0 {
		out.Count = min(out.Count, source.Count)
	}
	return out
}

func AttachDistributions(p Placement, views []CapabilityView, tier string) Placement {
	resolve := func(prompt bool, existing capability.Distribution, scalar float64) capability.Distribution {
		if existing.Count > 0 {
			return existing
		}
		var exact []capability.Distribution
		for _, v := range views {
			if v.Model == p.Model && capability.CardKey(v.Cards) == capability.CardKey(p.Cards) {
				exact = append(exact, speedDistribution(v, prompt))
			}
		}
		if d := capability.Pool(exact...); d.Mean > 0 {
			return d
		}
		// Older exported capability curves have scalar measurements but no sample
		// statistics. Preserve their replay values without inventing sample counts.
		for _, v := range views {
			if v.Model == p.Model && capability.CardKey(v.Cards) == capability.CardKey(p.Cards) && viewSpeed(v, prompt) > 0 {
				return capability.Distribution{Mean: scalar}
			}
		}
		dest := bandwidthDistribution(p.Cards, views)
		var donors []capability.Distribution
		for _, v := range views {
			if v.Model == p.Model {
				if d := transfer(speedDistribution(v, prompt), dest, bandwidthDistribution(v.Cards, views)); d.Mean > 0 {
					donors = append(donors, d)
				}
			}
		}
		if d := capability.Pool(donors...); d.Mean > 0 {
			return d
		}
		return capability.Distribution{Mean: scalar, Spread: scalar}
	}
	p.Decode = resolve(false, p.Decode, p.DecodeTPS)
	p.Prompt = resolve(true, p.Prompt, p.PromptTPS)
	if p.Decode.Mean > 0 {
		p.DecodeTPS = p.Decode.Mean
	}
	if p.Prompt.Mean > 0 {
		p.PromptTPS = p.Prompt.Mean
	}
	if p.Rates == nil {
		p.Rates = map[int]RateDistribution{}
	}
	var loads, donors []capability.Distribution
	for _, v := range views {
		var samples []float64
		for _, o := range v.Loads {
			if o.Outcome == "loaded" && o.Tier == tier && o.WallSeconds > 0 {
				samples = append(samples, o.WallSeconds)
			}
		}
		d := capability.Measure(samples)
		if len(samples) == 0 {
			d.Mean = v.LoadTime[tier]
		}
		if d.Mean > 0 {
			if v.Model == p.Model && capability.CardKey(v.Cards) == capability.CardKey(p.Cards) {
				loads = append(loads, d)
			}
			for _, identity := range views {
				if identity.Model == p.Model && weightBytes(identity) > 0 && weightBytes(v) > 0 {
					donors = append(donors, d.Scale(weightBytes(identity)/weightBytes(v)))
					break
				}
			}
		}
		if v.Model != p.Model || capability.CardKey(v.Cards) != capability.CardKey(p.Cards) {
			continue
		}
		for _, sp := range v.SpeedCurve {
			r := p.Rates[sp.Concurrency]
			r.Decode = capability.Pool(r.Decode, pointDistribution(sp, false).Scale(float64(sp.Concurrency)))
			r.Prompt = capability.Pool(r.Prompt, pointDistribution(sp, true).Scale(float64(sp.Concurrency)))
			p.Rates[sp.Concurrency] = r
		}
		for _, sp := range v.CombinedCurve {
			r := p.Rates[sp.Concurrency]
			r.Decode = pointDistribution(sp, false)
			p.Rates[sp.Concurrency] = r
		}
	}
	if p.Load.Count == 0 {
		p.Load = capability.Pool(loads...)
		if p.Load.Count == 0 {
			p.Load = capability.Pool(donors...)
		}
	}
	p.Exploration = p.DecodeEvidence == 4
	for _, v := range views {
		if v.Model == p.Model && capability.CardKey(v.Cards) == capability.CardKey(p.Cards) && len(v.CombinedCurve) > 0 {
			p.Exploration = false
		}
	}
	return p
}
