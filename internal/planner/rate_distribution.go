package planner

import (
	"math"
	"vram-governor/internal/capability"
)

// RateEstimate interpolates aggregate measurements. Outside their measured
// range throughput stays at the nearest observation; it never invents linear
// batching gains. An untried group starts with its transferred single stream.
func RateEstimate(p Placement, n int, prompt bool) capability.Distribution {
	selectRate := func(r RateDistribution) capability.Distribution {
		if prompt {
			return r.Prompt
		}
		return r.Decode
	}
	base := p.Decode
	if prompt {
		base = p.Prompt
	}
	lo, hi := 0, 0
	var lower, upper capability.Distribution
	for k, r := range p.Rates {
		d := selectRate(r)
		if d.Mean <= 0 {
			continue
		}
		if k == n {
			return d
		}
		if k < n && k > lo {
			lo, lower = k, d
		}
		if k > n && (hi == 0 || k < hi) {
			hi, upper = k, d
		}
	}
	if lo == 0 && base.Mean > 0 {
		lo, lower = 1, base
	}
	if hi == 0 {
		return lower
	}
	if lo == 0 {
		return upper
	}
	f := float64(n-lo) / float64(hi-lo)
	return capability.Distribution{Mean: lower.Mean + (upper.Mean-lower.Mean)*f, Spread: math.Hypot((1-f)*lower.Spread, f*upper.Spread), Count: min(lower.Count, upper.Count)}
}
