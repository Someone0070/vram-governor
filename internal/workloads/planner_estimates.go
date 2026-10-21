package workloads

import (
	"math"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
)

func (m *Manager) plannerEstimates(p planner.Placement, views []planner.CapabilityView, records []capability.Record, tier string) planner.Placement {
	p = planner.ResolveEstimates(p, views, tier)
	var speeds []capability.SpeedObservation
	for _, r := range records {
		if r.Speed != nil && r.Speed.Model == p.Model && r.Speed.TargetID == p.ID {
			speeds = append(speeds, *r.Speed)
		}
	}
	for _, point := range capability.SpeedCurve(speeds) {
		if point.Concurrency == 1 {
			if point.Decode.Count > 0 {
				p.Decode, p.DecodeTPS, p.DecodeEvidence = point.Decode, point.Decode.Mean, 1
			}
			if point.Prompt.Count > 0 {
				p.Prompt, p.PromptTPS, p.PromptEvidence = point.Prompt, point.Prompt.Mean, 1
			}
		}
	}
	if p.Rates == nil {
		p.Rates = map[int]planner.RateDistribution{}
	}
	curve := planner.CombinedCurve(speeds)
	// Live sufficient statistics are available before the durable record is read.
	// Count and scatter replace the former trusted/stale sample gates.
	m.parkWatch.mu.Lock()
	for n, stat := range m.parkWatch.curves[p.ID] {
		if stat != nil && stat.model == p.Model && stat.count > 0 {
			d := capability.Distribution{Mean: stat.mean, Spread: math.Sqrt(stat.variance), Count: stat.count}
			curve = append(curve, capability.SpeedPoint{Concurrency: n, DecodeTPS: stat.mean, Count: stat.count, Decode: d})
		}
	}
	m.parkWatch.mu.Unlock()
	for _, point := range curve {
		p.CurveEvidence = 1
		rate := p.Rates[point.Concurrency]
		rate.Decode = point.Decode
		p.Rates[point.Concurrency] = rate
		if point.Concurrency == 1 {
			p.Decode, p.DecodeTPS, p.DecodeEvidence = point.Decode, point.DecodeTPS, 1
		}
		found := false
		for i := range p.Curve {
			if p.Curve[i].Concurrency == point.Concurrency {
				p.Curve[i].DecodeTPS = point.DecodeTPS
				found = true
			}
		}
		if !found {
			p.Curve = append(p.Curve, planner.Speed{Concurrency: point.Concurrency, DecodeTPS: point.DecodeTPS})
		}
	}
	if len(curve) > 0 {
		p.Exploration = false
	}
	return p
}
