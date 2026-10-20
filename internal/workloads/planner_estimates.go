package workloads

import (
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
)

func (m *Manager) plannerEstimates(p planner.Placement, views []planner.CapabilityView, records []capability.Record, tier string) planner.Placement {
	m.speeds.mu.Lock()
	if e := m.speeds.byKey[learnedSpeedKey(p.ID, p.Model)]; e != nil && e.samples >= learnedSpeedMinSamples {
		p.DecodeTPS, p.PromptTPS = e.decode, e.prompt
		p.DecodeEvidence, p.PromptEvidence = 1, 1
	}
	m.speeds.mu.Unlock()
	var speeds []capability.SpeedObservation
	for _, r := range records {
		if r.Speed != nil && r.Speed.Model == p.Model && r.Speed.TargetID == p.ID {
			speeds = append(speeds, *r.Speed)
		}
	}
	// Durable exact-target learned samples also apply before a pool is advertised.
	var learned []capability.SpeedObservation
	for _, s := range speeds {
		if s.Learned && s.Concurrency == 1 {
			learned = append(learned, s)
		}
	}
	if len(learned) >= learnedSpeedMinSamples && p.DecodeEvidence != 1 {
		for _, s := range capability.SpeedCurve(learned) {
			if s.DecodeTPS > 0 {
				p.DecodeTPS, p.DecodeEvidence = s.DecodeTPS, 1
			}
			if s.PromptTPS > 0 {
				p.PromptTPS, p.PromptEvidence = s.PromptTPS, 1
			}
		}
	}
	curve := planner.CombinedCurve(speeds)
	for _, s := range curve {
		if s.Concurrency == 1 {
			p.DecodeTPS, p.DecodeEvidence = s.DecodeTPS, 1
		}
	}
	// The live curve point carries its model; target-only historical points
	// cannot serve as evidence for a different model after a runtime switch.
	m.parkWatch.mu.Lock()
	for n, s := range m.parkWatch.curves[p.ID] {
		if s.model == p.Model && s.trusted(time.Now()) {
			curve = append(curve, capability.SpeedPoint{Concurrency: n, DecodeTPS: s.mean})
			if n == 1 {
				p.DecodeTPS, p.DecodeEvidence = s.mean, 1
			}
		}
	}
	m.parkWatch.mu.Unlock()
	p = planner.ResolveEstimates(p, views, tier)
	if len(curve) > 0 {
		p.CurveEvidence = 1
	}
	for _, s := range curve {
		found := false
		for i := range p.Curve {
			if p.Curve[i].Concurrency == s.Concurrency {
				p.Curve[i].DecodeTPS = s.DecodeTPS
				found = true
			}
		}
		if !found {
			p.Curve = append(p.Curve, planner.Speed{Concurrency: s.Concurrency, DecodeTPS: s.DecodeTPS})
		}
	}
	return p
}
