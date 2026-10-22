package workloads

import (
	"math"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
)

func (m *Manager) plannerEstimates(p planner.Placement, views []planner.CapabilityView, records []capability.Record, tier string) planner.Placement {
	p = planner.ResolveEstimates(p, views, tier)
	// Historical speed records can outlive a slot/config change. Enforce the
	// current placement's advertised bound before records enter its curve.
	if p.Slots > 0 {
		for n := range p.Rates {
			if n > p.Slots {
				delete(p.Rates, n)
			}
		}
		curve := p.Curve[:0]
		for _, point := range p.Curve {
			if point.Concurrency > 0 && point.Concurrency <= p.Slots {
				curve = append(curve, point)
			}
		}
		p.Curve = curve
	}
	p = measuredPlacementMemory(p, records)
	t := m.targetByID(p.ID)
	if t.StandaloneVRAMVerified && len(p.Cards) > 0 && len(p.VRAMMiB) == 0 {
		p.VRAMMiB = map[string]float64{}
		for _, card := range p.Cards {
			p.VRAMMiB[card] = float64(t.StandaloneVRAMMB) / float64(len(p.Cards))
		}
		p.MemoryEvidence = t.StandaloneVRAMSource
	}
	p = measuredPlannerLoad(p, records, m.planner.transitions)
	var speeds []capability.SpeedObservation
	for _, r := range records {
		if r.Speed != nil && r.Speed.Model == p.Model && r.Speed.TargetID == p.ID {
			speeds = append(speeds, *r.Speed)
		}
	}
	points := capability.SpeedCurve(speeds)
	if p.Rates == nil {
		p.Rates = map[int]planner.RateDistribution{}
	}
	for _, point := range points {
		if p.Slots > 0 && point.Concurrency > p.Slots {
			continue
		}
		// Finished-request rates are per job at the observed concurrency.
		// Planner Rates and Curve are aggregate; preserve every measured point.
		n := float64(point.Concurrency)
		p.Rates[point.Concurrency] = planner.RateDistribution{Decode: point.Decode.Scale(n), Prompt: point.Prompt.Scale(n)}
		found := false
		for i := range p.Curve {
			if p.Curve[i].Concurrency == point.Concurrency {
				p.Curve[i] = planner.Speed{Concurrency: point.Concurrency, DecodeTPS: point.DecodeTPS * n, PromptTPS: point.PromptTPS * n}
				found = true
			}
		}
		if !found {
			p.Curve = append(p.Curve, planner.Speed{Concurrency: point.Concurrency, DecodeTPS: point.DecodeTPS * n, PromptTPS: point.PromptTPS * n})
		}
		p.CurveEvidence = 1
		if point.Concurrency == 1 || p.DecodeTPS <= 0 {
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
		if p.Slots > 0 && point.Concurrency > p.Slots {
			continue
		}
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
	if len(curve) > 0 || len(points) > 0 {
		p.Exploration = false
	}
	p.SpeedUnknown = p.DecodeTPS <= 0 || p.PromptTPS <= 0
	return p
}

// Target/card/tier mismatches do not erase actual node-measured load times.
// Transitions provide a median fallback only when the model has no capability
// load measurement on any target. Unknown still stays unknown without evidence.
func measuredPlannerLoad(p planner.Placement, records []capability.Record, transitions []*domain.ResidencyTransition) planner.Placement {
	if p.LoadSeconds > 0 && !strings.HasPrefix(p.LoadEvidence, "unknown") {
		return p
	}
	var samples []float64
	for _, r := range records {
		if o := r.Load; o != nil && o.Model == p.Model && o.Outcome == "loaded" && o.WallSeconds > 0 {
			samples = append(samples, o.WallSeconds)
		}
	}
	evidence := "same-model-measured-load"
	if len(samples) == 0 {
		evidence = "residency-transition-median"
		for _, tr := range transitions {
			if tr.Model == p.Model && tr.Status == domain.ResidencyTransitionSucceeded && tr.ToTier == domain.ResidencyHotVRAM && tr.FromTier != domain.ResidencyHotVRAM && tr.StartedAt != nil && tr.FinishedAt != nil {
				if seconds := tr.FinishedAt.Sub(*tr.StartedAt).Seconds(); seconds > 0 {
					samples = append(samples, seconds)
				}
			}
		}
	}
	if len(samples) == 0 {
		return p
	}
	sort.Float64s(samples)
	n := len(samples)
	seconds := samples[n/2]
	if n%2 == 0 {
		seconds = (samples[n/2-1] + seconds) / 2
	}
	d := capability.Measure(samples)
	d.Spread = math.Sqrt(d.PredictiveVariance() + math.Pow(d.Mean-seconds, 2))
	d.Mean = seconds
	p.Load, p.LoadSeconds, p.LoadEvidence = d, seconds, evidence
	return p
}

// Add timing-only donor views for models without capability load evidence.
// These carry no speed/memory fit and cannot invent placement candidates.
func plannerLoadViews(views []planner.CapabilityView, records []capability.Record, transitions []*domain.ResidencyTransition, jobs []planner.Job) []planner.CapabilityView {
	out := append([]planner.CapabilityView(nil), views...)
	seen := map[string]bool{}
	for _, j := range jobs {
		if seen[j.Model] {
			continue
		}
		seen[j.Model] = true
		p := measuredPlannerLoad(planner.Placement{Model: j.Model, LoadSeconds: -1, LoadEvidence: "unknown"}, records, transitions)
		if p.LoadSeconds > 0 {
			out = append(out, planner.CapabilityView{Model: j.Model, LoadTime: map[string]float64{"disk": p.LoadSeconds, "ram": p.LoadSeconds}})
		}
	}
	return out
}

// Attribute exact successful loads to target placements as well as generated
// instances. This permits telemetry to distinguish reclaimable model buffers
// from idle processes sharing their cards.
func measuredPlacementMemory(p planner.Placement, records []capability.Record) planner.Placement {
	var newest time.Time
	for _, r := range records {
		o := r.Load
		if o == nil || o.TargetID != p.ID || o.Model != p.Model || o.Outcome != "loaded" || o.MemoryIncomplete || !cardsEqual(o.Cards, p.Cards) || r.At.Before(newest) {
			continue
		}
		memory := map[string]float64{}
		for device, b := range o.Buffers {
			id := device
			if mapped := o.DeviceAccelerators[device]; mapped != "" {
				id = mapped
			}
			if containsString(p.Cards, id) {
				memory[id] += b.Total()
			}
		}
		if len(memory) > 0 {
			p.VRAMMiB = memory
			p.MemoryEvidence = "measured-target-load"
			newest = r.At
		}
	}
	return p
}
