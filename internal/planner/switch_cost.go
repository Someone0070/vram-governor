package planner

import (
	"math"
	"vram-governor/internal/capability"
)

// SwitchCosts uses observed phase timings whenever available. An unobserved
// phase has the model loading-time scale as an explicitly uncertain structural
// prior: maximum entropy on positive durations at that measured scale. Its
// count remains zero, so it cannot be mistaken for phase observations. Unknown
// loading scale leaves the switch unknown rather than making it free.
func SwitchCosts(p Placement, unloads, parks []float64) Placement {
	prior := capability.Distribution{Mean: p.LoadSeconds, Spread: p.LoadSeconds}
	if p.Load.Mean > 0 {
		prior.Mean = p.Load.Mean
		prior.Spread = math.Hypot(p.Load.Spread, p.Load.Mean)
	}
	if prior.Mean <= 0 {
		prior = capability.Distribution{Mean: -1}
	}
	p.Unload = capability.Measure(unloads)
	if p.Unload.Count == 0 {
		p.Unload = prior
	}
	p.UnloadSeconds = p.Unload.Mean
	p.Park = capability.Measure(parks)
	if p.Park.Count == 0 {
		p.Park = prior
	}
	p.ParkSeconds = p.Park.Mean
	p.Resume = p.Park
	p.ResumeSeconds = p.Resume.Mean
	return p
}
