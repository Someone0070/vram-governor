package planner

import (
	"math"
	"runtime"
	"time"
)

// ImprovementCurve is a scalar summary, never a retained plan or snapshot.
// Recent is the last completed pass; it is replaced rather than accumulated.
// Gain is objective seconds saved. Work is measured in evaluations, wall
// seconds and live heap growth, including snapshot/scoring overhead.
type ImprovementCurve struct {
	Evaluations, SinceGain uint64
	Gain, Seconds          float64
	Bytes                  uint64
}

func (c ImprovementCurve) worthwhile(recent ImprovementCurve, nextSeconds float64, nextBytes uint64) bool {
	if c.Evaluations == 0 {
		return true
	} // one evaluation measures the local curve
	n := float64(c.Evaluations)
	gain := c.Gain
	evidence := n
	// The last pass contributes one measured per-evaluation observation. Its
	// influence falls as this pass collects evidence; there is no history buffer.
	if recent.Evaluations > 0 {
		gain += recent.Gain / float64(recent.Evaluations)
		evidence++
	}
	// Between improvements the predicted slope falls with the observed distance
	// to the last improvement (the discrete derivative of a saturating curve).
	predicted := gain / evidence / float64(c.SinceGain+1)
	cost := math.Max(nextSeconds, c.Seconds/n)
	if recent.Evaluations > 0 {
		// One recent-pass observation, with the same evidence weight as its gain.
		cost = math.Max(cost, (c.Seconds+recent.Seconds/float64(recent.Evaluations))/evidence)
	}
	// Live memory consumes the observed seconds per byte as well as evaluation
	// time. Taking the larger cost avoids counting the same work twice.
	if c.Bytes > 0 {
		cost = math.Max(cost, float64(nextBytes)*c.Seconds/float64(c.Bytes))
	}
	return predicted > cost
}

func (b *PassBudget) ObserveImprovement(gain float64) {
	if b == nil {
		return
	}
	b.curve.Evaluations++
	b.curve.SinceGain++
	if gain > 0 && !math.IsInf(gain, 0) && !math.IsNaN(gain) {
		b.curve.Gain += gain
		b.curve.SinceGain = 0
	}
	b.curve.Seconds = timeSinceSeconds(b)
	b.curve.Bytes = b.allocated()
	if !b.stopped && !b.curve.worthwhile(b.recent, b.maxUnitTime.Seconds(), b.maxUnitBytes) {
		b.reason = "marginal value"
		b.stopped = true
	}
}
func (b *PassBudget) UseRecentCurve(c ImprovementCurve) {
	if b != nil {
		b.recent = c
	}
}
func (b *PassBudget) Curve() ImprovementCurve {
	if b == nil {
		return ImprovementCurve{}
	}
	curve := b.curve
	curve.Seconds = timeSinceSeconds(b)
	curve.Bytes = b.allocated()
	return curve
}

func timeSinceSeconds(b *PassBudget) float64 { return time.Since(b.started).Seconds() }
func (b *PassBudget) allocated() uint64 {
	var s runtime.MemStats
	runtime.ReadMemStats(&s)
	return subtract(s.HeapAlloc, b.allocationStart)
}
