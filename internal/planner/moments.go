package planner

import (
	"math"
	"vram-governor/internal/capability"
)

// maximumMoments integrates max(A,B) for independent normal moment matches.
// Folding independent replica finishes accounts for E[max] rather than max(E).
func maximumMoments(a, av, b, bv float64) (float64, float64) {
	variance := av + bv
	if variance <= 0 {
		return math.Max(a, b), 0
	}
	spread := math.Sqrt(variance)
	z := (a - b) / spread
	probability := (1 + math.Erf(z/math.Sqrt2)) / 2
	density := math.Exp(-z*z/2) / math.Sqrt(2*math.Pi)
	mean := a*probability + b*(1-probability) + spread*density
	second := (av+a*a)*probability + (bv+b*b)*(1-probability) + (a+b)*spread*density
	return mean, math.Max(0, second-mean*mean)
}

func positiveCDF(d capability.Distribution, capacity float64) float64 {
	if capacity <= 0 {
		return 0
	}
	if d.Mean <= 0 {
		return 1
	}
	variance := d.PredictiveVariance()
	if variance <= 0 {
		if d.Mean <= capacity {
			return 1
		}
		return 0
	}
	sigma2 := math.Log1p(variance / (d.Mean * d.Mean))
	mu := math.Log(d.Mean) - sigma2/2
	return (1 + math.Erf((math.Log(capacity)-mu)/math.Sqrt(sigma2)/math.Sqrt2)) / 2
}
