package capability

import "math"

// Distribution stores sufficient statistics. Spread is sample standard deviation.
type Distribution struct {
	Mean   float64 `json:"mean"`
	Spread float64 `json:"spread"`
	Count  int     `json:"count"`
}

func Measure(values []float64) Distribution {
	var d Distribution
	var m2 float64
	for _, x := range values {
		if math.IsNaN(x) || math.IsInf(x, 0) || x < 0 {
			continue
		}
		d.Count++
		delta := x - d.Mean
		d.Mean += delta / float64(d.Count)
		m2 += delta * (x - d.Mean)
	}
	if d.Count > 1 {
		d.Spread = math.Sqrt(math.Max(0, m2/float64(d.Count-1)))
	}
	return d
}

// PredictiveVariance includes sample scatter and uncertainty of the mean.
// A singleton has unidentified scatter: the maximum-entropy positive law with
// its measured mean is exponential, with variance equal to mean squared.
func (d Distribution) PredictiveVariance() float64 {
	if d.Count <= 0 {
		return d.Spread * d.Spread
	}
	variance := d.Spread * d.Spread
	if d.Count == 1 {
		variance += d.Mean * d.Mean
	}
	return variance * (1 + 1/float64(d.Count))
}
func (d Distribution) Scale(f float64) Distribution {
	d.Mean *= f
	d.Spread *= math.Abs(f)
	return d
}

// InverseMean is E[1/X] under a positive lognormal moment match.
func (d Distribution) InverseMean() float64 {
	if d.Mean <= 0 {
		return math.Inf(1)
	}
	return (1 + d.PredictiveVariance()/(d.Mean*d.Mean)) / d.Mean
}

// Pool combines sample groups without treating group means as observations.
func Pool(ds ...Distribution) Distribution {
	var out Distribution
	var m2 float64
	for _, d := range ds {
		if d.Count <= 0 {
			continue
		}
		count := out.Count + d.Count
		delta := d.Mean - out.Mean
		m2 += d.Spread*d.Spread*float64(max(0, d.Count-1)) + delta*delta*float64(out.Count*d.Count)/float64(count)
		out.Mean += delta * float64(d.Count) / float64(count)
		out.Count = count
	}
	if out.Count > 1 {
		out.Spread = math.Sqrt(math.Max(0, m2/float64(out.Count-1)))
	}
	return out
}
