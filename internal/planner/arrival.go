package planner

import (
	"math"
	"sort"
	"time"
	"vram-governor/internal/capability"
)

// ArrivalRate uses a Poisson exposure with decay half-life equal to the
// measured median interarrival gap. No fixed history window or queue horizon.
func ArrivalRate(now time.Time, arrivals []time.Time) capability.Distribution {
	times := append([]time.Time(nil), arrivals...)
	sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
	var valid []time.Time
	for _, t := range times {
		if !t.After(now) {
			valid = append(valid, t)
		}
	}
	if len(valid) == 0 {
		return capability.Distribution{}
	}
	window := now.Sub(valid[0]).Seconds()
	if window <= 0 {
		return capability.Distribution{Count: len(valid)}
	}
	var gaps []float64
	for i := 1; i < len(valid); i++ {
		if gap := valid[i].Sub(valid[i-1]).Seconds(); gap > 0 {
			gaps = append(gaps, gap)
		}
	}
	halfLife := median(gaps)
	if halfLife <= 0 {
		halfLife = window
	}
	tau := halfLife / math.Ln2
	exposure := tau * -math.Expm1(-window/tau)
	weight, squared := 0.0, 0.0
	for _, t := range valid {
		w := math.Exp(-now.Sub(t).Seconds() / tau)
		weight += w
		squared += w * w
	}
	return capability.Distribution{Mean: weight / exposure, Spread: math.Sqrt(squared) / exposure, Count: len(valid)}
}
