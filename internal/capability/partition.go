package capability

import "math"

// FreedCapacity ignores transient occupancy of the model being replaced.
func FreedCapacity(total float64, overhead Distribution) float64 {
	return math.Max(0, total-overhead.Mean)
}

// TensorAllocation minimizes the longest per-card weight service time by
// water filling measured speeds, subject to freed capacity minus queue KV.
// With no speed observations, capacity shares are the measured feasible split.
func TensorAllocation(cards []string, total map[string]float64, overhead, speed map[string]Distribution, kv map[string]float64, weights float64) []float64 {
	caps := make([]float64, len(cards))
	rates := make([]float64, len(cards))
	sum := 0.0
	for i, id := range cards {
		caps[i] = math.Max(0, FreedCapacity(total[id], overhead[id])-kv[id])
		sum += caps[i]
		rates[i] = speed[id].Mean
	}
	if sum <= 0 {
		return nil
	}
	if weights <= 0 {
		weights = sum
	}
	if weights > sum {
		return nil
	}
	allSpeeds := true
	for _, r := range rates {
		allSpeeds = allSpeeds && r > 0
	}
	if !allSpeeds {
		rates = append([]float64(nil), caps...)
	}
	out := make([]float64, len(cards))
	remaining := weights
	active := make([]bool, len(cards))
	for i := range active {
		active[i] = true
	}
	for remaining > 0 {
		rate := 0.0
		for i, r := range rates {
			if active[i] {
				rate += r
			}
		}
		if rate <= 0 {
			return nil
		}
		limited := false
		for i, r := range rates {
			if active[i] && remaining*r/rate > caps[i] {
				out[i] = caps[i]
				active[i] = false
				limited = true
			}
		}
		if !limited {
			for i, r := range rates {
				if active[i] {
					out[i] = remaining * r / rate
				}
			}
			break
		}
		remaining = weights
		for i, v := range out {
			if !active[i] {
				remaining -= v
			}
		}
	}
	for _, v := range out {
		if v <= 0 {
			return nil
		}
	}
	return out
}
