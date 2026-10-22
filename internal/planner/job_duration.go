package planner

// JobDuration uses per-request phase rates at the planned stream concurrency.
// Rate stores aggregate throughput; dividing it by n gives a job service rate.
func JobDuration(p Placement, promptTokens, completionTokens float64, n int) (float64, bool) {
	if n < 1 {
		return 0, false
	}
	seconds := 0.0
	for _, phase := range []struct {
		tokens float64
		prompt bool
	}{{promptTokens, true}, {completionTokens, false}} {
		if phase.tokens <= 0 {
			continue
		}
		rate := Rate(p, n, phase.prompt) / float64(n)
		if !positive(rate) {
			return 0, false
		}
		seconds += phase.tokens / rate
	}
	return seconds, true
}
