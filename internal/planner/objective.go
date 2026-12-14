package planner

import (
	"math"
	"sort"
	"vram-governor/internal/capability"
)

func quantile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return 0
	}
	values = append([]float64(nil), values...)
	sort.Float64s(values)
	pos := q * float64(len(values)-1)
	i := int(pos)
	if i+1 == len(values) {
		return values[i]
	}
	return values[i] + (values[i+1]-values[i])*(pos-float64(i))
}
func latencyCost(a []Assignment, first map[string]float64) float64 {
	if len(a) == 0 {
		return 0
	}
	var completion, ttft []float64
	sum := 0.0
	for _, v := range a {
		completion = append(completion, v.Finish)
		t := first[v.JobID]
		ttft = append(ttft, t)
		sum += v.Finish + t
	}
	// Seconds of mean and p90 TTFT and completion, with equal dimensional units.
	// p90 is the requested objective percentile, not a confidence threshold.
	return sum/float64(len(a)) + quantile(completion, .9) + quantile(ttft, .9)
}

func finishObjective(s Snapshot, p Plan) Plan {
	p.Objective = s.Objective.Effective()
	var ttft, completion []float64
	for _, a := range p.Assignments {
		completion = append(completion, a.Finish)
		t := p.FirstTokens[a.JobID]
		ttft = append(ttft, t)
		p.MeanFirstToken += t
	}
	if len(ttft) > 0 {
		p.MeanFirstToken /= float64(len(ttft))
	}
	p.P90FirstToken = quantile(ttft, .9)
	p.P90Completion = quantile(completion, .9)
	p.ExpectedCost = p.Makespan
	if p.Objective == Latency {
		p.ExpectedCost = latencyCost(p.Assignments, p.FirstTokens)
	}
	variance := 0.0
	expectedMax, maxVariance := 0.0, 0.0
	for _, h := range p.Holds {
		concurrency := 1
		for _, a := range p.Assignments {
			if a.PlacementID != h.Placement.ID {
				continue
			}
			active := 0
			for _, other := range p.Assignments {
				if other.PlacementID == a.PlacementID && other.Start <= a.Start && other.Finish > a.Start {
					active++
				}
			}
			concurrency = max(concurrency, active)
		}
		d := RateEstimate(h.Placement, concurrency, false)
		pr := RateEstimate(h.Placement, concurrency, true)
		relative := 0.0
		if d.Mean > 0 {
			relative = d.PredictiveVariance() / (d.Mean * d.Mean)
		}
		if pr.Mean > 0 {
			relative += pr.PredictiveVariance() / (pr.Mean * pr.Mean)
		}
		duration := math.Max(0, h.Finish-h.Start)
		groupVariance := duration*duration*relative + h.Placement.Load.PredictiveVariance() + h.Placement.Unload.PredictiveVariance() + h.Placement.Park.PredictiveVariance() + h.Placement.Resume.PredictiveVariance()
		// Transfers on one node serialize and share throughput evidence.
		// Treat their duration uncertainty as correlated on that node.
		transferSpread := 0.0
		for _, action := range p.Actions {
			if action.Fetch != nil && action.NodeID == h.Placement.NodeID && action.Finish <= h.Start {
				transferSpread += math.Sqrt(action.Fetch.Duration.PredictiveVariance())
			}
		}
		groupVariance += transferSpread * transferSpread
		variance += groupVariance
		expectedMax, maxVariance = maximumMoments(expectedMax, maxVariance, h.Finish, groupVariance)
		// Expected recovery work prices uncertain memory fit; no fixed headroom.
		fitProbability := 1.0
		for id, memory := range h.Placement.Memory {
			capacity := 0.0
			for _, node := range s.Nodes {
				if node.ID == h.Placement.NodeID {
					for _, card := range node.Cards {
						if card.ID == id {
							capacity = card.CapacityMiB()
						}
					}
				}
			}
			fitProbability *= positiveCDF(memory, capacity)
		}
		if !selectedCurrent(s, h.Placement) {
			p.ExpectedCost += (1 - fitProbability) * (h.Placement.LoadSeconds + h.Placement.UnloadSeconds)
		}
	}
	if p.Objective == Throughput {
		p.ExpectedCost += math.Max(0, expectedMax-p.Makespan)
	}
	scatter := s.PredictionScatter
	// Scatter stores predicted/actual ratios. A ratio near one is accurate;
	// its bias contribution is the squared distance from one, not its full mean.
	if scatter.Count > 0 {
		bias := scatter.Mean - 1
		variance += p.ExpectedCost * p.ExpectedCost * (bias*bias + scatter.PredictiveVariance())
	}
	p.CostSpread = math.Sqrt(variance)
	return p
}

// positiveNormal is E[max(X,0)] for a normal moment match. There is no
// significance threshold: expected gains and losses remain in seconds.
func positiveNormal(mean, spread float64) float64 {
	if spread <= 0 {
		return math.Max(0, mean)
	}
	z := mean / spread
	return spread*math.Exp(-z*z/2)/math.Sqrt(2*math.Pi) + mean*(1+math.Erf(z/math.Sqrt2))/2
}
func lossProbability(mean, spread float64) float64 {
	if spread <= 0 {
		if mean < 0 {
			return 1
		}
		return 0
	}
	return (1 - math.Erf(mean/spread/math.Sqrt2)) / 2
}
func switchSeconds(p Plan) float64 {
	total := 0.0
	for _, a := range p.Actions {
		if a.Kind != "keep" {
			total += math.Max(0, a.Finish-a.Start)
		}
	}
	return total
}

// ChangeValue charges the loss of reversing an unlucky switch in addition to
// the switch already included in each timeline. Scatter is common-bias-free.
// This is an expected-utility comparison, not a minimum gain percentage.
func ChangeValue(before, after Plan) (gain, loss float64) {
	delta := before.ExpectedCost - after.ExpectedCost
	spread := math.Hypot(before.CostSpread, after.CostSpread)
	gain = positiveNormal(delta, spread) + after.ExplorationValue
	loss = positiveNormal(-delta, spread) + lossProbability(delta, spread)*switchSeconds(after)
	return
}
func ShouldChange(before, after Plan) bool {
	for _, action := range after.Actions {
		if action.Kind == "park-and-move" && (after.PredictionUnknown || before.Makespan-after.Makespan <= math.Hypot(before.CostSpread, after.CostSpread)) {
			return false
		}
	}
	if len(after.Unplaced) != len(before.Unplaced) {
		return len(after.Unplaced) < len(before.Unplaced)
	}
	if after.PredictionUnknown {
		return false
	}
	gain, loss := ChangeValue(before, after)
	return gain > loss
}

// ExplorationValue is the normal EVPI bound on one trial. Information serves
// the remaining queue plus arrivals during its measured drain horizon. The
// trial pays loading and its expected slowdown; no queue-length cutoff.
func explorationValue(s Snapshot, baseline, trial Plan) float64 {
	value := 0.0
	for _, h := range trial.Holds {
		p := h.Placement
		if !p.Exploration || p.Decode.Mean <= 0 {
			continue
		}
		var jobs []Job
		for _, j := range s.Jobs {
			if j.Model == p.Model {
				jobs = append(jobs, j)
			}
		}
		if len(jobs) == 0 {
			continue
		}
		meanBefore := 0.0
		count := 0
		for _, a := range baseline.Assignments {
			for _, j := range jobs {
				if j.ID == a.JobID {
					meanBefore += a.Finish - a.Start
					count++
					break
				}
			}
		}
		if count == 0 {
			continue
		}
		meanBefore /= float64(count)
		work, prompt := 0.0, 0.0
		for _, j := range jobs {
			work += j.OutputTokens
			prompt += j.PromptTokens
		}
		work /= float64(len(jobs))
		prompt /= float64(len(jobs))
		meanTrial := work * p.Decode.InverseMean()
		if prompt > 0 && p.Prompt.Mean > 0 {
			meanTrial += prompt * p.Prompt.InverseMean()
		}
		spread := work * math.Sqrt(p.Decode.PredictiveVariance()) / (p.Decode.Mean * p.Decode.Mean)
		if prompt > 0 && p.Prompt.Mean > 0 {
			spread = math.Hypot(spread, prompt*math.Sqrt(p.Prompt.PredictiveVariance())/(p.Prompt.Mean*p.Prompt.Mean))
		}
		delta := meanBefore - meanTrial
		// Scaling observations are not direct observations of this placement.
		// A normal mean update prices one observation using the measured planner
		// scatter as observation noise, rather than treating donor count as trials.
		informationSpread := spread
		noise := meanTrial * math.Sqrt(s.PredictionScatter.Mean*s.PredictionScatter.Mean+s.PredictionScatter.PredictiveVariance())
		if total := math.Hypot(spread, noise); total > 0 {
			informationSpread = spread * spread / total
		}
		perfect := positiveNormal(delta, informationSpread) - math.Max(0, delta)
		future := float64(max(0, len(jobs)-1)) + s.ArrivalRates[p.Model].Mean*math.Max(baseline.Makespan, trial.Makespan)
		cost := p.LoadSeconds + p.UnloadSeconds + positiveNormal(-delta, spread)
		value += math.Max(0, future*perfect-cost)
	}
	return value
}

// EvaluationBudget converts measured time between queue changes and measured
// evaluation cost into work units. No card-count or fixed operation allowance.
func EvaluationBudget(s Snapshot) int {
	if s.QueueChange.Count == 0 || s.EvaluationCost.Count == 0 || s.EvaluationCost.Mean <= 0 {
		return 0
	}
	budget := s.QueueChange.Mean / s.EvaluationCost.Mean
	if budget >= float64(int(^uint(0)>>1)) {
		return int(^uint(0) >> 1)
	}
	return max(1, int(budget))
}

func scalarDistribution(mean float64) capability.Distribution {
	return capability.Distribution{Mean: mean}
}
