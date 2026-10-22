package planner

import (
	"math"
	"sort"
)

// Rate is mean aggregate throughput. Prediction risk is accounted for in
// the objective, rather than applied again as a service-rate slowdown.
func Rate(p Placement, n int, prompt bool) float64 {
	if n > 0 {
		if d := RateEstimate(p, n, prompt); (d.Count > 0 || d.Spread > 0) && d.Mean > 0 {
			return d.Mean
		}
	}
	if n <= 0 {
		return 0
	}
	for _, v := range p.Curve {
		if v.Concurrency == n {
			if prompt && v.PromptTPS > 0 {
				return v.PromptTPS
			}
			if !prompt && v.DecodeTPS > 0 {
				return v.DecodeTPS
			}
		}
	}
	v := p.DecodeTPS
	if prompt {
		v = p.PromptTPS
	}
	if n == 1 || p.Efficiency <= 0 {
		return v
	}
	return v * float64(min(n, p.Slots)) * p.Efficiency
}

type work struct {
	job            Job
	prompt, output float64
	start          float64
	first          float64
}

// Drain models continuous batching, separate prompt/decode phases, and the
// shared context pool. Its event boundaries are phase changes and completions.
func Drain(p Placement, jobs []Job, start float64, limit int) ([]Assignment, float64) {
	return drain(p, jobs, start, limit, nil)
}

func drain(p Placement, jobs []Job, start float64, limit int, first map[string]float64) ([]Assignment, float64) {
	if p.RuntimeClass != "" {
		return drainRuntime(p, jobs, start, limit)
	}
	pending := jobs
	active := make([]work, 0, min(limit, len(jobs)))
	out := make([]Assignment, 0, len(jobs))
	now := start
	promptRates, decodeRates := make([]float64, min(limit, len(jobs))+1), make([]float64, min(limit, len(jobs))+1)
	for n := 1; n < len(promptRates); n++ {
		promptRates[n] = Rate(p, n, true) / float64(n)
		decodeRates[n] = Rate(p, n, false) / float64(n)
	}
	for len(pending) > 0 || len(active) > 0 {
		if p.budget.Stop() {
			return nil, math.Inf(1)
		}
		used := 0
		for _, w := range active {
			used += max(w.job.Context, int(math.Ceil(w.job.PromptTokens+w.job.OutputTokens)))
		}
		for len(pending) > 0 && len(active) < limit {
			j := pending[0]
			need := max(j.Context, int(math.Ceil(j.PromptTokens+j.OutputTokens)))
			if used+need > p.Context {
				break
			}
			prompt := j.PromptTokens
			if cached, ok := j.PromptByPlacement[p.ID]; ok {
				prompt = cached
			}
			active = append(active, work{job: j, prompt: math.Max(0, prompt), output: math.Max(0, j.OutputTokens), start: now, first: now})
			pending = pending[1:]
			used += need
		}
		if len(active) == 0 {
			return nil, math.Inf(1)
		}
		np, nd := 0, 0
		for _, w := range active {
			if w.prompt > 0 {
				np++
			} else {
				nd++
			}
		}
		pr, dr := 0.0, 0.0
		if np > 0 {
			pr = promptRates[len(active)]
		}
		if nd > 0 {
			dr = decodeRates[len(active)]
		}
		dt := math.Inf(1)
		for _, w := range active {
			if w.prompt > 0 && pr > 0 {
				dt = math.Min(dt, w.prompt/pr)
			} else if w.prompt <= 0 && dr > 0 {
				dt = math.Min(dt, w.output/dr)
			}
		}
		if math.IsInf(dt, 1) || math.IsNaN(dt) {
			return nil, math.Inf(1)
		}
		now += dt
		next := active[:0]
		for _, w := range active {
			if w.prompt > 0 {
				if pr > 0 && w.prompt/pr <= dt {
					w.prompt = 0
					w.first = now
				} else {
					w.prompt = math.Max(0, w.prompt-pr*dt)
				}
			} else {
				if dr > 0 && w.output/dr <= dt {
					w.output = 0
				} else {
					w.output = math.Max(0, w.output-dr*dt)
				}
			}
			if w.prompt <= 0 && w.output <= 0 {
				out = append(out, Assignment{w.job.ID, p.ID, w.start, now})
				if first != nil {
					first[w.job.ID] = w.first
					if w.job.OutputTokens > 0 {
						first[w.job.ID] = math.Min(now, w.first+1/decodeRates[len(active)])
					}
				}
			} else {
				next = append(next, w)
			}
		}
		active = next
	}
	return out, now
}

func bestDrain(p Placement, jobs []Job, start float64) ([]Assignment, float64) {
	a, f, _ := bestDrainFor(p, jobs, start, Throughput)
	return a, f
}

func bestDrainFor(p Placement, jobs []Job, start float64, objective Objective) ([]Assignment, float64, map[string]float64) {
	if p.budget.Check() {
		return nil, math.Inf(1), nil
	}
	less := func(i, j int) bool {
		a, b := jobs[i], jobs[j]
		if a.Running != b.Running {
			return a.Running
		}
		cost := func(j Job) float64 {
			if p.RuntimeClass != "" {
				return j.ServiceSeconds
			}
			v := j.OutputTokens / p.DecodeTPS
			if j.PromptTokens > 0 {
				v += j.PromptTokens / p.PromptTPS
			}
			return v
		}
		if cost(a) != cost(b) {
			return cost(a) < cost(b)
		}
		if a.Priority != b.Priority {
			return a.Priority > b.Priority
		}
		return a.ID < b.ID
	}
	if !sort.SliceIsSorted(jobs, less) {
		jobs = append([]Job(nil), jobs...)
		sort.SliceStable(jobs, less)
	}
	var best []Assignment
	var bestFirst map[string]float64
	bestCost := math.Inf(1)
	finish := math.Inf(1)
	mean := math.Inf(1)
	maximum := min(p.Slots, len(jobs))
	limits := map[int]bool{}
	for n := 1; n <= maximum; n++ {
		limits[n] = true
	}
	for _, point := range p.Curve {
		for _, n := range []int{point.Concurrency - 1, point.Concurrency, point.Concurrency + 1} {
			if n >= 1 && n <= maximum {
				limits[n] = true
			}
		}
	}
	counts := []int{}
	for n := range limits {
		if n > 0 {
			counts = append(counts, n)
		}
	}
	sort.Ints(counts)
	for _, n := range counts {
		if p.budget.Stop() {
			break
		}
		first := map[string]float64{}
		a, f := drain(p, jobs, start, n, first)
		sum := 0.0
		for _, v := range a {
			sum += v.Finish
		}
		cost := f
		if objective.Effective() == Latency {
			cost = latencyCost(a, first)
		}
		if cost < bestCost || (cost == bestCost && sum < mean) {
			bestCost, bestFirst = cost, first
			best, finish, mean = a, f, sum
		}
	}
	return best, finish, bestFirst
}
