package planner

import (
	"math"
	"sort"
)

// Rate is combined throughput. Exact trusted curve points take precedence;
// elsewhere measured batching efficiency scales the single-stream speed.
func Rate(p Placement, n int, prompt bool) float64 {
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
	efficiency := p.Efficiency
	if efficiency <= 0 {
		efficiency = 1
	}
	if n == 1 {
		efficiency = 1
	}
	return v * float64(min(n, p.Slots)) * efficiency
}

type work struct {
	job            Job
	prompt, output float64
	start          float64
}

// Drain models continuous batching, separate prompt/decode phases, and the
// shared context pool. Its event boundaries are phase changes and completions.
func Drain(p Placement, jobs []Job, start float64, limit int) ([]Assignment, float64) {
	if p.RuntimeClass != "" {
		return drainRuntime(p, jobs, start, limit)
	}
	pending := append([]Job(nil), jobs...)
	active := []work{}
	out := []Assignment{}
	now := start
	for len(pending) > 0 || len(active) > 0 {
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
			active = append(active, work{j, math.Max(0, j.PromptTokens), math.Max(0, j.OutputTokens), now})
			pending = pending[1:]
			used += need
		}
		if len(active) == 0 {
			return nil, math.Inf(1)
		}
		np, nd := 0, 0
		for _, w := range active {
			if w.prompt > 1e-8 {
				np++
			} else {
				nd++
			}
		}
		pr, dr := 0.0, 0.0
		if np > 0 {
			pr = Rate(p, np, true) / float64(np)
		}
		if nd > 0 {
			dr = Rate(p, nd, false) / float64(nd)
		}
		dt := math.Inf(1)
		for _, w := range active {
			if w.prompt > 1e-8 && pr > 0 {
				dt = math.Min(dt, w.prompt/pr)
			} else if w.prompt <= 1e-8 && dr > 0 {
				dt = math.Min(dt, w.output/dr)
			}
		}
		if math.IsInf(dt, 1) || math.IsNaN(dt) {
			return nil, math.Inf(1)
		}
		now += dt
		next := active[:0]
		for _, w := range active {
			if w.prompt > 1e-8 {
				w.prompt = math.Max(0, w.prompt-pr*dt)
			} else {
				w.output = math.Max(0, w.output-dr*dt)
			}
			if w.prompt <= 1e-8 && w.output <= 1e-8 {
				out = append(out, Assignment{w.job.ID, p.ID, w.start, now})
			} else {
				next = append(next, w)
			}
		}
		active = next
	}
	return out, now
}

func bestDrain(p Placement, jobs []Job, start float64) ([]Assignment, float64) {
	jobs = append([]Job(nil), jobs...)
	sort.SliceStable(jobs, func(i, j int) bool {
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
	})
	var best []Assignment
	finish := math.Inf(1)
	mean := math.Inf(1)
	maximum := min(p.Slots, len(jobs))
	limits := map[int]bool{1: true, maximum: true}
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
		a, f := Drain(p, jobs, start, n)
		sum := 0.0
		for _, v := range a {
			sum += v.Finish
		}
		if f < finish-1e-7 || (math.Abs(f-finish) < 1e-7 && sum < mean) {
			best, finish, mean = a, f, sum
		}
	}
	return best, finish
}
