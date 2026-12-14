package planner

import (
	"math"
	"sort"
)

type partitionProposal struct {
	left, right int
	rank        float64
}

// proposalOrder ranks cheap lower bounds before spending full timeline work.
// Untried placements use a Gaussian maximum-over-remaining-work UCB. Its
// confidence radius sqrt(2 log(1+requests)) derives from measured work, not a
// tuning parameter. Only the full distribution objective can accept a plan.
func proposalRanker(s Snapshot, candidates []Placement, horizon float64) func(int, int) (partitionProposal, bool) {
	counts := map[string]int{}
	output, prompt, service := map[string]float64{}, map[string]float64{}, map[string]float64{}
	for _, j := range s.Jobs {
		counts[j.Model]++
		output[j.Model] += j.OutputTokens
		prompt[j.Model] += j.PromptTokens
		service[j.Model] += j.ServiceSeconds
	}
	type rates struct{ decode, prompt, setup, rank float64 }
	values := make([]rates, len(candidates))
	for i, p := range candidates {
		n := min(p.Slots, counts[p.Model])
		r := rates{decode: Rate(p, n, false), prompt: Rate(p, n, true), setup: p.LoadSeconds}
		if p.Fetch != nil {
			r.setup += p.Fetch.Seconds
		}
		if selectedCurrent(s, p) {
			r.setup = p.LoadingSeconds
		}
		if p.Exploration {
			requests := float64(counts[p.Model]) + s.ArrivalRates[p.Model].Mean*math.Max(0, horizon)
			radius := math.Sqrt(2 * math.Log1p(requests))
			r.decode = math.Max(r.decode, p.Decode.Mean+math.Sqrt(p.Decode.PredictiveVariance())*radius)
			r.prompt = math.Max(r.prompt, p.Prompt.Mean+math.Sqrt(p.Prompt.PredictiveVariance())*radius)
		}
		r.rank = r.setup
		if p.RuntimeClass != "" {
			r.rank += service[p.Model] / float64(max(1, n))
		} else {
			if output[p.Model] > 0 {
				r.rank += output[p.Model] / r.decode
			}
			if prompt[p.Model] > 0 {
				r.rank += prompt[p.Model] / r.prompt
			}
		}
		values[i] = r
	}

	return func(i, j int) (partitionProposal, bool) {
		if j < 0 {
			return partitionProposal{i, j, values[i].rank}, true
		}
		p, q := candidates[i], candidates[j]
		if overlap(p, q) {
			return partitionProposal{}, false
		}
		rank := math.Max(values[i].rank, values[j].rank)
		if p.Model == q.Model {
			if counts[p.Model] < 2 {
				return partitionProposal{}, false
			}
			rank = math.Max(values[i].setup, values[j].setup)
			if p.RuntimeClass != "" {
				rank += service[p.Model] / float64(p.Slots+q.Slots)
			} else {
				if output[p.Model] > 0 {
					rank += output[p.Model] / (values[i].decode + values[j].decode)
				}
				if prompt[p.Model] > 0 {
					rank += prompt[p.Model] / (values[i].prompt + values[j].prompt)
				}
			}
		}
		return partitionProposal{i, j, rank}, true
	}
}

func proposalLess(a, b partitionProposal) bool {
	if a.rank != b.rank {
		return a.rank < b.rank
	}
	if a.left != b.left {
		return a.left < b.left
	}
	return a.right < b.right
}

// Explicit-budget deterministic replays retain the original sorted order.
func proposalOrder(s Snapshot, candidates []Placement, horizon float64) []partitionProposal {
	rank := proposalRanker(s, candidates, horizon)
	var out []partitionProposal
	for i := range candidates {
		p, _ := rank(i, -1)
		out = append(out, p)
		for j := i + 1; j < len(candidates); j++ {
			if s.budget.Check() {
				return out
			}
			if p, ok := rank(i, j); ok {
				out = append(out, p)
			}
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return proposalLess(out[i], out[j]) })
	return out
}

// Production traverses exactly that order without retaining the O(N^2) pair
// graph. Ranking scans use O(N) measured input storage; each returned proposal
// is consumed before another is requested. CPU/time and allocation checks apply
// during scans, so an unfinished scan simply preserves the completed incumbent.
func proposalIterator(s Snapshot, candidates []Placement, horizon float64) func() (partitionProposal, bool) {
	rank := proposalRanker(s, candidates, horizon)
	var last partitionProposal
	haveLast := false
	return func() (partitionProposal, bool) {
		var best partitionProposal
		found := false
		consider := func(p partitionProposal) {
			if (!haveLast || proposalLess(last, p)) && (!found || proposalLess(p, best)) {
				best = p
				found = true
			}
		}
		for i := range candidates {
			if s.budget.Check() {
				return partitionProposal{}, false
			}
			p, _ := rank(i, -1)
			consider(p)
			for j := i + 1; j < len(candidates); j++ {
				if s.budget.Check() {
					return partitionProposal{}, false
				}
				if p, ok := rank(i, j); ok {
					consider(p)
				}
			}
		}
		if found {
			last = best
			haveLast = true
		}
		return best, found
	}
}

func propose(current []Placement, candidates []Placement, proposal partitionProposal) []Placement {
	left := candidates[proposal.left]
	if proposal.right < 0 {
		return insertPartition(current, left)
	}
	right := candidates[proposal.right]
	if left.Model == right.Model {
		return insertPartition(current, left, right)
	}
	var trial []Placement
	for _, old := range current {
		if old.Model != left.Model && old.Model != right.Model {
			trial = append(trial, old)
		}
	}
	return append(trial, left, right)
}
