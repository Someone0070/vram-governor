package planner

import (
	"math"
	"sort"
)

// assignReplicas shares each model queue by expected finish, recomputing the
// measured aggregate curve after every insertion. A replica is node-local.
func assignReplicas(s Snapshot, selected []Placement) Plan {
	keys := make([]string, len(selected))
	if s.replicaCosts != nil {
		for i, p := range selected {
			if s.replicaCosts.uniform[p.Model] {
				keys[i] = placementKey(p)
			}
		}
	}
	gs := make([]group, len(selected))
	for i, p := range selected {
		gs[i].model = p.Model
	}
	copies := map[string]int{}
	for _, p := range selected {
		copies[p.Model]++
	}
	for _, j := range s.Jobs {
		if s.budget.Stop() {
			break
		}
		if copies[j.Model] == 1 {
			for i, p := range selected {
				if p.Model == j.Model && valid(s, p, []Job{j}) && !(j.Running && (p.RuntimeClass != "" || p.Fetch != nil) && p.ID != j.PlacementID) {
					gs[i].jobs = append(gs[i].jobs, j)
					break
				}
			}
			continue
		}
		bestIndex := -1
		finish := math.Inf(1)
		for i, p := range selected {
			if p.Model != j.Model || !valid(s, p, []Job{j}) {
				continue
			}
			if j.Running && (p.RuntimeClass != "" || p.Fetch != nil) && p.ID != j.PlacementID {
				continue
			}
			costKey := replicaCostKey{keys[i], len(gs[i].jobs) + 1}
			if keys[i] != "" {
				if cached, ok := s.replicaCosts.costs[costKey]; ok {
					if cached < finish {
						finish, bestIndex = cached, i
					}
					continue
				}
			}
			jobs := append(gs[i].jobs, j)
			start := p.LoadSeconds
			if p.Fetch != nil {
				start += p.Fetch.Seconds
			}
			if selectedCurrent(s, p) {
				start = p.LoadingSeconds
			}
			for _, old := range s.Placements {
				if overlap(old, p) && !Same(old, p) {
					start += old.UnloadSeconds
					for _, running := range s.Jobs {
						if running.Running && running.PlacementID == old.ID {
							start += old.ParkSeconds
							break
						}
					}
				}
			}
			assignments, _, _ := bestDrainFor(p, jobs, start, s.Objective)
			for _, a := range assignments {
				if a.JobID == j.ID && keys[i] != "" {
					s.replicaCosts.costs[costKey] = a.Finish
				}
				if a.JobID == j.ID && a.Finish < finish {
					finish, bestIndex = a.Finish, i
				}
			}
		}
		if bestIndex >= 0 {
			gs[bestIndex].jobs = append(gs[bestIndex].jobs, j)
		}
	}
	chosen := []Placement{}
	groups := []group{}
	for i, p := range selected {
		if len(gs[i].jobs) > 0 {
			chosen = append(chosen, p)
			groups = append(groups, gs[i])
		}
	}
	plan := evaluate(s, groups, chosen)
	assigned := map[string]bool{}
	for _, a := range plan.Assignments {
		assigned[a.JobID] = true
	}
	unplaced := map[string]bool{}
	for _, id := range plan.Unplaced {
		unplaced[id] = true
	}
	for _, j := range s.Jobs {
		if !assigned[j.ID] && !unplaced[j.ID] {
			plan.Unplaced = append(plan.Unplaced, j.ID)
		}
	}
	sort.Strings(plan.Unplaced)
	return plan
}
func planPlacements(p Plan) []Placement {
	var ps []Placement
	for _, h := range p.Holds {
		ps = append(ps, h.Placement)
	}
	return ps
}

// insertPartition removes only incompatible replicas of the same model.
// Different models may serialize on shared cards when the fleet cannot hold
// all of them. Each simultaneously resident group is disjoint.
func insertPartition(current []Placement, add ...Placement) []Placement {
	var out []Placement
	for _, old := range current {
		remove := false
		for _, p := range add {
			if Same(old, p) || old.Model == p.Model && overlap(old, p) {
				remove = true
			}
		}
		if !remove {
			out = append(out, old)
		}
	}
	return append(out, add...)
}

func Search(s Snapshot) Plan { return SearchWithBudget(s, EvaluationBudget(s)) }

// SearchWithBudget supports reproducible replay. With no timing measurements,
// it completes a finite improvement neighborhood; production supplies the
// measured evaluation allowance. Exact enumeration runs whenever its entire
// state space fits that allowance, independently of card count.
func SearchWithBudget(s Snapshot, budget int) (p Plan) {
	defer func() {
		if p.Evaluations == 0 && p.NoSearchReason == "" {
			switch {
			case s.budget.Reason() != "":
				p.NoSearchReason = s.budget.Reason()
			case len(s.Jobs) == 0:
				p.NoSearchReason = "snapshot has no jobs"
			default:
				p.NoSearchReason = "no feasible candidate for snapshot jobs (check work, speed, load, context, memory and card control evidence)"
			}
		}
	}()
	return searchDisk(s, budget)
}

func searchCore(s Snapshot, budget int) Plan {
	if p, ok := unknownResidentPlan(s); ok {
		return p
	}
	s = Canonical(s)
	s.replicaCosts = newReplicaCosts(s.Jobs)
	var baseline Plan
	if s.incumbent != nil {
		baseline = *s.incumbent
	} else {
		baseline = Keep(s)
	}
	best := baseline
	if s.budget.Check() {
		return baseline
	}
	selected := planPlacements(best)
	var candidates []Placement
	for _, g := range groups(s) {
		candidates = append(candidates, g.candidates...)
	}
	rank := map[string]float64{}
	for _, p := range candidates {
		tokens, prompt, service, count := 0.0, 0.0, 0.0, 0
		for _, j := range s.Jobs {
			if j.Model == p.Model {
				tokens += j.OutputTokens
				prompt += j.PromptTokens
				service += j.ServiceSeconds
				count++
			}
		}
		setup := p.LoadSeconds
		if p.Fetch != nil {
			setup += p.Fetch.Seconds
		}
		if selectedCurrent(s, p) {
			setup = p.LoadingSeconds
		}
		n := min(p.Slots, count)
		cost := setup
		if p.RuntimeClass != "" {
			cost += service / float64(max(1, n))
		} else {
			if tokens > 0 {
				cost += tokens / Rate(p, n, false)
			}
			if prompt > 0 {
				cost += prompt / Rate(p, n, true)
			}
		}
		rank[placementKey(p)] = cost
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		a, b := rank[placementKey(candidates[i])], rank[placementKey(candidates[j])]
		if a != b {
			return a < b
		}
		return placementKey(candidates[i]) < placementKey(candidates[j])
	})
	evaluations := 0
	floorCovered, floorTotal := 0, 0
	bestAlternativeGain := math.Inf(-1)
	alternativeEvaluated := false
	completed := false
	allowed := func() bool { return !s.budget.Check() && (budget <= 0 || evaluations < budget) }
	compare := func(ps []Placement) bool {
		completed = false
		if !allowed() || !s.budget.StartUnit() {
			return false
		}
		trial := assignReplicas(s, ps)
		evaluations++
		s.budget.FinishUnit()
		// FinishUnit may stop the pass after a complete evaluation. Preserve that
		// result; only an evaluation interrupted inside its event loop is invalid.
		if s.budget != nil && s.budget.unitInterrupted {
			return false
		}
		completed = true
		s.budget.ObserveObjective(trial.ExpectedCost)
		if !samePartition(ps, planPlacements(baseline)) && len(trial.Unplaced) == len(baseline.Unplaced) {
			bestAlternativeGain = math.Max(bestAlternativeGain, baseline.ExpectedCost-trial.ExpectedCost)
			alternativeEvaluated = true
		}
		if !safeMoves(s, trial) {
			s.budget.ObserveImprovement(0)
			return false
		}
		trial.ExplorationValue = explorationValue(s, baseline, trial)

		if len(trial.Unplaced) < len(best.Unplaced) || len(trial.Unplaced) == len(best.Unplaced) && (trial.ExpectedCost-trial.ExplorationValue < best.ExpectedCost-best.ExplorationValue || trial.ExpectedCost-trial.ExplorationValue == best.ExpectedCost-best.ExplorationValue && trial.MeanCompletion < best.MeanCompletion) {
			comparable := len(trial.Unplaced) == len(best.Unplaced)
			gain := best.ExpectedCost - best.ExplorationValue - (trial.ExpectedCost - trial.ExplorationValue)
			best, selected = trial, ps
			if !comparable {
				gain = 0
			}
			s.budget.ObserveImprovement(gain)
			return true
		}
		s.budget.ObserveImprovement(0)
		return false
	}
	state := &ExplorationState{}
	if s.budget != nil {
		s.budget.floorPending = true
		if s.budget.exploration == nil {
			s.budget.exploration = state
		}
		state = s.budget.exploration
	}
	s.incumbent = &baseline
	walker := newFloorWalker(s, candidates, state)
	for allowed() {
		option, ok := walker.nextFloor(state)
		floorTotal = state.total
		if !ok {
			break
		}
		compare(floorPlacements(planPlacements(baseline), walker.candidates, option))
		if !completed {
			break
		}
		floorCovered++
		state.cursor, state.haveCursor = option, true
		state.evaluated++
		if state.evaluated >= state.total {
			state.evaluated = 0
			state.refresh = true
		}
		if floorCovered == floorTotal {
			break
		}
	}
	if s.budget != nil {
		s.budget.floorPending = floorCovered < floorTotal || state.scanning
		if budget > 0 && evaluations >= budget && s.budget.floorPending && !s.budget.stopped {
			s.budget.reason, s.budget.stopped = "evaluation budget", true
		}
	}
	// The exponent is the actual number of placement alternatives, not cards.
	exact := math.Exp2(float64(len(candidates)))
	if budget > 0 && exact <= float64(budget) {
		var visit func(int, []Placement)
		visit = func(i int, ps []Placement) {
			if !allowed() {
				return
			}
			if i == len(candidates) {
				compare(ps)
				return
			}
			visit(i+1, ps)
			p := candidates[i]
			count := 0
			for _, j := range s.Jobs {
				if j.Model == p.Model {
					count++
				}
			}
			copies := 0
			for _, old := range ps {
				if old.Model == p.Model {
					copies++
					if overlap(old, p) {
						return
					}
				}
			}
			if copies < count {
				visit(i+1, append(append([]Placement(nil), ps...), p))
			}
		}
		visit(0, nil)
	} else {

		var proposals []partitionProposal
		if s.budget == nil {
			proposals = proposalOrder(s, candidates, baseline.Makespan)
		}
		for allowed() {
			improved := false
			index := 0
			var next func() (partitionProposal, bool)
			if s.budget != nil {
				next = proposalIterator(s, candidates, baseline.Makespan)
			} else {
				next = func() (partitionProposal, bool) {
					if index >= len(proposals) {
						return partitionProposal{}, false
					}
					p := proposals[index]
					index++
					return p, true
				}
			}
			for allowed() {
				proposal, ok := next()
				if !ok {
					break
				}
				if compare(propose(selected, candidates, proposal)) {
					improved = true
				}
			}
			removable := append([]Placement(nil), selected...)
			for i := range removable {
				if !allowed() {
					break
				}
				trial := []Placement{}
				for _, p := range selected {
					if !Same(p, removable[i]) {
						trial = append(trial, p)
					}
				}
				if compare(trial) {
					improved = true
				}
			}
			for i := 0; i < len(selected) && allowed(); i++ {
				for j := i + 1; j < len(selected) && allowed(); j++ {
					trial := append([]Placement(nil), selected...)
					trial[i], trial[j] = trial[j], trial[i]
					if compare(trial) {
						improved = true
					}
				}
			}
			if !improved {
				break
			}
		}
	}
	if !ShouldChange(baseline, best) && !(best.ExpectedCost == baseline.ExpectedCost && best.MeanCompletion < baseline.MeanCompletion) {
		best = baseline
	}
	best.ExpectedGain, best.ExpectedLoss = ChangeValue(baseline, best)
	explainActions(s, baseline, &best)
	explainRuntimeActions(s, baseline, &best)
	best.Evaluations = evaluations
	best.FloorCovered, best.FloorOptions = floorCovered, floorTotal
	best.FloorComplete = !state.scanning && floorCovered == floorTotal
	best.AlternativeEvaluated = alternativeEvaluated
	if alternativeEvaluated {
		best.BestAlternativeGain = bestAlternativeGain
	}
	return annotateEvidence(s, best)
}
