package planner

import (
	"fmt"
	"math"
	"sort"
)

type group struct {
	model      string
	jobs       []Job
	candidates []Placement
}

func groups(s Snapshot) []group {
	by := map[string][]Job{}
	for _, j := range s.Jobs {
		by[j.Model] = append(by[j.Model], j)
	}
	out := []group{}
	for model, jobs := range by {
		g := group{model: model, jobs: jobs}
		seen := map[string]bool{}
		for _, p := range append(append([]Placement(nil), s.Placements...), s.Candidates...) {
			key := placementKey(p)
			if p.Model == model && !seen[key] && valid(s, p, jobs) {
				g.candidates = append(g.candidates, p)
				seen[key] = true
			}
		}
		// A context which no current copy can serve must acquire the smallest
		// predicted card set that holds it, leaving larger sets for other models.
		currentFits := false
		for _, p := range s.Placements {
			if p.Model == model && valid(s, p, jobs) {
				currentFits = true
			}
		}
		if !currentFits && len(g.candidates) > 0 {
			smallest := len(g.candidates[0].Cards)
			for _, p := range g.candidates {
				smallest = min(smallest, len(p.Cards))
			}
			fit := g.candidates[:0]
			for _, p := range g.candidates {
				if len(p.Cards) == smallest {
					fit = append(fit, p)
				}
			}
			g.candidates = fit
		}
		sort.Slice(g.candidates, func(i, j int) bool { return placementKey(g.candidates[i]) < placementKey(g.candidates[j]) })
		out = append(out, g)
	}
	sort.Slice(out, func(i, j int) bool {
		total := func(g group) float64 {
			v := 0.0
			for _, j := range g.jobs {
				v += j.PromptTokens + j.OutputTokens
			}
			return v
		}
		a, b := total(out[i]), total(out[j])
		if a != b {
			return a > b
		}
		return out[i].model < out[j].model
	})
	return out
}
func valid(s Snapshot, p Placement, jobs []Job) bool {
	for _, old := range s.Placements {
		if runtimeRunning(s, old) && overlap(old, p) && !Same(old, p) {
			return false
		}
	}
	if p.Slots < 1 || (p.RuntimeClass == "" && p.Context < 1) || !speedKnown(p, jobs) || len(p.Cards) == 0 || (!selectedCurrent(s, p) && !positive(p.LoadSeconds)) {
		return false
	}
	cards := map[string]bool{}
	for _, n := range s.Nodes {
		if n.ID == p.NodeID {
			for _, c := range n.Cards {
				cards[c.ID] = !c.Blocked && (p.RuntimeClass == "" || (p.VRAMMiB[c.ID] > 0 && p.VRAMMiB[c.ID] <= c.TotalMiB))
			}
		}
	}
	seen := map[string]bool{}
	for _, c := range p.Cards {
		if !cards[c] || seen[c] {
			return false
		}
		seen[c] = true
	}
	for _, j := range jobs {
		if p.RuntimeClass != "" {
			if j.Running && j.PlacementID != p.ID {
				return false
			}
			if j.TargetID != "" && j.TargetID != p.ID {
				return false
			}
			if j.EligibleTargets != nil {
				found := false
				for _, id := range j.EligibleTargets {
					found = found || id == p.ID
				}
				if !found {
					return false
				}
			}
			continue
		}
		need := max(j.Context, int(math.Ceil(j.PromptTokens+j.OutputTokens)))
		if need > p.Context || (p.MaxContext > 0 && need > p.MaxContext) || (j.PromptTokens > 0 && p.PromptTPS <= 0) {
			return false
		}
	}
	return true
}
func overlap(a, b Placement) bool {
	if a.NodeID != b.NodeID {
		return false
	}
	for _, x := range a.Cards {
		for _, y := range b.Cards {
			if x == y {
				return true
			}
		}
	}
	return false
}
func better(a, b Plan) bool {
	if len(a.Unplaced) != len(b.Unplaced) {
		return len(a.Unplaced) < len(b.Unplaced)
	}
	if math.Abs(a.Makespan-b.Makespan) > 1e-7 {
		return a.Makespan < b.Makespan
	}
	return a.MeanCompletion < b.MeanCompletion-1e-7
}
func selectedCurrent(s Snapshot, p Placement) bool {
	for _, v := range s.Placements {
		if Same(p, v) {
			return true
		}
	}
	return false
}

// Evaluate reserves cards over time. Conflicting models serialize; disjoint
// sets run together. Displaced running jobs release their old cards only after
// loading, parking and unloading, so moves cannot borrow busy cards for free.
func evaluate(s Snapshot, gs []group, chosen []Placement) Plan {
	out := Plan{Holds: []Hold{}, Assignments: []Assignment{}, Actions: []Action{}, Unplaced: []string{}}
	diskReady, diskActions, diskOK := scheduleDisk(s, chosen)
	if !diskOK {
		for _, j := range s.Jobs {
			out.Unplaced = append(out.Unplaced, j.ID)
		}
		return out
	}
	out.Actions = append(out.Actions, diskActions...)
	releases := make([]float64, len(s.Placements))
	kept := make([]bool, len(s.Placements))
	for i, old := range s.Placements {
		for _, p := range chosen {
			if Same(old, p) {
				kept[i] = true
			}
		}
		if old.RuntimeClass != "" {
			conflict := false
			for _, p := range chosen {
				if p.ID != "" && overlap(old, p) && !Same(old, p) {
					conflict = true
				}
			}
			if !conflict || runtimeRunning(s, old) {
				kept[i] = true
			}
		}
		if kept[i] {
			continue
		}
		running := false
		for _, j := range s.Jobs {
			if j.Running && j.PlacementID == old.ID {
				running = true
			}
		}
		park := 0.0
		if running {
			park = old.ParkSeconds
		}
		releaseStart := old.LoadingSeconds
		for _, p := range chosen {
			if p.Fetch != nil && (p.Model == old.Model || overlap(old, p)) {
				releaseStart = math.Max(releaseStart, diskReady[p.NodeID+"/"+p.Model])
			}
		}
		releases[i] = releaseStart + park + old.UnloadSeconds
		kind := "unload"
		if old.RuntimeClass != "" {
			kind = "runtime-stop"
		}
		if running {
			kind = "park-and-move"
		}
		out.Actions = append(out.Actions, Action{Kind: kind, Model: old.Model, From: old.ID, Start: releaseStart, Finish: releases[i]})
	}
	available := map[string]float64{}
	for _, n := range s.Nodes {
		for _, c := range n.Cards {
			available[n.ID+"/"+c.ID] = math.Max(0, c.AvailableAfter)
		}
	}
	order := make([]int, len(gs))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		return selectedCurrent(s, chosen[order[i]]) && !selectedCurrent(s, chosen[order[j]])
	})
	for _, gi := range order {
		g := gs[gi]
		p := chosen[gi]
		if p.ID == "" {
			for _, j := range g.jobs {
				out.Unplaced = append(out.Unplaced, j.ID)
			}
			continue
		}
		start := diskReady[p.NodeID+"/"+p.Model]
		keep := selectedCurrent(s, p)
		for _, card := range p.Cards {
			start = math.Max(start, available[p.NodeID+"/"+card])
		}
		for i, old := range s.Placements {
			if overlap(old, p) && !Same(old, p) {
				if kept[i] {
					// A later kept model owns these cards until its work finishes. Reject
					// this ordering; another search order can serve it first.
					if releases[i] == 0 {
						for _, j := range g.jobs {
							out.Unplaced = append(out.Unplaced, j.ID)
						}
						p.ID = ""
						break
					}
				}
				start = math.Max(start, releases[i])
			}
		}
		if p.ID == "" {
			continue
		}
		setup := p.LoadSeconds
		kind := "load"
		if p.RuntimeClass != "" {
			kind = "runtime-start"
		}
		if keep {
			setup = p.LoadingSeconds
			kind = "keep"
		}
		moved := false
		for _, j := range g.jobs {
			if j.Running && j.PlacementID != p.ID {
				moved = true
			}
		}
		if moved {
			setup += p.ResumeSeconds
			kind = "park-and-move"
		}
		a, finish := bestDrain(p, g.jobs, start+setup)
		if math.IsInf(finish, 1) {
			for _, j := range g.jobs {
				out.Unplaced = append(out.Unplaced, j.ID)
			}
			continue
		}
		for _, prior := range out.Holds {
			if overlap(prior.Placement, p) {
				exists := false
				for _, a := range out.Actions {
					if a.From == prior.Placement.ID && a.Model == prior.Placement.Model && a.Start >= prior.Finish {
						exists = true
					}
				}
				if !exists {
					out.Actions = append(out.Actions, Action{Kind: stopKind(prior.Placement), Model: prior.Placement.Model, From: prior.Placement.ID, Start: prior.Finish, Finish: prior.Finish + prior.Placement.UnloadSeconds})
				}
			}
		}
		out.Holds = append(out.Holds, Hold{p, start, finish})
		out.Assignments = append(out.Assignments, a...)
		out.Actions = append(out.Actions, Action{Kind: kind, Model: g.model, To: p.ID, Start: start, Finish: start + setup})
		for _, card := range p.Cards {
			available[p.NodeID+"/"+card] = finish + p.UnloadSeconds
		}
		for i, old := range s.Placements {
			if Same(old, p) {
				releases[i] = finish + old.UnloadSeconds
			}
		}
		out.Makespan = math.Max(out.Makespan, finish)
	}
	for _, a := range out.Assignments {
		out.MeanCompletion += a.Finish
	}
	if len(out.Assignments) > 0 {
		out.MeanCompletion /= float64(len(out.Assignments))
	}
	sort.Strings(out.Unplaced)
	return out
}

// Keep predicts draining resident models without moving their card sets.
// Cold models still need placement: the cheapest non-moving load is used.
func Keep(s Snapshot) Plan {
	if p, ok := unknownResidentPlan(s); ok {
		return p
	}
	s = Canonical(s)
	gs := []group{}
	chosen := []Placement{}
	pending := map[string][]Job{}
	for _, j := range s.Jobs {
		placed := false
		if j.Running {
			for _, p := range s.Placements {
				if j.PlacementID == p.ID && p.Model == j.Model && valid(s, p, []Job{j}) {
					index := -1
					for i, q := range chosen {
						if Same(p, q) {
							index = i
							break
						}
					}
					if index < 0 {
						index = len(chosen)
						chosen = append(chosen, p)
						gs = append(gs, group{model: j.Model})
					}
					gs[index].jobs = append(gs[index].jobs, j)
					placed = true
					break
				}
			}
		}
		if !placed {
			pending[j.Model] = append(pending[j.Model], j)
		}
	}
	models := []string{}
	for model := range pending {
		models = append(models, model)
	}
	sort.Strings(models)
	for _, model := range models {
		for _, j := range pending[model] {
			bestIndex := -1
			bestFinish := math.Inf(1)
			var bestPlacement Placement
			// Admission first uses a resident copy with a free slot. If all copies
			// are busy, its queue stays with the fastest resident instead of moving.
			hasFree := false
			for _, p := range s.Placements {
				if p.Model != model || !valid(s, p, []Job{j}) {
					continue
				}
				running := 0
				for _, job := range s.Jobs {
					if job.Running && job.PlacementID == p.ID {
						running++
					}
				}
				if running < p.Slots {
					hasFree = true
				}
			}
			for _, p := range s.Placements {
				if p.Model != model || !valid(s, p, []Job{j}) {
					continue
				}
				running := 0
				for _, job := range s.Jobs {
					if job.Running && job.PlacementID == p.ID {
						running++
					}
				}
				if hasFree && running >= p.Slots {
					continue
				}
				index := -1
				var jobs []Job
				for i, q := range chosen {
					if Same(p, q) {
						index = i
						jobs = append(jobs, gs[i].jobs...)
						break
					}
				}
				jobs = append(jobs, j)
				_, finish := bestDrain(p, jobs, p.LoadingSeconds)
				if finish < bestFinish {
					bestFinish, bestIndex, bestPlacement = finish, index, p
				}
			}
			if bestPlacement.ID == "" {
				// A cold model chooses the cheapest eviction; occupied copies with work
				// are drained first by evaluate, never parked for this policy.
				cost := math.Inf(1)
				for _, p := range s.Candidates {
					if p.Model != model || !valid(s, p, []Job{j}) {
						continue
					}
					// Include already selected work when choosing a cold target, so
					// today can use an idle second card instead of queueing on gpu0.
					trialGroups := append([]group(nil), gs...)
					trialChosen := append([]Placement(nil), chosen...)
					index := -1
					for i, q := range trialChosen {
						if Same(q, p) {
							index = i
							break
						}
					}
					if index < 0 {
						trialChosen = append(trialChosen, p)
						trialGroups = append(trialGroups, group{model: model, jobs: []Job{j}})
					} else {
						trialGroups[index].jobs = append(append([]Job(nil), trialGroups[index].jobs...), j)
					}
					prediction := evaluate(s, trialGroups, trialChosen)
					v := math.Inf(1)
					for _, assignment := range prediction.Assignments {
						if assignment.JobID == j.ID {
							v = assignment.Finish
							break
						}
					}
					if v < cost {
						cost = v
						bestPlacement = p
					}
				}
				for i, q := range chosen {
					if Same(q, bestPlacement) {
						bestIndex = i
						break
					}
				}
			}
			if bestIndex < 0 {
				bestIndex = len(chosen)
				chosen = append(chosen, bestPlacement)
				gs = append(gs, group{model: model})
			}
			gs[bestIndex].jobs = append(gs[bestIndex].jobs, j)
		}
	}
	return annotateEvidence(s, evaluate(s, gs, chosen))
}

// Search uses a deterministic work budget rather than reading a wall clock.
// Bounding token-event evaluations keeps the core pure and avoids different
// decisions when identical snapshots run under different controller load.
// The operation allowance targets 50 ms; small fleets exhaust improvement
// first. It is a work bound, not a machine-dependent wall-clock guarantee.
func Search(s Snapshot) Plan { return SearchWithBudget(s, 0) }

// SearchWithBudget additionally caps candidate evaluations for event replay.
// A non-positive limit uses the normal adaptive work allowance.
func SearchWithBudget(s Snapshot, maxEvaluations int) Plan {
	return searchDisk(s, maxEvaluations)
}

func searchCore(s Snapshot, maxEvaluations int) Plan {
	if p, ok := unknownResidentPlan(s); ok {
		return p
	}
	s = Canonical(s)
	gs := groups(s)
	chosen := make([]Placement, len(gs))
	evaluations := 0
	work := max(1, len(s.Jobs)*len(s.Jobs)*max(1, len(gs)))
	budget := max(len(gs), max(16, min(2000, 200000/work)))
	if maxEvaluations > 0 {
		budget = min(budget, maxEvaluations)
	}
	for i, g := range gs {
		best := evaluate(s, gs, chosen)
		stopAt := evaluations + max(1, (budget-evaluations)/max(1, len(gs)-i))
		for _, p := range g.candidates {
			if evaluations >= min(stopAt, budget) {
				break
			}
			trial := append([]Placement(nil), chosen...)
			trial[i] = p
			v := evaluate(s, gs, trial)
			evaluations++
			if better(v, best) {
				chosen, best = trial, v
			}
		}
	}
	best := evaluate(s, gs, chosen)
	baseline := Keep(s)
	if better(baseline, best) { // Preserve a non-regressing resident starting point.
		for i, g := range gs {
			for _, p := range g.candidates {
				if selectedCurrent(s, p) {
					chosen[i] = p
					break
				}
			}
		}
		best = evaluate(s, gs, chosen)
	}
	for evaluations < budget {
		improved := false
		for i, g := range gs {
			for _, p := range g.candidates {
				if evaluations >= budget {
					break
				}
				trial := append([]Placement(nil), chosen...)
				trial[i] = p
				v := evaluate(s, gs, trial)
				evaluations++
				if better(v, best) {
					chosen, best = trial, v
					improved = true
				}
			}
		}
		// Exchange the card sets of two models when neither individual move
		// improves on its own. Candidate-specific speeds and memory still apply.
		for i := 0; i < len(gs) && evaluations < budget; i++ {
			for j := i + 1; j < len(gs) && evaluations < budget; j++ {
				for _, left := range gs[i].candidates {
					if !overlap(left, chosen[j]) {
						continue
					}
					for _, right := range gs[j].candidates {
						if evaluations >= budget {
							break
						}
						if !overlap(right, chosen[i]) || overlap(left, right) {
							continue
						}
						trial := append([]Placement(nil), chosen...)
						trial[i], trial[j] = left, right
						v := evaluate(s, gs, trial)
						evaluations++
						if better(v, best) {
							chosen, best = trial, v
							improved = true
						}
					}
				}
			}
		}
		// Swap model order too: a short retained placement may need to drain
		// before a long queued model can acquire its cards.
		for i := 0; i < len(gs) && evaluations < budget; i++ {
			for j := i + 1; j < len(gs) && evaluations < budget; j++ {
				tg := append([]group(nil), gs...)
				tp := append([]Placement(nil), chosen...)
				tg[i], tg[j] = tg[j], tg[i]
				tp[i], tp[j] = tp[j], tp[i]
				v := evaluate(s, tg, tp)
				evaluations++
				if better(v, best) {
					gs, chosen, best = tg, tp, v
					improved = true
				}
			}
		}
		if !improved {
			break
		}
	}
	if better(baseline, best) || !safeMoves(s, best) {
		best = baseline
	}
	for i := range best.Actions {
		a := &best.Actions[i]
		count := 0
		for _, j := range s.Jobs {
			if j.Model == a.Model {
				count++
			}
		}
		finishFor := func(plan Plan) float64 {
			v := 0.0
			for _, as := range plan.Assignments {
				for _, j := range s.Jobs {
					if as.JobID == j.ID && j.Model == a.Model {
						v = math.Max(v, as.Finish)
						break
					}
				}
			}
			return v
		}
		destination := a.To
		if destination == "" {
			for _, h := range best.Holds {
				if h.Placement.Model == a.Model {
					destination = h.Placement.ID
					break
				}
			}
		}
		if destination == "" {
			destination = a.From
		}
		a.Reason = fmt.Sprintf("%s %s on %s: drains %d jobs in %.1f s vs %.1f s keeping placement; switch costs %.1f s", a.Kind, a.Model, destination, count, finishFor(best), finishFor(baseline), a.Finish-a.Start)
	}
	explainRuntimeActions(s, baseline, &best)
	best.Evaluations = evaluations
	return annotateEvidence(s, best)
}
