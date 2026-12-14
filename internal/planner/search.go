package planner

import (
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
			if s.budget.Stop() {
				break
			}
			key := placementKey(p)
			feasible := false
			if p.Model == model && !seen[key] {
				for _, j := range jobs {
					if valid(s, p, []Job{j}) {
						feasible = true
						break
					}
				}
			}
			if feasible {
				g.candidates = append(g.candidates, p)
				seen[key] = true
			}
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
	// A transferred estimate may seed exploration, but it cannot displace a
	// measured resident route that can serve this work. This preserves measured
	// service while still allowing the exploration policy to select a trial.
	if !selectedCurrent(s, p) {
		for _, resident := range s.Placements {
			if resident.Model == p.Model && !resident.SpeedUnknown && speedKnown(resident, jobs) &&
				resident.DecodeEvidence > 0 && p.DecodeEvidence > resident.DecodeEvidence {
				return false
			}
		}
	}
	for _, old := range s.Placements {
		if overlap(old, p) && !Same(old, p) && (runtimeRunning(s, old) || old.UnloadSeconds < 0) {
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
				if need, ok := p.Memory[c.ID]; ok && need.Mean > c.CapacityMiB() {
					continue
				}
				if p.VRAMMiB[c.ID] > c.CapacityMiB() {
					continue
				}
				cards[c.ID] = !c.Blocked && (p.RuntimeClass == "" || (p.VRAMMiB[c.ID] > 0 && p.VRAMMiB[c.ID] <= c.CapacityMiB()))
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
		if !jobFitsTokens(p, j) || (j.PromptTokens > 0 && p.PromptTPS <= 0) {
			return false
		}
	}
	return true
}

func jobFitsTokens(p Placement, j Job) bool {
	need := max(j.Context, int(math.Ceil(j.PromptTokens+j.OutputTokens)))
	return need <= p.Context && (p.MaxContext <= 0 || need <= p.MaxContext)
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
	if a.ExpectedCost != b.ExpectedCost {
		return a.ExpectedCost < b.ExpectedCost
	}
	return a.MeanCompletion < b.MeanCompletion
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
	out := Plan{FirstTokens: map[string]float64{}, Holds: []Hold{}, Assignments: []Assignment{}, Actions: []Action{}, Unplaced: []string{}}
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
		runningHere := false
		for _, j := range s.Jobs {
			runningHere = runningHere || j.Running && j.PlacementID == old.ID
		}
		destination := ""
		if runningHere {
			for gi, g := range gs {
				for _, j := range g.jobs {
					if j.Running && j.PlacementID == old.ID && chosen[gi].ID != "" && chosen[gi].Model == old.Model && !Same(old, chosen[gi]) {
						destination = chosen[gi].ID
						break
					}
				}
			}
			if destination == "" && !selectedCurrentChosen(old, chosen) {
				kept[i] = true
			}
		}
		if old.RuntimeClass != "" || !runningHere {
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
			if !selectedCurrentChosen(old, chosen) {
				out.Holds = append(out.Holds, Hold{Placement: old})
				out.Actions = append(out.Actions, Action{Kind: "keep", Model: old.Model, To: old.ID})
			}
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
		out.Actions = append(out.Actions, Action{Kind: kind, Model: old.Model, From: old.ID, To: destination, Start: releaseStart, Finish: releases[i]})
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
		a, finish, first := bestDrainFor(p, g.jobs, start+setup, s.Objective)
		for id, t := range first {
			out.FirstTokens[id] = t
		}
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
	return finishObjective(s, out)
}

// Keep predicts draining resident models without moving their card sets.
// Cold models still need placement: the cheapest non-moving load is used.
func Keep(s Snapshot) Plan {
	if p, ok := unknownResidentPlan(s); ok {
		return p
	}
	s = Canonical(s)
	s.Placements = demandEligibleResidents(s)
	if p, ok := keepColdQueue(s); ok {
		return p
	}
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
		// A cold queue with one feasible route has no per-request placement choice.
		// Batch it once; evaluating every growing prefix can consume a mixed pass
		// before the exploration floor gets its first evaluation.
		if p, ok := singleColdRoute(s, model, pending[model]); ok {
			chosen = append(chosen, p)
			gs = append(gs, group{model: model, jobs: pending[model]})
			continue
		}
		for _, j := range pending[model] {
			if s.budget.Stop() {
				gs = append(gs, group{model: model, jobs: []Job{j}})
				chosen = append(chosen, Placement{})
				continue
			}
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

func demandEligibleResidents(s Snapshot) []Placement {
	out := make([]Placement, 0, len(s.Placements))
	for _, p := range s.Placements {
		hasDemand, servesDemand := false, false
		for _, j := range s.Jobs {
			if j.Model != p.Model {
				continue
			}
			hasDemand = true
			if j.Running && j.PlacementID == p.ID || !j.Running && jobFitsTokens(p, j) {
				servesDemand = true
				break
			}
		}
		if !hasDemand || servesDemand {
			out = append(out, p)
		}
	}
	return out
}

func selectedCurrentChosen(p Placement, chosen []Placement) bool {
	for _, q := range chosen {
		if Same(p, q) {
			return true
		}
	}
	return false
}

// A cold, single-model queue can be drained as a whole for each route. The
// previous baseline re-evaluated every growing prefix for every queued job,
// even though all of those prefixes selected the same nonresident route.
func keepColdQueue(s Snapshot) (Plan, bool) {
	if len(s.Jobs) == 0 {
		return Plan{}, false
	}
	model := s.Jobs[0].Model
	for _, j := range s.Jobs {
		if j.Running || j.Model != model {
			return Plan{}, false
		}
	}
	for _, p := range s.Placements {
		if p.Model == model {
			return Plan{}, false
		}
	}
	best := budgetIncumbent(s)
	for _, p := range s.Candidates {
		if s.budget.Check() {
			break
		}
		if p.Model != model || !valid(s, p, s.Jobs) {
			continue
		}
		trial := evaluate(s, []group{{model: model, jobs: s.Jobs}}, []Placement{p})
		if better(trial, best) && safeMoves(s, trial) {
			best = trial
		}
	}
	return annotateEvidence(s, best), true
}

func singleColdRoute(s Snapshot, model string, jobs []Job) (Placement, bool) {
	for _, p := range s.Placements {
		if p.Model == model {
			return Placement{}, false
		}
	}
	var route Placement
	for _, p := range s.Candidates {
		if s.budget.Stop() {
			return Placement{}, false
		}
		if p.Model != model {
			continue
		}
		// A partially feasible route can still affect the original per-job choice.
		any := false
		for _, j := range jobs {
			if valid(s, p, []Job{j}) {
				any = true
				break
			}
		}
		if !any {
			continue
		}
		if route.ID != "" && !Same(route, p) {
			return Placement{}, false
		}
		if !valid(s, p, jobs) {
			return Placement{}, false
		}
		route = p
	}
	return route, route.ID != ""
}
