package planner

import (
	"fmt"
	"math"
)

func speedKnown(p Placement, jobs []Job) bool {
	for _, j := range jobs {
		if j.WorkUnknown {
			return false
		}
	}
	if p.RuntimeClass != "" {
		for _, j := range jobs {
			if !positive(j.ServiceSeconds) {
				return false
			}
		}
		return true
	}
	for _, j := range jobs {
		if j.OutputTokens > 0 && !positive(Rate(p, 1, false)) {
			return false
		}
		if j.PromptTokens > 0 && !positive(Rate(p, 1, true)) {
			return false
		}
	}
	return true
}

// unknownResidentPlan keeps custody when a resident's drain cannot be timed.
// Negative times and PredictionUnknown are explicit unknowns, safe for JSON.
// No destination can be proven strictly faster than an unknown baseline.
func unknownResidentPlan(s Snapshot) (Plan, bool) {
	unknown := false
	unknownReason := ""
	for _, p := range s.Placements {
		var jobs []Job
		for _, j := range s.Jobs {
			if j.Model == p.Model && ((!j.Running && jobFitsTokens(p, j)) || (j.Running && j.PlacementID == p.ID)) {
				jobs = append(jobs, j)
			}
		}
		if len(jobs) > 0 && (!speedKnown(p, jobs) || p.LoadingSeconds < 0) {
			unknown = true
			unknownReason += fmt.Sprintf(" %s on %s;", p.Model, p.ID)
		}
	}
	if !unknown {
		return Plan{}, false
	}
	out := Plan{PredictionUnknown: true, Makespan: -1, MeanCompletion: -1, NoSearchReason: "resident drain unknown: work, speed or remaining load evidence unavailable for" + unknownReason}
	for _, p := range s.Placements {
		out.Holds = append(out.Holds, Hold{Placement: p, Finish: -1})
		out.Actions = append(out.Actions, Action{Kind: "keep", Model: p.Model, To: p.ID, PredictionUnknown: true, Reason: "keep resident placement: drain time unknown; speed or load evidence unavailable"})
	}
	for _, j := range s.Jobs {
		found := false
		for _, p := range s.Placements {
			if p.Model == j.Model && (!j.Running || j.PlacementID == p.ID) {
				found = true
			}
		}
		if !found {
			out.Unplaced = append(out.Unplaced, j.ID)
		}
	}
	return annotateEvidence(s, out), true
}

func annotateEvidence(s Snapshot, plan Plan) Plan {
	for i := range plan.Actions {
		a := &plan.Actions[i]
		var p Placement
		for _, h := range plan.Holds {
			if h.Placement.Model == a.Model && (h.Placement.ID == a.To || a.To == "") {
				p = h.Placement
				break
			}
		}
		if p.ID == "" {
			for _, old := range s.Placements {
				if old.ID == a.From && old.Model == a.Model {
					p = old
					break
				}
			}
		}
		a.CurveEvidence = p.CurveEvidence
		a.DecodeEvidence, a.PromptEvidence, a.LoadEvidence = p.DecodeEvidence, p.PromptEvidence, p.LoadEvidence
		// Snapshots supplied directly to the pure planner already carry measured
		// rates. Production snapshots always set the explicit evidence levels.
		if a.DecodeEvidence == 0 && positive(p.DecodeTPS) {
			a.DecodeEvidence = 1
		}
		if a.PromptEvidence == 0 && positive(p.PromptTPS) {
			a.PromptEvidence = 1
		}
		if p.ControlUnavailable != "" {
			a.Reason += "; live control unavailable: " + p.ControlUnavailable
		}
		a.Reason += fmt.Sprintf("; speed evidence decode=%d prompt=%d curve=%d; load evidence=%s", a.DecodeEvidence, a.PromptEvidence, a.CurveEvidence, a.LoadEvidence)
	}
	return plan
}

func modelFinish(s Snapshot, plan Plan, model string) float64 {
	finish := 0.0
	for _, j := range s.Jobs {
		if j.Model != model {
			continue
		}
		found := false
		for _, a := range plan.Assignments {
			if a.JobID == j.ID {
				found = true
				finish = math.Max(finish, a.Finish)
				break
			}
		}
		if !found {
			return math.Inf(1)
		}
	}
	return finish
}

// safeMoves preserves known, finite service for every displaced model.
// Throughput compares the combined drain in searchCore, allowing one model to
// slow down when that lowers the whole queue makespan. Latency retains the
// per-model improvement rule. All switch costs are charged by evaluate.
func safeMoves(s Snapshot, plan Plan) bool {
	for _, old := range s.Placements {
		var jobs []Job
		for _, j := range s.Jobs {
			if j.Model == old.Model && (!j.Running || j.PlacementID == old.ID) {
				jobs = append(jobs, j)
			}
		}
		if len(jobs) == 0 {
			continue
		}
		kept := false
		for _, h := range plan.Holds {
			if Same(h.Placement, old) {
				kept = true
			}
		}
		if kept {
			continue
		}
		if old.RuntimeClass != "" {
			if runtimeRunning(s, old) || math.IsInf(modelFinish(s, plan, old.Model), 1) {
				return false
			}
			continue
		}
		if !speedKnown(old, jobs) {
			return false
		}
		_, before := bestDrain(old, jobs, old.LoadingSeconds)
		known := false
		for _, h := range plan.Holds {
			if h.Placement.Model == old.Model && speedKnown(h.Placement, jobs) && h.Placement.LoadSeconds >= 0 {
				known = true
			}
		}
		after := modelFinish(s, plan, old.Model)
		if !known || !positive(after) || (s.Objective.Effective() != Throughput && !(after < before)) {
			return false
		}
	}
	return true
}
