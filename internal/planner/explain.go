package planner

import "fmt"

// Each action compares the work it serves, using its own timeline and model.
// A replica's assignments select the same job IDs from the keep counterfactual.
func actionPredictions(s Snapshot, before, after Plan, a Action) (Plan, Plan) {
	ids := map[string]bool{}
	for _, j := range s.Jobs {
		if j.Model == a.Model {
			if a.To == "" {
				ids[j.ID] = true
			} else {
				for _, x := range after.Assignments {
					if x.JobID == j.ID && x.PlacementID == a.To {
						ids[j.ID] = true
					}
				}
			}
		}
	}
	subset := func(p Plan) Plan {
		out := Plan{FirstTokens: map[string]float64{}}
		used := map[string]bool{}
		for _, x := range p.Assignments {
			if ids[x.JobID] {
				out.Assignments = append(out.Assignments, x)
				out.FirstTokens[x.JobID] = p.FirstTokens[x.JobID]
				out.Makespan = max(out.Makespan, x.Finish)
				used[x.PlacementID] = true
			}
		}
		for _, h := range p.Holds {
			if h.Placement.Model == a.Model && used[h.Placement.ID] {
				h.Finish = 0
				for _, x := range out.Assignments {
					if x.PlacementID == h.Placement.ID {
						h.Finish = max(h.Finish, x.Finish)
					}
				}
				out.Holds = append(out.Holds, h)
			}
		}
		out.Actions = []Action{a}
		return finishObjective(s, out)
	}
	return subset(before), subset(after)
}
func explainActions(s Snapshot, baseline Plan, plan *Plan) {
	for i := range plan.Actions {
		a := &plan.Actions[i]
		before, after := actionPredictions(s, baseline, *plan, *a)
		gain, loss := ChangeValue(before, after)
		location := a.To
		if location == "" {
			location = a.From
		}
		a.Reason = fmt.Sprintf("%s %s on %s: action %.3f s (%.3f -> %.3f); objective=%s own work expected %.3f s vs keep %.3f s; expected gain %.3f s loss %.3f s", a.Kind, a.Model, location, a.Finish-a.Start, a.Start, a.Finish, s.Objective.Effective(), after.ExpectedCost, before.ExpectedCost, gain, loss)
		if a.Kind == "fetch" {
			a.Reason += fmt.Sprintf("; %.3f s transfer improves queue finish %.3f s -> %.3f s", a.Finish-a.Start, before.Makespan, after.Makespan)
		}
	}
}
