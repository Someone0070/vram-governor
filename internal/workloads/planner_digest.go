package workloads

import "vram-governor/internal/planner"

// Token counters change on every streaming notification. They update remaining
// work inside an evaluation but are not a new admission fact. Arrivals,
// completion, placement, eligibility, priority and measured capacity still
// invalidate the search guard. Keep planner.Digest for exact replay snapshots.
func plannerAdmissionJobs(jobs []planner.Job) []planner.Job {
	out := append([]planner.Job(nil), jobs...)
	for i := range out {
		if out[i].Running {
			out[i].PromptTokens = 0
			out[i].OutputTokens = 0
			out[i].Context = 0
			out[i].ServiceSeconds = 0
			out[i].WorkUnknown = false
		}
	}
	return out
}
func plannerAdmissionDigest(s planner.Snapshot) string {
	s.Jobs = plannerAdmissionJobs(s.Jobs)
	return planner.Digest(s)
}
