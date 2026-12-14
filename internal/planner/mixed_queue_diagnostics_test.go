package planner

import (
	"context"
	"testing"
	"time"
)

func TestEligibleCandidatesNeverReturnSilentZeroEvaluations(t *testing.T) {
	for _, kind := range []string{"expired", "unknown-resident", "no-measurements", "no-jobs", "running-only", "missing-model"} {
		t.Run(kind, func(t *testing.T) {
			s := mixedQueueIncident()
			var p Plan
			switch kind {
			case "expired":
				p = SearchWithin(s, NewPassBudget(context.Background(), -time.Second, HostResources()))
			case "unknown-resident":
				s.Placements[0].LoadingSeconds = -1
				p = Search(s)
			case "no-measurements":
				for i := range s.Jobs {
					s.Jobs[i].WorkUnknown = true
				}
				s.Placements = nil
				p = Search(s)
			case "no-jobs":
				s.Jobs = nil
				p = Search(s)
			case "running-only":
				var jobs []Job
				for _, j := range s.Jobs {
					if j.Running {
						jobs = append(jobs, j)
					}
				}
				s.Jobs = jobs
				p = Search(s)
			case "missing-model":
				s.Jobs = append(s.Jobs, Job{ID: "unavailable", Model: "not-on-disk", OutputTokens: 1024})
				p = Search(s)
			}
			if p.Evaluations == 0 && p.NoSearchReason == "" {
				t.Fatalf("silent skip with eligible candidates: %+v", p)
			}
			if kind == "missing-model" && (p.FloorOptions == 0 || p.Evaluations == 0) {
				t.Fatalf("unavailable model dropped other floor: %+v", p)
			}
		})
	}
}
