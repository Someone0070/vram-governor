package planner

import "testing"

func TestMixedQueueSingleColdRouteBatchesWithoutChangingDrain(t *testing.T) {
	s := mixedQueueIncident()
	var candidates []Placement
	for _, p := range s.Candidates {
		if p.Model != "glm-ocr" || len(p.Cards) == 1 && p.Cards[0] == "gpu2" {
			candidates = append(candidates, p)
		}
	}
	s.Candidates = candidates
	var jobs []Job
	for _, j := range s.Jobs {
		if j.Model == "glm-ocr" {
			jobs = append(jobs, j)
		}
	}
	p, ok := singleColdRoute(s, "glm-ocr", jobs)
	if !ok {
		t.Fatal("single cold OCR route was not batched")
	}
	plan := Keep(s)
	count := 0
	for _, a := range plan.Assignments {
		for _, j := range jobs {
			if a.JobID == j.ID {
				count++
				if a.PlacementID != p.ID {
					t.Fatal("baseline changed route")
				}
			}
		}
	}
	if count != 65 {
		t.Fatalf("cold queue lost jobs: %d", count)
	}
	s.Candidates = append(s.Candidates, Placement{ID: "partial", NodeID: p.NodeID, Model: p.Model, Cards: p.Cards, Context: 1024, Slots: 1, DecodeTPS: 100, PromptTPS: 1000, LoadSeconds: 1})
	jobs[0].PromptTokens = 0
	jobs[0].OutputTokens = 512
	jobs[0].Context = 512
	if _, ok := singleColdRoute(s, "glm-ocr", jobs); ok {
		t.Fatal("batched away a partially feasible alternative")
	}
}
