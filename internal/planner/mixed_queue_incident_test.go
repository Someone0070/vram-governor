package planner

import (
	"context"
	"fmt"
	"testing"
)

// Synthetic measured timings replay the incident geometry and exact queue counts.
// The report did not include rates or load durations; these are explicit fixture
// measurements, not asserted to be a captured production telemetry dump.
func mixedQueueIncident() Snapshot {
	const node = "cmp170-node-cmp170"
	cards := []string{"gpu0", "gpu1", "gpu2"}
	old := Placement{ID: node + "-llm-gpus0-1-2", NodeID: node, Model: "qwen3.8-27b-q5_k_m", Cards: cards, Slots: 4, Context: 16384, MaxContext: 4096, DecodeTPS: 40, PromptTPS: 1000, LoadSeconds: 2, UnloadSeconds: 1, ParkSeconds: 1, ResumeSeconds: 1, Efficiency: 1}
	split := old
	split.ID = node + "-llm-split"
	split.Cards = cards[:2]
	split.DecodeTPS = 35
	ocr := old
	ocr.ID = node + "-llm"
	ocr.Model = "glm-ocr"
	ocr.Cards = cards[2:]
	ocr.DecodeTPS = 100
	gemma := split
	gemma.Model = "gemma-4-31b-it"
	gemma.DecodeTPS = 30
	ocrSlow := ocr
	ocrSlow.ID += "-gpu0"
	ocrSlow.Cards = cards[:1]
	ocrSlow.DecodeTPS = 10
	gemmaAll := gemma
	gemmaAll.ID = old.ID
	gemmaAll.Cards = cards
	s := Snapshot{Objective: Throughput, Nodes: []Node{{ID: node, Cards: []Card{{ID: cards[0], TotalMiB: 12288, Holder: old.ID}, {ID: cards[1], TotalMiB: 16384, Holder: old.ID}, {ID: cards[2], TotalMiB: 11264, Holder: old.ID}}}}, Placements: []Placement{old}, Candidates: []Placement{old, split, ocr, gemma, ocrSlow, gemmaAll}}
	for model, count := range map[string]int{ocr.Model: 65, old.Model: 11, gemma.Model: 4} {
		for i := 0; i < count; i++ {
			j := Job{ID: fmt.Sprintf("%s-%02d", model, i), Model: model, PromptTokens: 64, OutputTokens: 1024, Context: 4096}
			if model == old.Model && i < 4 {
				j.Running = true
				j.PlacementID = old.ID
			}
			s.Jobs = append(s.Jobs, j)
		}
	}
	return s
}

func TestMixedQueueIncidentRepartitionsRunning27B(t *testing.T) {
	s := mixedQueueIncident()
	keep := Keep(s)
	plan := Search(s)
	if plan.FloorOptions == 0 || plan.Evaluations == 0 || len(plan.Unplaced) > 0 {
		t.Fatalf("no search/service: %+v", plan)
	}
	var ocr, qwen Hold
	for _, h := range plan.Holds {
		switch h.Placement.Model {
		case "glm-ocr":
			ocr = h
		case "qwen3.8-27b-q5_k_m":
			qwen = h
		}
	}
	if ocr.Placement.ID == "" || len(qwen.Placement.Cards) != 2 || overlap(ocr.Placement, qwen.Placement) || max(ocr.Start, qwen.Start) >= min(ocr.Finish, qwen.Finish) {
		t.Fatalf("no concurrent repartition: %+v", plan)
	}
	moved := false
	for _, a := range plan.Actions {
		moved = moved || a.Kind == "park-and-move" && a.Model == qwen.Placement.Model
	}
	for _, j := range s.Jobs {
		if !j.Running {
			continue
		}
		found := false
		for _, a := range plan.Assignments {
			if a.JobID == j.ID {
				found = true
				if a.PlacementID != qwen.Placement.ID || a.Start < s.Placements[0].ParkSeconds+s.Placements[0].UnloadSeconds+qwen.Placement.LoadSeconds+qwen.Placement.ResumeSeconds {
					t.Fatalf("running job moved without switch cost: %+v", a)
				}
			}
		}
		if !found {
			t.Fatalf("running job lost: %s", j.ID)
		}
	}
	if !moved || plan.Makespan >= keep.Makespan {
		t.Fatalf("move not costed: keep=%+v plan=%+v", keep, plan)
	}
	t.Logf("options=%d evaluations=%d keep=%g plan=%g", plan.FloorOptions, plan.Evaluations, keep.Makespan, plan.Makespan)
}

func TestMixedQueueIncidentRetains27BWhenSwitchCostExceedsDrain(t *testing.T) {
	s := mixedQueueIncident()
	keep := Keep(s)
	for i := range s.Candidates {
		if s.Candidates[i].Model == s.Placements[0].Model && !Same(s.Candidates[i], s.Placements[0]) {
			s.Candidates[i].LoadSeconds = keep.Makespan
		}
	}
	p := Search(s)
	if p.Evaluations == 0 || p.FloorOptions == 0 {
		t.Fatalf("no measured comparison: %+v", p)
	}
	for _, a := range p.Actions {
		if a.Kind == "park-and-move" && a.Model == s.Placements[0].Model {
			t.Fatalf("moved despite switch cost exceeding drain: %+v", p)
		}
	}
	if !p.AlternativeEvaluated {
		t.Fatalf("no recorded alternative gain: %+v", p)
	}
}

func TestMixedQueueIncidentMeasuredPassFloor(t *testing.T) {
	s := mixedQueueIncident()
	b := BeginMeasuredPass(context.Background(), HostResources())
	keep := KeepWithin(s, b)
	p := SearchWithin(s, b, keep)
	if p.FloorOptions == 0 || p.Evaluations == 0 || len(p.Unplaced) > 0 {
		t.Fatalf("measured pass lost floor: %+v", p)
	}
	var ocr, qwen Hold
	for _, h := range p.Holds {
		if h.Placement.Model == "glm-ocr" {
			ocr = h
		}
		if h.Placement.Model == "qwen3.8-27b-q5_k_m" {
			qwen = h
		}
	}
	if len(qwen.Placement.Cards) != 2 || max(ocr.Start, qwen.Start) >= min(ocr.Finish, qwen.Finish) {
		t.Fatalf("floor did not consider concurrent repartition: %+v", p)
	}
}
