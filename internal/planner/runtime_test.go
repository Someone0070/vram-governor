package planner

import (
	"strings"
	"testing"
)

func runtimeScenario() Snapshot {
	s := scenario27(9, 2000)
	for i := range s.Nodes[0].Cards {
		s.Nodes[0].Cards[i].TotalMiB = 16384
	}
	comfy := Placement{ID: "comfy-6900xt", NodeID: "node", Model: "comfy:*", RuntimeClass: "comfy", Cards: []string{"gpu2"}, VRAMMiB: map[string]float64{"gpu2": 16384}, Slots: 1, Context: 1, LoadSeconds: 8, UnloadSeconds: 2}
	s.Placements = append(s.Placements, comfy)
	s.Candidates = append(s.Candidates, comfy)
	return s
}
func TestRuntimeIdleComfyReleases6900XTFor27B(t *testing.T) {
	s := runtimeScenario()
	p := Search(s)
	stop, load := false, false
	for _, a := range p.Actions {
		stop = stop || a.Kind == "runtime-stop" && a.From == "comfy-6900xt"
		load = load || a.To == "gpus0-1-2"
		if a.Reason == "" {
			t.Fatal("missing explanation")
		}
	}
	if !stop || !load || len(p.Unplaced) > 0 {
		t.Fatalf("%+v", p)
	}
}
func TestRuntimeRunningComfyNeverStoppedOrMoved(t *testing.T) {
	s := runtimeScenario()
	s.Jobs = append(s.Jobs, Job{ID: "workflow", Model: "comfy:*", ServiceSeconds: 100, Running: true, PlacementID: "comfy-6900xt"})
	p := Search(s)
	for _, a := range p.Actions {
		if a.From == "comfy-6900xt" || a.To == "gpus0-1-2" {
			t.Fatalf("running workflow displaced: %+v", p)
		}
	}
	found := false
	for _, a := range p.Assignments {
		found = found || a.JobID == "workflow" && a.PlacementID == "comfy-6900xt"
	}
	if !found {
		t.Fatalf("running work lost: %+v", p)
	}
}
func TestRuntimeSpeechQueueNeverDropped(t *testing.T) {
	s := runtimeScenario()
	p := &s.Placements[1]
	p.RuntimeClass = "speech"
	p.Model = "speech:*"
	p.ID = "speech"
	s.Candidates[2] = *p
	s.Jobs = append(s.Jobs, Job{ID: "speech-job", Model: "speech:*", ServiceSeconds: 90})
	plan := Search(s)
	if len(plan.Unplaced) > 0 || len(plan.Assignments) != len(s.Jobs) {
		t.Fatalf("queue lost: %+v", plan)
	}
	for _, a := range plan.Actions {
		if a.Model == "speech:*" && strings.Contains(a.Kind, "park") {
			t.Fatal("speech parked", plan)
		}
	}
}
func TestRuntimeServiceTimesAndMemoryFit(t *testing.T) {
	p := Placement{ID: "r", NodeID: "n", RuntimeClass: "speech", Model: "speech:*", Slots: 2, Cards: []string{"g"}, VRAMMiB: map[string]float64{"g": 8000}, LoadSeconds: 4}
	jobs := []Job{{ID: "1", Model: p.Model, ServiceSeconds: 20}, {ID: "2", Model: p.Model, ServiceSeconds: 30}}
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "g", TotalMiB: 16000}}}}, Candidates: []Placement{p}, Jobs: jobs}
	plan := Search(s)
	if plan.Makespan != 34 || len(plan.Assignments) != 2 {
		t.Fatalf("wall time: %+v", plan)
	}
	s.Nodes[0].Cards[0].TotalMiB = 4000
	if plan = Search(s); len(plan.Unplaced) != 2 {
		t.Fatal("memory overcommit", plan)
	}
}

func TestRuntimeSpeechMovesEvenWhenItsQueueWaitsLonger(t *testing.T) {
	s := runtimeScenario()
	old := s.Placements[1]
	old.ID = "speech-old"
	old.Model = "speech:*"
	old.RuntimeClass = "speech"
	s.Placements[1] = old
	s.Candidates[2] = old
	destination := old
	destination.ID = "speech-new"
	destination.NodeID = "other"
	destination.Cards = []string{"other-gpu"}
	destination.VRAMMiB = map[string]float64{"other-gpu": 8000}
	destination.LoadSeconds = 4
	s.Nodes = append(s.Nodes, Node{ID: "other", Cards: []Card{{ID: "other-gpu", TotalMiB: 16000}}})
	s.Candidates = append(s.Candidates, destination)
	s.Jobs = append(s.Jobs, Job{ID: "speech-queued", Model: "speech:*", ServiceSeconds: 90})
	plan := Search(s)
	found := false
	for _, a := range plan.Assignments {
		if a.JobID == "speech-queued" && a.PlacementID == destination.ID {
			found = true
		}
	}
	if !found || len(plan.Unplaced) > 0 || plan.Makespan >= Keep(s).Makespan {
		t.Fatalf("objective did not trade queue wait for gain: %+v", plan)
	}
}

func TestRuntimeMultipleRunningSpeechPlacementsKeepCustody(t *testing.T) {
	s := Snapshot{Nodes: []Node{{ID: "n", Cards: []Card{{ID: "a", TotalMiB: 16000}, {ID: "b", TotalMiB: 16000}}}}}
	for _, id := range []string{"a", "b"} {
		p := Placement{ID: id, NodeID: "n", Model: "speech:*", RuntimeClass: "speech", Cards: []string{id}, VRAMMiB: map[string]float64{id: 8000}, Slots: 1, LoadSeconds: 3}
		s.Placements = append(s.Placements, p)
		s.Candidates = append(s.Candidates, p)
		s.Jobs = append(s.Jobs, Job{ID: "job-" + id, Model: p.Model, PlacementID: id, Running: true, ServiceSeconds: 20})
	}
	plan := Search(s)
	if len(plan.Unplaced) > 0 || len(plan.Assignments) != 2 {
		t.Fatalf("running custody lost: %+v", plan)
	}
	for _, a := range plan.Assignments {
		if a.PlacementID != a.JobID[len("job-"):] {
			t.Fatal("running speech moved", plan)
		}
	}
}
