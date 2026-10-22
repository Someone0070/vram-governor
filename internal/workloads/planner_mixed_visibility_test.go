package workloads

import (
	"context"
	"fmt"
	"testing"
	"time"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

func TestMixedQueueEligibleAndQueuedModelsVisible(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Minute)
	defer m.Close()
	m.planner.mode = "live"
	m.planner.liveModels = []string{"glm-ocr", "qwen3.8-27b-q5_k_m", "gemma-4-31b-it", "gemma-4-26b-a4b-it", "speech:*", "comfy:*"}
	s := planner.Snapshot{}
	for _, model := range []string{"glm-ocr", "qwen3.8-27b-q5_k_m", "gemma-4-31b-it"} {
		for i := 0; i < 2; i++ {
			id := fmt.Sprintf("%s-%d", model, i)
			m.RegisterTarget(Target{ID: id, NodeID: "cmp170", Adapter: "llamacpp", Enabled: true, SupportsModelLifecycle: true, Models: []string{model}})
			s.Candidates = append(s.Candidates, planner.Placement{ID: id, NodeID: "cmp170", Model: model, Cards: []string{"gpu0"}})
		}
	}
	for model, n := range map[string]int{"glm-ocr": 65, "qwen3.8-27b-q5_k_m": 7, "gemma-4-31b-it": 4} {
		for i := 0; i < n; i++ {
			s.Jobs = append(s.Jobs, planner.Job{Model: model})
		}
	}
	for i := 0; i < 4; i++ {
		s.Jobs = append(s.Jobs, planner.Job{Model: "qwen3.8-27b-q5_k_m", Running: true})
	}
	s = m.plannerEligibleSnapshot(s)
	if len(s.Candidates) != 6 {
		t.Fatalf("unexpected removal: %+v", m.planner.candidateStatus)
	}
	m.plannerNoSearch("snapshot unchanged after completed search")
	status, err := m.PlannerStatus(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	candidates := status["eligible_candidates"].([]plannerEligibleCandidate)
	queued := status["queued_models"].([]plannerQueuedModel)
	if len(candidates) != 6 || len(queued) != 3 || status["no_search_reason"] == "" {
		t.Fatalf("missing visibility: %+v", status)
	}
	want := map[string]int{"glm-ocr": 65, "qwen3.8-27b-q5_k_m": 7, "gemma-4-31b-it": 4}
	for _, v := range queued {
		if v.Jobs != want[v.Model] || v.Model == "qwen3.8-27b-q5_k_m" && v.Running != 4 {
			t.Fatalf("incorrect queue counts: %+v", queued)
		}
	}
	for _, v := range candidates {
		if v.ID == "" || v.Model == "" {
			t.Fatalf("missing identity: %+v", v)
		}
	}
}
