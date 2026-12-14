package workloads

import "testing"

func TestResidentDispatchRoutePrefersRouteHoldingTheModel(t *testing.T) {
	candidates := []Target{
		{ID: "n-llm-gpu0", Adapter: "llamacpp", Enabled: true, AcceleratorID: "n-gpu0", ResidentModels: []string{"glm-ocr"}},
		{ID: "n-llm-gpu3", Adapter: "llamacpp", Enabled: true, AcceleratorID: "n-gpu3", ResidentModels: []string{"gemma"}},
		{ID: "n-llm-gpu5", Adapter: "llamacpp", Enabled: true, AcceleratorID: "n-gpu5"},
	}
	if got := residentDispatchRoute(candidates, "llamacpp", "glm-ocr", "n-llm-gpu3"); got != "n-llm-gpu0" {
		t.Fatalf("glm-ocr job parked on the gemma card should move to the glm-ocr card, got %q", got)
	}
	if got := residentDispatchRoute(candidates, "llamacpp", "gemma", "n-llm-gpu0"); got != "n-llm-gpu3" {
		t.Fatalf("gemma job parked on the glm-ocr card should move to the gemma card, got %q", got)
	}
	if got := residentDispatchRoute(candidates, "llamacpp", "qwen", "n-llm-gpu5"); got != "" {
		t.Fatalf("no route holds qwen; job stays put, got %q", got)
	}
	candidates[0].Quarantined = true
	if got := residentDispatchRoute(candidates, "llamacpp", "glm-ocr", "n-llm-gpu3"); got != "" {
		t.Fatalf("a quarantined holder is not usable, got %q", got)
	}
}
