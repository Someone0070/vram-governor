package workloads

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestSimpleLLMOvercommitAdmitsFromLiveUse(t *testing.T) {
	target := simpleTestTarget("route", "http://127.0.0.1:1", "model", []string{"model"}, 4)
	target.ModelPools["model"] = ModelPool{PoolTokens: 10000, MaxRequestTokens: 10000, Slots: 4}
	m := &Manager{log: quietLogger(), simpleLLM: newSimpleLLMState()}
	candidate := simpleLLMCandidate{target: target, slots: 4}
	req := Requirements{Model: "model", ContextTokens: 6000, OutputTokens: 5000}
	queued := map[string]int{"model": 2}
	makeWork := func(id string) *domain.Workload {
		return &domain.Workload{Request: domain.WorkloadRequest{ID: id}}
	}
	if _, _, ok := m.claimSimpleLLMRoute(makeWork("first"), req, []simpleLLMCandidate{candidate}, queued, time.Now()); !ok {
		t.Fatal("first individually-fitting request was not admitted")
	}
	// Live progress shows the first run used only its 1k prompt plus 2k
	// generated tokens (simpleLLMUpdateUsage lowers its reservation to that).
	m.simpleLLM.mu.Lock()
	assignment := m.simpleLLM.running["first"]
	state := m.simpleLLM.routes["route"]
	state.contextTokens = state.contextTokens - assignment.usedTokens + 3000
	assignment.usedTokens = 3000
	m.simpleLLM.running["first"] = assignment
	m.simpleLLM.mu.Unlock()
	if _, _, ok := m.claimSimpleLLMRoute(makeWork("second"), req, []simpleLLMCandidate{candidate}, queued, time.Now()); !ok {
		t.Fatal("request was rejected although the first run's observed use leaves room")
	}
	// Interim (2026-11-22): a run counts at prompt + output limit until the park
	// watchdog can observe it — streams are not visible to RunProgress yet, and
	// over-admitting them overflowed a gemma pool. Follow-up C27 makes streams
	// observable so admission is by live use alone again.
	if got := m.simpleLLM.routes["route"].contextTokens; got != 3000+6000 {
		t.Fatalf("route usage should be the first run's live use plus the new run's reservation, got %d", got)
	}
}

func TestSimpleLLMOvercommitParksLeastInvestedAndResumesWithPrefix(t *testing.T) {
	toolCall := newStreamSession(nil)
	toolCall.partial = newStreamAggregate(false)
	toolCall.recordForwardedLocked([]byte(`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"lookup"}}]}}]}` + "\n"))
	toolCall.mu.Lock()
	toolSafe, _ := toolCall.pauseStateLocked()
	toolCall.mu.Unlock()
	if toolSafe {
		t.Fatal("tool-call-unsafe stream was parkable")
	}
	jobs := []simpleLLMAssignment{
		{outputTokens: 9, workload: &domain.Workload{Request: domain.WorkloadRequest{ID: "invested"}}},
		{outputTokens: 2, workload: &domain.Workload{Request: domain.WorkloadRequest{ID: "tool"}}},
		{outputTokens: 5, workload: &domain.Workload{Request: domain.WorkloadRequest{ID: "least-safe"}}},
	}
	victim, found := simpleLLMLeastInvested(jobs, func(job simpleLLMAssignment) bool { return job.workload.Request.ID != "tool" })
	if !found || victim.workload.Request.ID != "least-safe" {
		t.Fatalf("selected victim=%v found=%t", victim.workload, found)
	}
	safe := newStreamSession(nil)
	safe.partial = newStreamAggregate(false)
	safe.recordForwardedLocked([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"kept\"}}]}\n"))
	safe.poolPaused = true
	plan, err := safe.poolResumePlan(domain.WorkloadRequest{WorkloadType: "llm.chat", Payload: json.RawMessage(`{"messages":[{"role":"user","content":"q"}],"max_tokens":20}`)}, &domain.ExecutionPlan{Material: json.RawMessage(`{"messages":[{"role":"user","content":"q"}],"max_tokens":20}`)})
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	if err := json.Unmarshal(plan.Material, &body); err != nil {
		t.Fatal(err)
	}
	messages := body["messages"].([]any)
	if messages[len(messages)-1].(map[string]any)["content"] != "kept" {
		t.Fatalf("resume lost delivered prefix: %s", plan.Material)
	}
	if safe.resumePrefixTokens == 0 || safe.resumePrefixTokens != safe.forwardedTokens {
		t.Fatalf("resume did not retain the delivered delta boundary: prefix=%d forwarded=%d", safe.resumePrefixTokens, safe.forwardedTokens)
	}
}

func TestSimpleLLMOvercommitSaveRestorePinnedSlotAndReplayFallback(t *testing.T) {
	var requests []string
	failSave := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests = append(requests, r.URL.RequestURI())
		if failSave && r.URL.Query().Get("action") == "save" {
			http.Error(w, "unsupported", http.StatusNotImplemented)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	adapter := NewHTTPAdapter("llama", "llama", server.Client())
	target := Target{Endpoint: server.URL}
	name := simpleLLMSnapshotName("route", 3)
	if err := adapter.simpleLLMSlotAction(context.Background(), target, "model-a", 3, "save", name); err == nil {
		t.Fatal("unsupported save unexpectedly succeeded")
	}
	if restoreSimpleLLMKV(context.Background(), adapter, target, "model-a", 2, "") {
		t.Fatal("restore should not be attempted without a saved snapshot")
	}
	if len(requests) != 1 || !strings.Contains(requests[0], "/slots/3?action=save") || !strings.Contains(requests[0], "model=model-a") {
		t.Fatalf("slot request was not pinned/proxied: %v", requests)
	}
	failSave = false
	if err := adapter.simpleLLMSlotAction(context.Background(), target, "model-a", 3, "save", name); err != nil {
		t.Fatal(err)
	}
	if !restoreSimpleLLMKV(context.Background(), adapter, target, "model-a", 3, name) {
		t.Fatal("restore failed")
	}
	if !strings.Contains(requests[1], "/slots/3?action=save") || !strings.Contains(requests[2], "/slots/3?action=restore") {
		t.Fatalf("save/restore did not use pinned slot: %v", requests)
	}
	if !strings.HasSuffix(name, ".kv") {
		t.Fatalf("unexpected reusable snapshot name %q", name)
	}
	s := newStreamSession(nil)
	s.partial = newStreamAggregate(false)
	s.recordForwardedLocked([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"replay-prefix\"}}]}\n"))
	s.poolPaused = true
	_, err := s.poolResumePlan(domain.WorkloadRequest{WorkloadType: "llm.chat", Payload: json.RawMessage(`{"messages":[{"role":"user","content":"q"}]}`)}, &domain.ExecutionPlan{Material: json.RawMessage(`{"messages":[{"role":"user","content":"q"}]}`)})
	if err != nil {
		t.Fatalf("fallback replay plan: %v", err)
	}
}

func TestSimpleLLMOvercommitConcurrentJobsUseDistinctSlots(t *testing.T) {
	target := simpleTestTarget("route", "http://127.0.0.1:1", "model", []string{"model"}, 2)
	target.ModelPools["model"] = ModelPool{PoolTokens: 100000, MaxRequestTokens: 100000, Slots: 2}
	m := &Manager{log: quietLogger(), simpleLLM: newSimpleLLMState()}
	candidate := []simpleLLMCandidate{{target: target, slots: 2}}
	req := Requirements{Model: "model", ContextTokens: 200, OutputTokens: 100}
	for _, id := range []string{"one", "two"} {
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: id}}
		if _, _, ok := m.claimSimpleLLMRoute(w, req, candidate, nil, time.Now()); !ok {
			t.Fatalf("claim %s failed", id)
		}
	}
	first, second := m.simpleLLM.running["one"].slotID, m.simpleLLM.running["two"].slotID
	if first < 0 || second < 0 || first == second {
		t.Fatalf("jobs share or lack slots: %d, %d", first, second)
	}
}

func TestSimpleLLMOvercommitNewLargeOutputCeilingNeedsNoHistory(t *testing.T) {
	target := simpleTestTarget("route", "http://127.0.0.1:1", "model", []string{"model"}, 2)
	target.ModelPools["model"] = ModelPool{PoolTokens: 8000, MaxRequestTokens: 8000, Slots: 2}
	m := &Manager{log: quietLogger(), simpleLLM: newSimpleLLMState()}
	request := &domain.Workload{Request: domain.WorkloadRequest{ID: "new-type"}}
	req := Requirements{Model: "model", ContextTokens: 8000, OutputTokens: 7600}
	_, _, ok := m.claimSimpleLLMRoute(request, req, []simpleLLMCandidate{{target: target, slots: 2}}, nil, time.Now())
	if !ok {
		t.Fatal("a new request with a large output ceiling and a short prompt was not admitted without output history")
	}
	// admitted without any history; held at prompt + limit until observed (C27)
	if got := m.simpleLLM.routes["route"].contextTokens; got != 8000 {
		t.Fatalf("admission should hold prompt + output limit until observed, got %d tokens", got)
	}
}

// A route swapped to a model whose warming request ended before the load was
// seen must take that model's next job; it used to refuse it forever (2026-11-22).
func TestSimpleLLMSwapWarmingRequestGoneReleasesTheRoute(t *testing.T) {
	backing := store.NewMemoryStore()
	target := simpleTestTarget("r", "http://127.0.0.1:1", "", []string{"qwen"}, 4)
	m := newSimpleSchedulerManager(t, backing, target)
	m.simpleLLM.mu.Lock()
	m.simpleLLM.routes["r"] = &simpleLLMRouteState{currentModel: "qwen", awaitingLoad: true, failedUntil: make(map[string]time.Time)}
	m.simpleLLM.mu.Unlock()
	createSimpleQueued(t, backing, "w1", "qwen", time.Now(), domain.WorkloadQueued)
	w, _ := backing.GetWorkload(context.Background(), "w1")
	req, err := m.adapters["llamacpp"].Requirements(context.Background(), w.Request)
	if err != nil {
		t.Fatal(err)
	}
	candidates, _ := m.simpleLLMCandidates(context.Background(), w, req)
	if _, _, ok := m.claimSimpleLLMRoute(w, req, candidates, map[string]int{"qwen": 1}, time.Now()); !ok {
		t.Fatal("route stuck awaiting a load whose warming request is gone")
	}
}
