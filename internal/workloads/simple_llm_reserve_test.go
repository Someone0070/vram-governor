package workloads

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestStarvedModelGetsADrainedRoute(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	now := time.Now()
	a := simpleLLMCandidate{target: Target{ID: "n-llm-gpu0", Adapter: "llamacpp", AcceleratorID: "n-gpu0", Models: []string{"gemma", "qwen"}}, slots: 2}
	b := simpleLLMCandidate{target: Target{ID: "n-llm-gpu3", Adapter: "llamacpp", AcceleratorID: "n-gpu3", Models: []string{"gemma", "qwen"}}, slots: 2}
	candidates := []simpleLLMCandidate{a, b}
	job := func(id string) *domain.Workload { return &domain.Workload{Request: domain.WorkloadRequest{ID: id}} }
	gemma, qwen := Requirements{Model: "gemma"}, Requirements{Model: "qwen"}
	queued := map[string]int{"gemma": 50, "qwen": 1}
	// both cards full of gemma
	for i, id := range []string{"g1", "g2", "g3", "g4"} {
		if _, _, ok := m.claimSimpleLLMRoute(job(id), gemma, candidates, queued, now); !ok {
			t.Fatalf("gemma job %d not placed", i)
		}
	}
	if _, _, ok := m.claimSimpleLLMRoute(job("q1"), qwen, candidates, queued, now); ok {
		t.Fatal("qwen cannot be placed while both cards are busy with gemma")
	}
	// the queue policy (preplanSimpleLLMSwaps) reserves a route for the starved
	// model once its wait passes the bound; a failed claim no longer does
	// (two reservers made cards flip-flop, 2026-11-22)
	m.simpleLLM.mu.Lock()
	m.reserveSimpleLLMRouteLocked("qwen", candidates, now, nil)
	m.simpleLLM.mu.Unlock()
	reserved := ""
	for id, state := range m.simpleLLM.routes {
		if state.reservedFor == "qwen" {
			reserved = id
		}
	}
	if reserved == "" {
		t.Fatal("a route must be reserved for the starved model")
	}
	// a gemma slot frees on each card: new gemma work may only use the unreserved card
	m.simpleLLMRelease("g1")
	m.simpleLLMRelease("g3")
	target, _, ok := m.claimSimpleLLMRoute(job("g5"), gemma, candidates, queued, now)
	if !ok || target.ID == reserved {
		t.Fatalf("gemma must keep the unreserved card, got %q ok=%v", target.ID, ok)
	}
	if _, _, ok := m.claimSimpleLLMRoute(job("g6"), gemma, candidates, queued, now); ok {
		t.Fatal("the reserved card must not take new gemma work")
	}
	// drain the reserved card completely, then qwen takes it and the reservation clears
	for id, assignment := range m.simpleLLM.running {
		if assignment.routeID == reserved {
			m.simpleLLMRelease(id)
		}
	}
	target, _, ok = m.claimSimpleLLMRoute(job("q1"), qwen, candidates, queued, now)
	if !ok || target.ID != reserved {
		t.Fatalf("qwen should take the drained card %q, got %q ok=%v", reserved, target.ID, ok)
	}
	if m.simpleLLM.routes[reserved].reservedFor != "" {
		t.Fatal("reservation must clear once the model is placed")
	}
	// stale reservations clear when nobody waits for the model
	m.simpleLLM.routes[reserved].reservedFor = "other"
	m.clearStaleSimpleLLMReservations(map[string]int{"gemma": 3})
	if m.simpleLLM.routes[reserved].reservedFor != "" {
		t.Fatal("stale reservation not cleared")
	}
}

// A card is never reserved for a model it does not serve: the worker's only
// LLM card was held for a model only the 780M node runs and sat idle.
func TestReservationOnlyOnACardThatServesTheModel(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	now := time.Now()
	worker := simpleLLMCandidate{target: Target{ID: "worker-gpu3", Adapter: "llamacpp", AcceleratorID: "w-gpu3", Models: []string{"qwen27", "gemma"}}, slots: 2}
	igpu := simpleLLMCandidate{target: Target{ID: "780m", Adapter: "llamacpp", AcceleratorID: "780m-gpu", Models: []string{"qwen9"}}, slots: 1}
	m.simpleLLM.routes["worker-gpu3"] = &simpleLLMRouteState{currentModel: "qwen27", failedUntil: map[string]time.Time{}}
	m.simpleLLM.routes["780m"] = &simpleLLMRouteState{currentModel: "other", failedUntil: map[string]time.Time{}}
	m.simpleLLM.mu.Lock()
	m.reserveSimpleLLMRouteLocked("qwen9", []simpleLLMCandidate{worker, igpu}, now, nil)
	m.simpleLLM.mu.Unlock()
	if got := m.simpleLLM.routes["worker-gpu3"].reservedFor; got != "" {
		t.Fatalf("worker card reserved for %q, which it does not serve", got)
	}
	if got := m.simpleLLM.routes["780m"].reservedFor; got != "qwen9" {
		t.Fatalf("the 780M should be reserved for qwen9, got %q", got)
	}
}

// An image job skips a card that does not report vision when one does.
func TestImageJobPrefersCardsReportingVision(t *testing.T) {
	yes := true
	vision := simpleLLMCandidate{target: Target{ID: "3090", Models: []string{"g"}, ModelPools: map[string]ModelPool{"g": {PoolTokens: 4096, MaxRequestTokens: 4096, Slots: 2, Vision: &yes}}}}
	unknown := simpleLLMCandidate{target: Target{ID: "780m", Models: []string{"g"}, ModelPools: map[string]ModelPool{"g": {PoolTokens: 4096, MaxRequestTokens: 4096, Slots: 1}}}}
	got := simpleLLMPreferKnownVision([]simpleLLMCandidate{unknown, vision}, Requirements{Model: "g", ImageInput: true})
	if len(got) != 1 || got[0].target.ID != "3090" {
		t.Fatalf("image job candidates = %+v", got)
	}
	if got := simpleLLMPreferKnownVision([]simpleLLMCandidate{unknown}, Requirements{Model: "g", ImageInput: true}); len(got) != 1 {
		t.Fatal("with no card reporting vision nothing is dropped")
	}
	if got := simpleLLMPreferKnownVision([]simpleLLMCandidate{unknown, vision}, Requirements{Model: "g"}); len(got) != 2 {
		t.Fatal("a text job keeps every card")
	}
}

func TestSimpleLLMModelTakesImages(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	no, yes := false, true
	m.targets["a"] = (Target{ID: "a", Adapter: "llamacpp", Enabled: true, Models: []string{"text", "vl"}, ModelPools: map[string]ModelPool{"text": {PoolTokens: 1, MaxRequestTokens: 1, Slots: 1, Vision: &no}, "vl": {PoolTokens: 1, MaxRequestTokens: 1, Slots: 1, Vision: &yes}}})
	if m.simpleLLMModelTakesImages("text") || !m.simpleLLMModelTakesImages("vl") {
		t.Fatal("vision per model wrong")
	}
}
