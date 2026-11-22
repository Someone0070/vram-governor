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
	a := simpleLLMCandidate{target: Target{ID: "n-llm-gpu0", Adapter: "llamacpp", AcceleratorID: "n-gpu0"}, slots: 2}
	b := simpleLLMCandidate{target: Target{ID: "n-llm-gpu3", Adapter: "llamacpp", AcceleratorID: "n-gpu3"}, slots: 2}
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
	m.reserveSimpleLLMRouteLocked("qwen", candidates, now)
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
