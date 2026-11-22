package workloads

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// A card takes only the jobs its pool holds to the end (prompt plus the
// model's median output), and a finished job's slot refills at once.
func TestSimpleLLMAdmitsWhatFitsAndRefillsOnRelease(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	now := time.Now()
	card := simpleLLMCandidate{target: Target{ID: "n-llm-gpu3", Adapter: "llamacpp", AcceleratorID: "n-gpu3", Models: []string{"qwen"},
		ModelPools: map[string]ModelPool{"qwen": {PoolTokens: 19456, Slots: 4, MaxRequestTokens: 19456, DecodeTPS: 30, PromptTPS: 1000}}}, slots: 4}
	candidates := []simpleLLMCandidate{card}
	m.simpleLLM.mu.Lock()
	// mostly ~3000-token answers with a long tail: the median, not the tail,
	// sizes each reservation
	for i := 0; i < 20; i++ {
		out := 3000
		if i%4 == 0 {
			out = 7900
		}
		m.simpleLLM.recordOutputLocked("qwen", out)
	}
	m.simpleLLM.mu.Unlock()
	job := func(id string) *domain.Workload { return &domain.Workload{Request: domain.WorkloadRequest{ID: id}} }
	// 5000-token prompts, up to 8000 output: each job reserves 5000+3000.
	req := Requirements{Model: "qwen", ContextTokens: 13000, OutputTokens: 8000}
	queued := map[string]int{"qwen": 10}
	for _, id := range []string{"a", "b"} {
		if _, _, ok := m.claimSimpleLLMRoute(job(id), req, candidates, queued, now); !ok {
			t.Fatalf("job %s must fit", id)
		}
	}
	if _, _, ok := m.claimSimpleLLMRoute(job("c"), req, candidates, queued, now); ok {
		t.Fatal("a third 8000-token job does not fit a 19456-token pool")
	}
	m.simpleLLMRelease("a")
	if _, _, ok := m.claimSimpleLLMRoute(job("c"), req, candidates, queued, now); !ok {
		t.Fatal("the freed slot must refill immediately")
	}
	// a lone job always gets the card, even when it exceeds the estimate
	m.simpleLLMRelease("b")
	m.simpleLLMRelease("c")
	big := Requirements{Model: "qwen", ContextTokens: 19000, OutputTokens: 8000}
	if _, _, ok := m.claimSimpleLLMRoute(job("d"), big, candidates, queued, now); !ok {
		t.Fatal("a lone job must get an idle card")
	}
}
