package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// A card takes only the jobs its pool holds to the end (prompt plus the
// model's 75th-percentile output), and a finished job's slot refills at once.
func TestSimpleLLMAdmitsWhatFitsAndRefillsOnRelease(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	now := time.Now()
	card := simpleLLMCandidate{target: Target{ID: "n-llm-gpu3", Adapter: "llamacpp", AcceleratorID: "n-gpu3", Models: []string{"qwen"},
		ModelPools: map[string]ModelPool{"qwen": {PoolTokens: 19456, Slots: 4, MaxRequestTokens: 19456, DecodeTPS: 30, PromptTPS: 1000}}}, slots: 4}
	candidates := []simpleLLMCandidate{card}
	m.simpleLLM.mu.Lock()
	// mostly ~3000-token answers with a long tail: the 75th percentile sizes each
	// reservation, and one outlier's headroom (p95 - p75) is kept per card
	for i := 0; i < 20; i++ {
		out := 3000
		if i%20 == 0 {
			out = 6000 // one long answer in 20: 3000 tokens of outlier headroom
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

// An overflow retry grows the prompt estimate, but never past what the
// biggest pool can hold beside the output bound.
func TestLargestLLMPromptCapsOverflowRetry(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	m.mu.Lock()
	m.targets = map[string]Target{
		"a": {ID: "a", ModelPools: map[string]ModelPool{"qwen": {PoolTokens: 19456, Slots: 4, MaxRequestTokens: 19456}}},
		"b": {ID: "b", ModelPools: map[string]ModelPool{"qwen": {PoolTokens: 24320, Slots: 3, MaxRequestTokens: 24320}}},
	}
	m.mu.Unlock()
	req := domain.WorkloadRequest{Payload: []byte(`{"model":"qwen"}`), Bounds: domain.WorkloadBounds{MaxOutput: 8000}}
	if got := m.largestLLMPrompt(req); got != 24320-8000 {
		t.Fatalf("largest prompt = %d, want %d", got, 24320-8000)
	}
}

// A 16k-token prompt with an 8000-token output cap still fits a 24k pool:
// the cap is a ceiling, not what the answer needs.
func TestSimpleLLMTargetFitsBigPromptUnderOutputCap(t *testing.T) {
	quadro := Target{ModelPools: map[string]ModelPool{"qwen": {PoolTokens: 24320, Slots: 3, MaxRequestTokens: 24320}}}
	if !simpleLLMTargetFits(quadro, Requirements{Model: "qwen", ContextTokens: 16361 + 8000, OutputTokens: 8000}) {
		t.Fatal("16k prompt must fit a 24k pool")
	}
	if simpleLLMTargetFits(quadro, Requirements{Model: "qwen", ContextTokens: 22000 + 8000, OutputTokens: 8000}) {
		t.Fatal("a 22k prompt leaves no room to answer in a 24k pool")
	}
}

// A model with no demand share waits longer for a card the deeper the other
// queues are (batching instead of swapping a full card every few minutes),
// and never longer than the cap; with shallow queues the bound is unchanged.
func TestSimpleLLMMinorityBound(t *testing.T) {
	base := 2 * time.Minute
	if got := simpleLLMMinorityBound(base, 3, 10, 2); got != base {
		t.Fatalf("shallow queue: %s, want %s", got, base)
	}
	if got := simpleLLMMinorityBound(base, 4, 600, 2); got != simpleLLMMinorityWaitCap {
		t.Fatalf("600 other jobs on 2 cards: %s, want the %s cap", got, simpleLLMMinorityWaitCap)
	}
	if got := simpleLLMMinorityBound(base, 2, 50, 2); got <= base || got >= simpleLLMMinorityWaitCap {
		t.Fatalf("48 other jobs on 2 cards: %s, want between %s and the cap", got, base)
	}
}

// Inline base64 images are not prompt tokens: a 120 KB request with one image
// must not reserve ~30k tokens (qwen3-vl saw ~800, 2026-11-24).
func TestLlamaEstimateExcludesInlineImageBytes(t *testing.T) {
	a := NewHTTPAdapter("llamacpp", "llama", nil)
	image := "data:image/jpeg;base64," + strings.Repeat("QUJD", 30000) // ~120 KB
	payload := []byte(`{"model":"qwen3-vl","max_tokens":300,"messages":[{"role":"user","content":[{"type":"text","text":"` + strings.Repeat("describe the board ", 20) + `"},{"type":"image_url","image_url":{"url":"` + image + `"}}]}]}`)
	req, err := a.Requirements(context.Background(), domain.WorkloadRequest{Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	prompt := req.ContextTokens - req.OutputTokens
	if prompt < imagePromptTokens || prompt > imagePromptTokens+400 {
		t.Fatalf("prompt estimate %d tokens, want ~%d (one image + short text)", prompt, imagePromptTokens)
	}
	if !req.ImageInput {
		t.Fatal("image input not detected")
	}
}

// The per-image prompt cost is learned per model from what llama.cpp
// reports for finished jobs; the prior applies only until then.
func TestSimpleLLMLearnsImagePromptTokens(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	m.simpleLLM.mu.Lock()
	if got := m.simpleLLM.imageTokensLocked("vl"); got != imagePromptTokens {
		t.Fatalf("prior = %d, want %d", got, imagePromptTokens)
	}
	m.simpleLLM.mu.Unlock()
	card := simpleLLMCandidate{target: Target{ID: "r", Adapter: "llamacpp", AcceleratorID: "r-gpu", Models: []string{"vl"},
		ModelPools: map[string]ModelPool{"vl": {PoolTokens: 40000, Slots: 4, MaxRequestTokens: 40000}}}, slots: 4}
	job := func(id string) *domain.Workload { return &domain.Workload{Request: domain.WorkloadRequest{ID: id}} }
	// text 200 tokens + 1 image at the prior; llama.cpp reports 800 in all
	req := Requirements{Model: "vl", ContextTokens: 200 + imagePromptTokens + 300, OutputTokens: 300, ImageCount: 1}
	for i := 0; i < 3; i++ {
		id := fmt.Sprintf("j%d", i)
		if _, _, ok := m.claimSimpleLLMRoute(job(id), req, []simpleLLMCandidate{card}, map[string]int{"vl": 1}, time.Now()); !ok {
			t.Fatalf("job %s not placed", id)
		}
		m.simpleLLM.mu.Lock()
		a := m.simpleLLM.running[id]
		a.actualPrompt = 800
		m.simpleLLM.running[id] = a
		m.simpleLLM.mu.Unlock()
		m.simpleLLMRelease(id)
	}
	m.simpleLLM.mu.Lock()
	defer m.simpleLLM.mu.Unlock()
	if got := m.simpleLLM.imageTokensLocked("vl"); got != 600 {
		t.Fatalf("learned per-image tokens = %d, want 600 (800 reported - 200 text)", got)
	}
}

// When the only card that serves a model is busy with another model, the
// waiting job says so instead of "no eligible route".
func TestSimpleLLMBlockerNamesTheBusyCard(t *testing.T) {
	m := NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), time.Second)
	card := simpleLLMCandidate{target: Target{ID: "worker-llm-gpu3", Adapter: "llamacpp"}, slots: 3}
	m.simpleLLM.routes["worker-llm-gpu3"] = &simpleLLMRouteState{currentModel: "qwen", inFlight: 3, failedUntil: map[string]time.Time{}}
	got := m.simpleLLMBlocker("gemma", "no eligible simple llama.cpp route", card)
	if got != "waiting for a card: worker-llm-gpu3 is running qwen" {
		t.Fatalf("blocker %q", got)
	}
	if got := m.simpleLLMBlocker("gemma", "no eligible simple llama.cpp route"); got != "no eligible simple llama.cpp route" {
		t.Fatalf("without candidates the fallback stays: %q", got)
	}
}

// A paused client's queued jobs stay waiting and are not demand; other
// clients' jobs are scheduled.
func TestPausedPrincipalJobsWaitOthersRun(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	m.SetPausedPrincipals([]string{"bulk", " "})
	if !m.principalPaused("bulk") || m.principalPaused("lan") || m.principalPaused("") {
		t.Fatal("paused set wrong")
	}
	m.SetPausedPrincipals(nil)
	if m.principalPaused("bulk") {
		t.Fatal("resume must clear the pause")
	}
	m.SetPausedPrincipals([]string{"bulk"})
	m.adapters["llamacpp"] = NewHTTPAdapter("llamacpp", "llama", nil)
	m.SetLLMScheduler(LLMSchedulerSimple)
	created := time.Now().Add(-time.Minute)
	payload, _ := json.Marshal(map[string]any{"model": "qwen", "messages": []map[string]string{{"role": "user", "content": "bulk"}}, "max_tokens": 1})
	req := domain.WorkloadRequest{ID: "bulk-1", ItemID: "bulk-1", OwnerID: "home", PrincipalID: "bulk", Plane: domain.PlaneOpenAI, Adapter: "llamacpp", WorkloadType: "llm.chat", Priority: 10, QueuePolicy: domain.QueueWait, Egress: domain.EgressLocalOnly, Payload: payload, CreatedAt: created}
	if _, ok, err := backing.CreateWorkload(context.Background(), &domain.Workload{Request: req, Revision: 1, Status: domain.WorkloadQueued, CreatedAt: created, UpdatedAt: created}); err != nil || !ok {
		t.Fatal(err)
	}
	rows, _ := backing.ListControllerWorkloads(context.Background())
	m.reconcileSimpleLLM(context.Background(), rows)
	got, _ := backing.GetWorkload(context.Background(), "bulk-1")
	if got.Status != domain.WorkloadWaiting || got.Decision.Blocker != pausedPrincipalBlocker {
		t.Fatalf("paused job: status=%s blocker=%q", got.Status, got.Decision.Blocker)
	}
}
