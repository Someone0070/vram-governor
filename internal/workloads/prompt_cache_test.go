package workloads

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
)

// Acceptance gates (restricted to the authorized source/test paths):
// go test ./internal/... ./cmd/... -count=1 must pass; affinity retains the
// placement/slot, bypasses expensive waits and stale identities, exact replay
// respects TTL/determinism/opt-out/LRU, capability settings require measured
// fit, and fleet counters use real cached tokens. go vet and gofmt must pass.
func prefixRequest(data string) domain.WorkloadRequest {
	b, _ := json.Marshal(map[string]any{"model": "m", "messages": []any{map[string]any{"role": "system", "content": "stable long instructions"}, map[string]any{"role": "user", "content": data}}})
	return domain.WorkloadRequest{Adapter: "llamacpp", WorkloadType: "llm.chat", PrincipalID: "p", Payload: b, QueuePolicy: domain.QueueWait}
}
func TestPrefixAffinityPlacementSlotAndWaitBudget(t *testing.T) {
	m := &Manager{}
	a := NewHTTPAdapter("llamacpp", "llama", nil)
	a.promptCache = &m.promptCache
	target := Target{ID: "b", Adapter: "llamacpp", Models: []string{"m"}, Enabled: true, Slots: 2}
	req := prefixRequest("first")
	body := map[string]any{}
	finish := a.preparePromptCache(req, target, body)
	if body["id_slot"] != 0 || body["cache_prompt"] != true {
		t.Fatalf("first slot: %v", body)
	}
	finish([]byte(`{"usage":{"prompt_tokens":1000,"prompt_tokens_details":{"cached_tokens":500}},"timings":{"prompt_per_second":100}}`), true)
	req = prefixRequest("second")
	next := map[string]any{}
	finish = a.preparePromptCache(req, target, next)
	if next["id_slot"] != 0 {
		t.Fatalf("affinity slot: %v", next)
	}
	// A known long queue must bypass the remembered slot.
	for _, slots := range m.promptCache.busy {
		slots[0].until = time.Now().Add(time.Minute)
	}
	busy := map[string]any{}
	releaseBusy := a.preparePromptCache(req, target, busy)
	if busy["id_slot"] != 1 {
		t.Fatalf("busy affinity slot must not queue: %v", busy)
	}
	releaseBusy(nil, false)
	finish(nil, false)
	now := time.Now()
	other := target
	other.ID = "a"
	estimates := map[string]*targetEstimate{"a": {start: now}, "b": {start: now.Add(time.Second)}}
	selected, wait := m.prefixAffinity(req, []Target{other, target}, estimates, now, now)
	if selected != "b" || !wait {
		t.Fatalf("beneficial affinity: %q %v", selected, wait)
	}
	estimates["b"].start = now.Add(time.Minute)
	selected, wait = m.prefixAffinity(req, []Target{other, target}, estimates, now, now)
	if selected != "" || wait {
		t.Fatal("expensive wait retained affinity")
	}
	estimates["b"].start = now
	target.RuntimeIdentity = "restarted"
	selected, _ = m.prefixAffinity(req, []Target{other, target}, estimates, now, now)
	if selected != "" {
		t.Fatal("stale runtime identity retained affinity")
	}
	metrics := m.CacheMetrics(now, time.Hour)["m"]
	if metrics.Requests != 1 || metrics.PromptTokens != 1000 || metrics.CachedTokens != 500 || metrics.HitShare != .5 || metrics.AffinitySelected != 1 || metrics.AffinityBypassed != 2 {
		t.Fatalf("metrics: %+v", metrics)
	}
}
func TestPrefixHistoryLeadingMessagesCompletionsAndIsolation(t *testing.T) {
	req := prefixRequest("same")
	model, scope, parts, text := cacheRequest(req)
	c := promptCacheState{recent: []prefixSample{{model: model, scope: scope, parts: parts, text: text, at: time.Now(), target: "last"}}}
	_, n, key, ok := c.bestLocked(req, time.Now())
	if !ok || n != len(parts[0])+len(parts[1]) || key != prefixKey(model, scope, parts, "") {
		t.Fatal("longest leading-message prefix not hashed")
	}
	req.PrincipalID = "other"
	if _, _, _, ok := c.bestLocked(req, time.Now()); ok {
		t.Fatal("principal leaked affinity")
	}
	req = domain.WorkloadRequest{Adapter: "llamacpp", WorkloadType: WorkloadTypeCompletion, Payload: json.RawMessage(`{"model":"m","prompt":"shared-prefix-é first"}`)}
	model, scope, _, text = cacheRequest(req)
	c.recent = []prefixSample{{model: model, scope: scope, text: text, at: time.Now()}}
	req.Payload = json.RawMessage(`{"model":"m","prompt":"shared-prefix-é second"}`)
	_, n, _, ok = c.bestLocked(req, time.Now())
	if !ok || n != len("shared-prefix-é ") {
		t.Fatalf("completion LCP: %d", n)
	}
	if commonText("é", "ê") != "" {
		t.Fatal("split UTF-8 prefix")
	}
	if _, _, _, ok = c.bestLocked(req, time.Now().Add(2*time.Hour)); ok {
		t.Fatal("expired prefix retained")
	}
}
func TestPromptCacheExplicitSlotAndFailedRequest(t *testing.T) {
	c := &promptCacheState{}
	a := NewHTTPAdapter("llamacpp", "llama", nil)
	a.promptCache = c
	b := map[string]any{"id_slot": 7}
	finish := a.preparePromptCache(prefixRequest("data"), Target{ID: "t", Slots: 8}, b)
	if b["id_slot"] != 7 {
		t.Fatal("checkpoint slot overwritten")
	}
	finish(nil, false)
	if len(c.recent) != 0 || len(c.buckets) != 0 {
		t.Fatal("failed request counted as cached")
	}
}

func TestPromptMetricsWindowsAndHourlySummary(t *testing.T) {
	now := time.Now().Truncate(time.Minute).Add(30 * time.Second)
	var output bytes.Buffer
	m := &Manager{log: slog.New(slog.NewTextHandler(&output, nil))}
	m.promptCache.metricLocked("m", now.Add(-2*time.Hour)).PromptTokens = 200
	current := m.promptCache.metricLocked("m", now)
	current.PromptTokens = 100
	current.CachedTokens = 60
	if m.CacheMetrics(now, time.Hour)["m"].HitShare != .6 {
		t.Fatal("hourly share")
	}
	if m.CacheMetrics(now, 6*time.Hour)["m"].PromptTokens != 300 {
		t.Fatal("six-hour window")
	}
	m.logCacheSummary(now)
	m.logCacheSummary(now.Add(time.Hour))
	m.logCacheSummary(now.Add(time.Hour + time.Minute))
	if strings.Count(output.String(), "prompt cache hourly summary") != 1 {
		t.Fatalf("hourly logging: %s", output.String())
	}
}

// Chunks of one document share a header inside the user message: the slot that
// last read that header must win, and a slot that has moved on must not.
func TestPrefixAffinityFollowsSharedHeaderWithinMessage(t *testing.T) {
	m := &Manager{}
	a := NewHTTPAdapter("llamacpp", "llama", nil)
	a.promptCache = &m.promptCache
	target := Target{ID: "b", Adapter: "llamacpp", Models: []string{"m"}, Enabled: true, Slots: 4}
	headerA, headerB := strings.Repeat("VIDEO A header ", 40), strings.Repeat("VIDEO B header ", 40)
	run := func(data string) any {
		body := map[string]any{}
		finish := a.preparePromptCache(prefixRequest(data), target, body)
		finish([]byte(`{"usage":{"prompt_tokens":1000},"timings":{"prompt_per_second":100}}`), true)
		return body["id_slot"]
	}
	hold := func(data string) (any, func([]byte, bool)) {
		body := map[string]any{}
		finish := a.preparePromptCache(prefixRequest(data), target, body)
		return body["id_slot"], finish
	}
	// slot 0 reads video A while slot 1 reads video B
	slotA, finishA := hold(headerA + "chunk 1")
	slotB, finishB := hold(headerB + "chunk 1")
	finishA([]byte(`{"usage":{"prompt_tokens":1000},"timings":{"prompt_per_second":100}}`), true)
	finishB([]byte(`{"usage":{"prompt_tokens":1000},"timings":{"prompt_per_second":100}}`), true)
	if slotA == slotB {
		t.Fatalf("concurrent requests shared slot %v", slotA)
	}
	if got := run(headerA + "chunk 2"); got != slotA {
		t.Fatalf("video A chunk went to slot %v, want %v (its header's slot)", got, slotA)
	}
	if got := run(headerB + "chunk 2"); got != slotB {
		t.Fatalf("video B chunk went to slot %v, want %v", got, slotB)
	}
	n := 0
	for _, s := range m.promptCache.recent {
		if s.slot == slotA.(int) {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("slot %v keeps %d samples, want only its latest", slotA, n)
	}
}
