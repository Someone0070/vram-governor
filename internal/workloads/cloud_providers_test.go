package workloads

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/cloudproviders"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func managedCloud(t *testing.T, backing *store.MemoryStore, m *Manager, base string, client *http.Client) (*cloudproviders.Service, domain.CloudProvider) {
	t.Helper()
	t.Setenv("VRAM_SECRETS_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	s := cloudproviders.New(backing, client)
	p := domain.CloudProvider{ID: "cw", BaseURL: base, Label: "CoreWeave", Enabled: true, Slots: 2, DailyCapUSD: 1_000_000, Models: []domain.CloudModel{{LBModel: "gemma", ProviderModel: "provider/gemma", InputUSDPerM: 340000, CachedUSDPerM: 85000, OutputUSDPerM: 680000, ContextLimit: 8192}}}
	p, err := s.Put(context.Background(), p, "hidden-provider-key-1234")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.ConfigureCloudProviders(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if client != nil {
		m.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", client))
	}
	return s, p
}
func cloudWork(id string) *domain.Workload {
	return &domain.Workload{Request: domain.WorkloadRequest{ID: id, Adapter: "llamacpp", WorkloadType: "llm.chat", Egress: domain.EgressAllowed, Payload: json.RawMessage(`{"model":"gemma","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`)}, Status: domain.WorkloadQueued}
}
func cloudCandidates(t *testing.T, m *Manager, w *domain.Workload) ([]simpleLLMCandidate, Requirements) {
	t.Helper()
	a := m.adapters["llamacpp"]
	req, err := a.Requirements(context.Background(), w.Request)
	if err != nil {
		t.Fatal(err)
	}
	candidates, _ := m.simpleLLMCandidates(context.Background(), w, req)
	return candidates, req
}
func TestCloudRoutingLocalPreferenceAndEligibility(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	local := simpleTestTarget("z-local", "http://127.0.0.1:1", "gemma", []string{"gemma"}, 1)
	m := newSimpleSchedulerManager(t, backing, local)
	s, p := managedCloud(t, backing, m, "https://example.invalid/v1", nil)
	first := cloudWork("first")
	candidates, req := cloudCandidates(t, m, first)
	chosen, _, ok := m.claimSimpleLLMRoute(first, req, candidates, nil, time.Now())
	if !ok || chosen.ID != local.ID {
		t.Fatalf("free local did not win: %s", chosen.ID)
	}
	second := cloudWork("second")
	candidates, req = cloudCandidates(t, m, second)
	chosen, _, ok = m.claimSimpleLLMRoute(second, req, candidates, nil, time.Now())
	if !ok || chosen.ID != "cloud-cw" {
		t.Fatalf("full local did not overflow: %s", chosen.ID)
	}
	third := cloudWork("third")
	third.Request.Egress = domain.EgressLocalOnly
	candidates, _ = cloudCandidates(t, m, third)
	for _, c := range candidates {
		if c.target.Cloud {
			t.Fatal("local_only included cloud")
		}
	}
	m.simpleLLMRelease("first")
	m.simpleLLMRelease("second")
	// A real NodeStore with no cloud node must still allow the managed route.
	m.SetNodeStore(backing)
	m.SetCalibrationHold("", "held")
	candidates, _ = cloudCandidates(t, m, first)
	if len(candidates) != 1 || !candidates[0].target.Cloud {
		t.Fatal("cloud required a connected/calibrated node")
	}
	_, _ = backing.AddCloudSpend(ctx, domain.CloudSpend{Day: time.Now().UTC().Format("2006-01-02"), ProviderID: p.ID, SpentMicros: 1_000_000})
	// written behind the service's back: a route reload re-reads spend
	if err := m.ApplyCloudProviders(ctx); err != nil {
		t.Fatal(err)
	}
	candidates, _ = cloudCandidates(t, m, first)
	if len(candidates) != 0 {
		t.Fatal("cap did not exclude cloud")
	}
	_, _ = s.Grant(ctx, p.ID, 1_000_000)
	candidates, _ = cloudCandidates(t, m, first)
	if len(candidates) != 1 {
		t.Fatal("grant did not unblock cloud")
	}
	m.recordProviderFailure(m.targetByID("cloud-cw"), &BackendError{Status: 503, Retryable: true})
	candidates, _ = cloudCandidates(t, m, first)
	if len(candidates) != 0 {
		t.Fatal("backoff did not exclude cloud")
	}
	m.recordProviderSuccess(m.targetByID("cloud-cw"))
	candidates, _ = cloudCandidates(t, m, first)
	if len(candidates) != 1 {
		t.Fatal("success did not clear backoff")
	}
	p.Models[0].ContextLimit = 2
	_, _ = s.Put(ctx, p, "")
	_ = m.ApplyCloudProviders(ctx)
	candidates, _ = cloudCandidates(t, m, first)
	if len(candidates) != 0 {
		t.Fatal("context limit ignored")
	}
	p.Enabled = false
	_, _ = s.Put(ctx, p, "")
	_ = m.ApplyCloudProviders(ctx)
	if m.targetByID("cloud-cw").ID != "" {
		t.Fatal("disabled route still exists")
	}
}

func TestCloudSharedSlotsAcrossModelsAndBackoff(t *testing.T) {
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing)
	s, p := managedCloud(t, backing, m, "https://example.invalid/v1", nil)
	p.Models = append(p.Models, domain.CloudModel{LBModel: "other", ProviderModel: "provider/other", ContextLimit: 4096})
	_, _ = s.Put(context.Background(), p, "")
	_ = m.ApplyCloudProviders(context.Background())
	for i, model := range []string{"gemma", "other", "gemma"} {
		w := cloudWork(fmt.Sprint(i))
		w.Request.Payload = json.RawMessage(fmt.Sprintf(`{"model":%q,"max_tokens":100}`, model))
		cs, req := cloudCandidates(t, m, w)
		_, _, ok := m.claimSimpleLLMRoute(w, req, cs, nil, time.Now())
		if ok != (i < 2) {
			t.Fatalf("shared slots request %d: %t", i, ok)
		}
	}
	target := m.targetByID("cloud-cw")
	for i, want := range []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute} {
		now := time.Now()
		until, ok := m.recordProviderFailure(target, &BackendError{Status: 429, Retryable: true})
		if !ok || until.Sub(now) < want || until.Sub(now) > want+time.Second {
			t.Fatalf("backoff %d = %s", i, until.Sub(now))
		}
	}
	m.recordProviderSuccess(target)
	until, _ := m.recordProviderFailure(target, &BackendError{Status: 503, Retryable: true})
	if time.Until(until) > 31*time.Second {
		t.Fatal("backoff did not reset")
	}
}

func cloudSSE(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprint(w, "data: {\"id\":\"cw-1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n")
	fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":200,\"prompt_tokens_details\":{\"cached_tokens\":400}}}\n\ndata: [DONE]\n\n")
}
func TestCloudRequestRewriteAndSettlement(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "Bearer hidden-provider-key-1234" {
			t.Errorf("bad URL/auth: %s", r.URL.Path)
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["model"] != "provider/gemma" {
			t.Error("model was not mapped")
		}
		for _, k := range []string{"id_slot", "cache_prompt", "return_progress", "n_probs", "slot_id", "samplers", "cache_reuse", "provider", "mirostat", "governor"} {
			if _, ok := body[k]; ok {
				t.Errorf("llama field leaked: %s", k)
			}
		}
		if body["stream"] == true && body["stream_options"].(map[string]any)["include_usage"] != true {
			t.Error("usage option missing")
		}
		cloudSSE(w)
	}))
	defer server.Close()
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing)
	s, p := managedCloud(t, backing, m, server.URL+"/v1/", server.Client())
	a := m.adapters["llamacpp"].(*HTTPAdapter)
	req := cloudWork("sync").Request
	req.Payload = json.RawMessage(`{"model":"gemma","messages":[],"max_tokens":200,"id_slot":1,"cache_prompt":true,"return_progress":true,"n_probs":4,"slot_id":3,"samplers":[],"cache_reuse":12,"provider":"openrouter","mirostat":1,"governor":{}}`)
	target := m.targetByID("cloud-cw")
	h, err := a.Start(context.Background(), req, nil, target)
	if err != nil || h.Performance.CachedTokens != 400 {
		t.Fatalf("sync request: %v", err)
	}
	var emitted strings.Builder
	h, err = a.StartStream(context.Background(), req, nil, target, func(b []byte) error { emitted.Write(b); return nil })
	if err != nil || h.Performance.CachedTokens != 400 || !strings.Contains(emitted.String(), "hello") {
		t.Fatalf("blocking stream: %v", err)
	}
	// Exercise the scheduler's asynchronous production path and durable accounting.
	createSimpleQueued(t, backing, "cloud-async", "gemma", time.Now(), domain.WorkloadQueued)
	w, _ := backing.GetWorkload(context.Background(), "cloud-async")
	w.Request.Egress = domain.EgressAllowed
	_, _ = m.replaceWorkloadCAS(context.Background(), w, workloadStatuses(domain.WorkloadQueued), "")
	m.Start(context.Background())
	result := waitSimpleWorkloads(t, m, []string{"cloud-async"})[0]
	if result.Status != domain.WorkloadSucceeded || result.Execution.Performance.CachedTokens != 400 || result.Plan.CloudProviderID != p.ID || result.Plan.ProviderModel != "provider/gemma" || result.Plan.ActualCostMicros != 374 {
		t.Fatalf("bad cloud outcome: %+v", result)
	}
	spend, _ := backing.GetCloudSpend(context.Background(), time.Now().UTC().Format("2006-01-02"), p.ID)
	if spend.SpentMicros != 374 || spend.CachedTokens != 400 || spend.Requests != 1 {
		t.Fatalf("bad settlement: %+v", spend)
	}
	status, _ := s.Status(context.Background(), p)
	if status.ReservedMicros != 0 {
		t.Fatal("settled reservation leaked")
	}
	encoded, _ := json.Marshal(result)
	if strings.Contains(string(encoded), "hidden-provider-key-1234") {
		t.Fatal("workload exposed API key")
	}
	if calls.Load() != 3 {
		t.Fatalf("unexpected cloud calls: %d", calls.Load())
	}
}

func TestCloudLiveStreamRetryAndNoRetryAfterOutput(t *testing.T) {
	for _, test := range []struct {
		name    string
		status  int
		partial bool
		retry   bool
	}{{"503 before output", 503, false, true}, {"429 before output", 429, false, true}, {"401 goes back to the queue", 401, false, true}, {"402 goes back to the queue", 402, false, true}, {"408", 408, false, false}, {"disconnect after output", 200, true, false}, {"success", 200, false, false}} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int64
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if test.status != 200 {
					http.Error(w, r.Header.Get("Authorization"), test.status)
					return
				}
				if test.partial {
					w.Header().Set("Content-Type", "text/event-stream")
					fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n")
					w.(http.Flusher).Flush()
					return
				}
				cloudSSE(w)
			}))
			defer server.Close()
			backing := store.NewMemoryStore()
			m := newSimpleSchedulerManager(t, backing)
			s, p := managedCloud(t, backing, m, server.URL+"/v1", server.Client())
			createSimpleQueued(t, backing, "stream", "gemma", time.Now(), domain.WorkloadQueued)
			w, _ := backing.GetWorkload(context.Background(), "stream")
			w.Request.Egress = domain.EgressAllowed
			w.Status = domain.WorkloadRunning
			w.CloudAttempts = 1
			w.ExecutionAttempts = 1
			w.Plan = &domain.ExecutionPlan{ID: "p", TargetID: "cloud-cw", CloudProviderID: p.ID, ProviderModel: p.Models[0].ProviderModel}
			w, _ = m.replaceWorkloadCAS(context.Background(), w, workloadStatuses(domain.WorkloadQueued), "")
			if _, ok := s.Reserve(context.Background(), w.Request.ID, p.ID, "gemma", 100, 200); !ok {
				t.Fatal("reserve failed")
			}
			var output strings.Builder
			session := newStreamSession(func(b []byte) error { output.Write(b); return nil })
			result, err := m.executeSimpleLLMStream(context.Background(), w.Request.ID, m.targetByID("cloud-cw"), session)
			if errors.Is(err, errStreamRetry) != test.retry {
				t.Fatalf("retry=%t want %t err=%v status=%s", errors.Is(err, errStreamRetry), test.retry, err, result.Status)
			}
			if test.partial && (output.Len() == 0 || result.Status != domain.WorkloadFailed) {
				t.Fatalf("partial output was retried or accepted: %s %v", result.Status, err)
			}
			if test.status == 200 && !test.partial && (err != nil || result.Status != domain.WorkloadSucceeded || result.Plan.ActualCostMicros != 374) {
				t.Fatalf("live success: %s %v", result.Status, err)
			}
			if test.retry && result.Status != domain.WorkloadWaiting {
				t.Fatal("transient failure was not requeued")
			}
			status, _ := s.Status(context.Background(), p)
			if status.ReservedMicros != 0 {
				t.Fatal("failure leaked reservation")
			}
			data, _ := json.Marshal(result)
			if strings.Contains(string(data), "hidden-provider-key-1234") || err != nil && strings.Contains(err.Error(), "hidden-provider-key-1234") {
				t.Fatal("error reflected key")
			}
			if calls.Load() != 1 {
				t.Fatal("adapter retried internally")
			}
		})
	}
}

func TestCloudAttemptLimitAndAsync503Requeue(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); http.Error(w, "unavailable", 503) }))
	defer server.Close()
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing)
	s, p := managedCloud(t, backing, m, server.URL+"/v1", server.Client())
	createSimpleQueued(t, backing, "async503", "gemma", time.Now(), domain.WorkloadQueued)
	w, _ := backing.GetWorkload(context.Background(), "async503")
	w.Request.Egress = domain.EgressAllowed
	w.Status = domain.WorkloadRunning
	w.CloudAttempts = 1
	w.ExecutionAttempts = 1
	w.Plan = &domain.ExecutionPlan{ID: "p", TargetID: "cloud-cw"}
	w, _ = m.replaceWorkloadCAS(context.Background(), w, workloadStatuses(domain.WorkloadQueued), "")
	_, _ = s.Reserve(context.Background(), w.Request.ID, p.ID, "gemma", 100, 200)
	m.executeSimpleLLM(context.Background(), w.Request.ID, m.targetByID("cloud-cw"))
	w, _ = backing.GetWorkload(context.Background(), w.Request.ID)
	if w.Status != domain.WorkloadWaiting || calls.Load() != 1 {
		t.Fatalf("async503: %+v calls=%d", w, calls.Load())
	}
	status, _ := s.Status(context.Background(), p)
	if status.ReservedMicros != 0 {
		t.Fatal("async failure kept reservation")
	}
	m.recordProviderSuccess(m.targetByID("cloud-cw"))
	candidates, _ := cloudCandidates(t, m, w)
	if len(candidates) != 1 {
		t.Fatal("provider success did not reset retry backoff")
	}
	w.Status = domain.WorkloadRunning
	w.CloudAttempts = 2
	w, _ = m.replaceWorkloadCAS(context.Background(), w, workloadStatuses(domain.WorkloadWaiting), "")
	// Out of cloud attempts: back to the queue for a local route, never cloud again.
	if !m.requeueSimpleLLM(context.Background(), w, m.targetByID("cloud-cw"), &BackendError{Status: 503, Retryable: true}) {
		t.Fatal("job failed instead of falling back to local")
	}
	w, _ = backing.GetWorkload(context.Background(), w.Request.ID)
	m.recordProviderSuccess(m.targetByID("cloud-cw"))
	if candidates, _ := cloudCandidates(t, m, w); len(candidates) != 0 {
		t.Fatal("more than two cloud attempts allowed")
	}
	// Local attempts used up too: now it fails.
	w.Status = domain.WorkloadRunning
	w.ExecutionAttempts = w.CloudAttempts + simpleLLMMaxAttempts
	w, _ = m.replaceWorkloadCAS(context.Background(), w, workloadStatuses(domain.WorkloadWaiting), "")
	if m.requeueSimpleLLM(context.Background(), w, m.targetByID("cloud-cw"), &BackendError{Status: 503, Retryable: true}) {
		t.Fatal("requeued with no attempts left")
	}
}

func TestCloudConcurrencyHalvesOn429AndRecovers(t *testing.T) {
	m := &Manager{}
	target := Target{ID: "cloud-cw", CloudProviderID: "cw", Cloud: true, Slots: 16}
	if n := m.cloudConcurrency(target, "qwen"); n != 16 {
		t.Fatalf("start %d", n)
	}
	m.cloudConcurrencyFailed(target, "qwen", &BackendError{Status: 503})
	if n := m.cloudConcurrency(target, "qwen"); n != 16 {
		t.Fatalf("503 must not shrink concurrency: %d", n)
	}
	m.cloudConcurrencyFailed(target, "qwen", &BackendError{Status: 429})
	m.cloudConcurrencyFailed(target, "qwen", &BackendError{Status: 429})
	if n := m.cloudConcurrency(target, "qwen"); n != 4 {
		t.Fatalf("two 429s: %d, want 4", n)
	}
	if n := m.cloudConcurrency(target, "gemma"); n != 16 {
		t.Fatalf("another model was throttled: %d", n)
	}
	for i := 0; i < 1000 && m.cloudConcurrency(target, "qwen") < 16; i++ {
		m.cloudConcurrencySucceeded(target, "qwen")
	}
	if n := m.cloudConcurrency(target, "qwen"); n != 16 {
		t.Fatalf("did not recover: %d", n)
	}
	for i := 0; i < 20; i++ {
		m.cloudConcurrencyFailed(target, "qwen", &BackendError{Status: 429})
	}
	if n := m.cloudConcurrency(target, "qwen"); n != 1 {
		t.Fatalf("floor: %d", n)
	}
}

func TestCloudDefaultOutputAndLocalCachedUsage(t *testing.T) {
	w := cloudWork("defaults")
	w.Request.Payload = json.RawMessage(`{"model":"gemma","messages":[]}`)
	a := NewHTTPAdapter("llamacpp", "llama", nil)
	req, _ := a.Requirements(context.Background(), w.Request)
	_, output := cloudEstimateTokens(w, req)
	if output != 1024 {
		t.Fatalf("cloud default output = %d", output)
	}
	w.Request.Bounds.MaxOutput = 10
	w.Request.Payload = json.RawMessage(`{"model":"gemma","max_tokens":1000}`)
	req, _ = a.Requirements(context.Background(), w.Request)
	_, output = cloudEstimateTokens(w, req)
	if output != 1000 {
		t.Fatal("cloud reservation used the local pool bound instead of the wire output limit")
	}
	w.Request.Bounds.MaxOutput = 0
	w.Request.Payload = json.RawMessage(`{"model":"gemma","messages":[]}`)
	target := Target{CloudProviderID: "cw", CloudModels: map[string]domain.CloudModel{"gemma": {ProviderModel: "provider/gemma"}}}
	var body map[string]any
	_ = json.Unmarshal(w.Request.Payload, &body)
	if err := rewriteCloudBody(target, w.Request, body); err != nil || body["max_tokens"] != 1024 {
		t.Fatal("default output was not bounded on the wire")
	}
	for _, raw := range []string{`{"usage":{"prompt_tokens":10,"prompt_tokens_details":{"cached_tokens":4}}}`, `{"usage":{"prompt_tokens":10},"timings":{"cache_n":4}}`} {
		perf := executionPerformanceWithElapsed(time.Second, 0, []byte(raw), "local")
		if perf.CachedTokens != 4 {
			t.Fatal("local cached token measurement missing")
		}
	}
}

func TestCloudDisabledModelGetsNoRequests(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing)
	s, p := managedCloud(t, backing, m, "https://example.invalid/v1", nil)
	if candidates, _ := cloudCandidates(t, m, cloudWork("on")); len(candidates) != 1 {
		t.Fatalf("enabled model not routable: %d", len(candidates))
	}
	p.Models[0].Disabled = true
	if _, err := s.Put(ctx, p, ""); err != nil {
		t.Fatal(err)
	}
	if err := m.ApplyCloudProviders(ctx); err != nil {
		t.Fatal(err)
	}
	if candidates, _ := cloudCandidates(t, m, cloudWork("off")); len(candidates) != 0 {
		t.Fatal("disabled model still routable")
	}
	if s.Available(ctx, p.ID, "gemma", 100, 100) {
		t.Fatal("disabled model still passes the spend gate")
	}
	stored, _ := s.Get(ctx, p.ID)
	if len(stored.Models) != 1 || !stored.Models[0].Disabled || stored.Models[0].ProviderModel != "provider/gemma" {
		t.Fatal("disabling lost the mapping")
	}
}

// A 402 (billing) is about the account: the job goes back to the queue for a
// local route and the provider pauses with the reason on its status.
func TestCloudPaymentRequiredRequeuesAndPausesProvider(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); http.Error(w, "insufficient credits", 402) }))
	defer server.Close()
	backing := store.NewMemoryStore()
	m := newSimpleSchedulerManager(t, backing)
	s, p := managedCloud(t, backing, m, server.URL+"/v1", server.Client())
	createSimpleQueued(t, backing, "billing", "gemma", time.Now(), domain.WorkloadQueued)
	w, _ := backing.GetWorkload(context.Background(), "billing")
	w.Request.Egress = domain.EgressAllowed
	w.Status = domain.WorkloadRunning
	w.CloudAttempts, w.ExecutionAttempts = 1, 1
	w.Plan = &domain.ExecutionPlan{ID: "p", TargetID: "cloud-cw"}
	w, _ = m.replaceWorkloadCAS(context.Background(), w, workloadStatuses(domain.WorkloadQueued), "")
	_, _ = s.Reserve(context.Background(), w.Request.ID, p.ID, "gemma", 100, 200)
	m.executeSimpleLLM(context.Background(), w.Request.ID, m.targetByID("cloud-cw"))
	w, _ = backing.GetWorkload(context.Background(), w.Request.ID)
	if w.Status != domain.WorkloadWaiting || calls.Load() != 1 {
		t.Fatalf("402 must requeue, not fail: status=%s err=%q calls=%d", w.Status, w.Error, calls.Load())
	}
	if s.Available(context.Background(), p.ID, "gemma", 100, 100) {
		t.Fatal("provider not paused after 402")
	}
	status, _ := s.Status(context.Background(), p)
	if status.Ready || !strings.Contains(status.NotReadyReason, "payment required") || !strings.Contains(status.NotReadyReason, "paused until") {
		t.Fatalf("status reason: ready=%v %q", status.Ready, status.NotReadyReason)
	}
	s.Pause(p.ID, "x", time.Now().Add(-time.Second)) // pause over
	if !s.Available(context.Background(), p.ID, "gemma", 100, 100) {
		t.Fatal("provider did not come back after the pause")
	}
}
