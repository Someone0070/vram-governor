package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestRouteStallObserverIgnoresRequestsAbsentFromSlots(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	target := Target{ID: "route-a", Adapter: "llamacpp", ModelPools: map[string]ModelPool{"gemma": {PromptTPS: 100}}}
	base := time.Date(2026, 10, 27, 12, 0, 0, 0, time.UTC)
	if stall := m.observeRouteSlots(target, "gemma", nil, base); stall != nil {
		t.Fatalf("request waiting outside /slots was treated as stalled: %+v", stall)
	}
}

func TestDispatchMetricsUsesRouterMetricsThroughPublicEndpoint(t *testing.T) {
	var slotsCalls atomic.Int64
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			if r.URL.Query().Get("model") != "gemma-4-31b-it" {
				t.Fatalf("metrics model selector=%q", r.URL.Query().Get("model"))
			}
			_, _ = fmt.Fprintln(w, "# TYPE llamacpp:requests_processing gauge")
			_, _ = fmt.Fprintln(w, "llamacpp:requests_processing 1")
		case "/slots":
			slotsCalls.Add(1)
			http.Error(w, "slots should not be needed", http.StatusServiceUnavailable)
		default:
			http.NotFound(w, r)
		}
	}))
	defer router.Close()
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	m.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", router.Client()))
	target := Target{ID: "tunneled-route", Adapter: "llamacpp", Endpoint: router.URL}
	slots, busy, err := m.readRouteDispatchMetrics(context.Background(), target, "gemma-4-31b-it", 2)
	if err != nil || slots != 2 || busy != 1 || slotsCalls.Load() != 0 {
		t.Fatalf("metrics sample slots=%d busy=%d slots_calls=%d err=%v", slots, busy, slotsCalls.Load(), err)
	}
}

func TestRouteStallWatchdogUnloadsAndRetriesRunningAttempt(t *testing.T) {
	backing := store.NewMemoryStore()
	var loaded atomic.Bool
	loaded.Store(true)
	var unloads atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/slots":
			if r.URL.Query().Get("model") != "gemma" {
				t.Errorf("slots model=%q", r.URL.Query().Get("model"))
			}
			_, _ = w.Write([]byte(`[ {"id":0,"is_processing":true,"n_prompt_tokens":458,"n_prompt_tokens_processed":458,"next_token":[{"n_decoded":0}]} ]`))
		case r.Method == http.MethodPost && r.URL.Path == "/models/unload":
			row, err := backing.GetWorkload(context.Background(), "stuck")
			if err == nil && row.Status == domain.WorkloadRunning {
				t.Errorf("unload issued while stalled route still held running work: %+v", row)
			}
			unloads.Add(1)
			loaded.Store(false)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodPost && r.URL.Path == "/models/load":
			loaded.Store(true)
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/models":
			if loaded.Load() {
				_, _ = w.Write([]byte(`{"data":[{"id":"gemma","status":"loaded"}]}`))
			} else {
				_, _ = w.Write([]byte(`{"data":[]}`))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer router.Close()

	m := NewManager(quietLogger(), backing, time.Second)
	m.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", router.Client()))
	target := Target{ID: "router", Adapter: "llamacpp", Endpoint: router.URL, AcceleratorID: "gpu0", Models: []string{"gemma"}, SupportsModelLifecycle: true, Enabled: true, Slots: 2, ModelPools: map[string]ModelPool{"gemma": {PromptTPS: 100, DecodeTPS: 10}}}
	m.RegisterTarget(target)
	if _, _, err := m.ConfigureResidency(context.Background(), target.ID, "gemma", domain.ResidencyHotVRAM, domain.ResidencyAuto, "test", "load-gemma"); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC()
	work := &domain.Workload{Request: domain.WorkloadRequest{ID: "stuck", OwnerID: "owner", Adapter: "llamacpp", InteractiveStream: true, Payload: []byte(`{"model":"gemma"}`), QueuePolicy: domain.QueueWait}, Status: domain.WorkloadRunning, CreatedAt: start, UpdatedAt: start, StartedAt: &start, Plan: &domain.ExecutionPlan{ID: "plan", WorkloadID: "stuck", TargetID: target.ID, Adapter: "llamacpp", Model: "gemma"}, Decision: domain.AdmissionDecision{Admitted: true, TargetID: target.ID}}
	if _, _, err := backing.CreateWorkload(context.Background(), work); err != nil {
		t.Fatal(err)
	}
	m.streamSessions["stuck"] = newStreamSession(func([]byte) error { return nil })

	slots, err := m.readRouteSlots(context.Background(), target, "gemma")
	if err != nil || len(slots) != 1 {
		t.Fatalf("router slots=%+v err=%v", slots, err)
	}
	base := time.Now()
	if stall := m.observeRouteSlots(target, "gemma", slots, base); stall != nil {
		t.Fatal("first sample unexpectedly stalled")
	}
	// 3x the 458 prompt tokens at the measured 100 tok/s route rate, plus the lease TTL.
	stall := m.observeRouteSlots(target, "gemma", slots, base.Add(16*time.Second))
	if stall == nil {
		t.Fatal("stalled production-shaped slot was not detected")
	}
	m.handleRouteStall(context.Background(), *stall, base.Add(16*time.Second))
	row, err := backing.GetWorkload(context.Background(), "stuck")
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != domain.WorkloadQueued || !strings.Contains(row.Error, "stalled: no tokens for") || !strings.Contains(row.Error, "at position 0") {
		t.Fatalf("stalled attempt was not retried: status=%s error=%q", row.Status, row.Error)
	}
	if row.TargetRetryAfter[target.ID].IsZero() {
		t.Fatalf("stalled route was not excluded for retry cooldown: %+v", row.TargetRetryAfter)
	}
	if unloads.Load() != 1 || loaded.Load() {
		t.Fatalf("unload calls=%d loaded=%t", unloads.Load(), loaded.Load())
	}
}

func TestRouteStallDrainIgnoresWatchdogDeclaredJob(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	defer m.Close()
	start := time.Now().UTC()
	work := &domain.Workload{Request: domain.WorkloadRequest{ID: "declared-stalled"}, Status: domain.WorkloadRunning,
		CreatedAt: start, UpdatedAt: start, StartedAt: &start,
		Plan: &domain.ExecutionPlan{ID: "plan", WorkloadID: "declared-stalled", TargetID: "router", Model: "gemma"}}
	if _, _, err := backing.CreateWorkload(context.Background(), work); err != nil {
		t.Fatal(err)
	}
	m.routeStallWatch.stalledJobs = map[string]bool{"declared-stalled": true}
	if err := m.waitRouteModelDrained(context.Background(), "router", "gemma"); err != nil {
		t.Fatalf("drain waited on watchdog-declared stalled workload: %v", err)
	}
}

func TestRouteStallWatchdogForgetsSlotsFromAnEarlierLoad(t *testing.T) {
	// 2026-10-27: Qwen3.8 27B was unloaded with a slot mid-request; an hour
	// later it was reloaded and the first poll found that slot busy again.
	// The stale clock declared it "stalled for 1h2m" and requeued six jobs.
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	target := Target{ID: "router", ModelPools: map[string]ModelPool{"qwen": {PromptTPS: 1500, DecodeTPS: 100}}}
	base := time.Now()
	busy := func(task int64) llamaSlotTelemetry {
		return llamaSlotTelemetry{ID: 0, TaskID: task, Processing: true, PromptTokens: 700, PromptProcessed: 0}
	}
	m.observeRouteSlots(target, "qwen", []llamaSlotTelemetry{busy(1)}, base)
	m.observeRouteSlots(target, "qwen", []llamaSlotTelemetry{busy(1)}, base.Add(2*time.Second))
	if stall := m.observeRouteSlots(target, "qwen", []llamaSlotTelemetry{busy(1)}, base.Add(time.Hour)); stall != nil {
		t.Fatalf("slot from an earlier load stalled at the first poll after reload: %+v", stall)
	}
	// a new request on a slot that was seen recently starts its own clock
	m.observeRouteSlots(target, "qwen", []llamaSlotTelemetry{busy(2)}, base.Add(time.Hour+time.Second))
	if stall := m.observeRouteSlots(target, "qwen", []llamaSlotTelemetry{busy(3)}, base.Add(time.Hour+2*time.Second)); stall != nil {
		t.Fatalf("new request inherited the previous request's clock: %+v", stall)
	}
}

func TestRouteStallWatchdogIgnoresPromptProgressAndIdleSlots(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	target := Target{ID: "router", ModelPools: map[string]ModelPool{"gemma": {PromptTPS: 100, DecodeTPS: 10}}}
	base := time.Now()
	for i := int64(0); i < 8; i++ {
		slot := llamaSlotTelemetry{ID: 0, Processing: true, PromptTokens: 458, PromptProcessed: 100 + i*50, NextToken: []struct {
			Decoded int64 `json:"n_decoded"`
		}{{Decoded: 0}}}
		if stall := m.observeRouteSlots(target, "gemma", []llamaSlotTelemetry{slot}, base.Add(time.Duration(i)*time.Second)); stall != nil {
			t.Fatalf("healthy prompt progress stalled: %+v", stall)
		}
	}
	idle := llamaSlotTelemetry{ID: 1, Processing: false, PromptTokens: 458, PromptProcessed: 458}
	if stall := m.observeRouteSlots(target, "gemma", []llamaSlotTelemetry{idle}, base); stall != nil {
		t.Fatal("initial idle slot stalled")
	}
	if stall := m.observeRouteSlots(target, "gemma", []llamaSlotTelemetry{idle}, base.Add(time.Hour)); stall != nil {
		t.Fatal("idle slot triggered watchdog")
	}
}

func TestRouteStallAfterForwardedBytesFailsWithoutRetry(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	target := Target{ID: "router", Adapter: "llamacpp"}
	start := time.Now().UTC()
	work := &domain.Workload{Request: domain.WorkloadRequest{ID: "forwarded", Adapter: "llamacpp", InteractiveStream: true}, Status: domain.WorkloadRunning, CreatedAt: start, UpdatedAt: start, StartedAt: &start, Plan: &domain.ExecutionPlan{ID: "plan", WorkloadID: "forwarded", TargetID: target.ID, Model: "gemma"}}
	if _, _, err := backing.CreateWorkload(context.Background(), work); err != nil {
		t.Fatal(err)
	}
	session := newStreamSession(func([]byte) error { return nil })
	session.delivered = true
	session.transcript = []byte("data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
	m.streamSessions[work.Request.ID] = session
	failure := m.routeStallWorkloadFailure(work, routeStall{target: target, model: "gemma", position: 0}, &BackendError{TargetID: target.ID, Retryable: true, Message: "stalled at position 0"})
	if !strings.Contains(failure.Error(), "retry would duplicate content") {
		t.Fatalf("post-delivery stall error is unclear: %v", failure)
	}
	if m.retryProviderFailure(context.Background(), work, target, failure) {
		t.Fatal("stream with forwarded bytes was retried")
	}
	m.fail(context.Background(), work, failure.Error())
	latest, err := backing.GetWorkload(context.Background(), work.Request.ID)
	if err != nil {
		t.Fatal(err)
	}
	if latest.Status != domain.WorkloadFailed || !strings.Contains(latest.Error, "retry would duplicate content") {
		t.Fatalf("post-delivery stall did not fail clearly: status=%s error=%q", latest.Status, latest.Error)
	}
}

func TestRouteStallPositionZeroRequeuesToAnotherTargetAndStreamsOnce(t *testing.T) {
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/slots" {
			_, _ = w.Write([]byte(`[]`))
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
			_, _ = w.Write([]byte(`{"data":[{"id":"model"}]}`))
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer first.Close()
	var fallbackCalls atomic.Int32
	fallback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
			_, _ = w.Write([]byte(`{"data":[{"id":"model"}]}`))
			return
		}
		fallbackCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"complete answer\"}}]}\n\ndata: [DONE]\n\n"))
	}))
	defer fallback.Close()

	backing := store.NewMemoryStore()
	m := newStreamAttachmentManager(t, backing)
	firstTarget := m.targetByID("llm")
	firstTarget.Endpoint = first.URL
	m.RegisterTarget(firstTarget)
	if _, err := m.SetModelCapacity(context.Background(), measuredCapacityWithProfile(m.targetByID(firstTarget.ID), "model", 2<<30, 1<<30)); err != nil {
		t.Fatal(err)
	}
	secondTarget := firstTarget
	secondTarget.ID = "fallback"
	secondTarget.Endpoint = fallback.URL
	secondTarget.AcceleratorID = "gpu-fallback"
	m.RegisterTarget(secondTarget)
	if _, err := m.SetModelCapacity(context.Background(), measuredCapacityWithProfile(m.targetByID(secondTarget.ID), "model", 2<<30, 1<<30)); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC()
	row := &domain.Workload{Request: domain.WorkloadRequest{ID: "stall-fallback", OwnerID: "owner", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: json.RawMessage(`{"model":"model","messages":[{"role":"user","content":"question"}],"stream":true}`)}, Status: domain.WorkloadRunning, CreatedAt: start, UpdatedAt: start, StartedAt: &start, Plan: &domain.ExecutionPlan{ID: "plan", WorkloadID: "stall-fallback", TargetID: firstTarget.ID, Adapter: "llamacpp", Model: "model"}, Decision: domain.AdmissionDecision{Admitted: true, TargetID: firstTarget.ID}}
	if _, _, err := backing.CreateWorkload(context.Background(), row); err != nil {
		t.Fatal(err)
	}
	m.handleRouteStall(context.Background(), routeStall{target: firstTarget, model: "model", forFor: 7 * time.Minute, position: 0}, time.Now())
	queued, err := backing.GetWorkload(context.Background(), row.Request.ID)
	if err != nil || queued.Status != domain.WorkloadQueued || queued.TargetRetryAfter[firstTarget.ID].IsZero() {
		t.Fatalf("zero-output stall was not queued with a failed-route cooldown: row=%+v err=%v", queued, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	m.Start(ctx)
	var output strings.Builder
	done := make(chan error, 1)
	go func() {
		result, streamErr := m.RunStream(ctx, row.Request.ID, func(chunk []byte) error { _, writeErr := output.Write(chunk); return writeErr })
		if streamErr == nil && (result == nil || result.Status != domain.WorkloadSucceeded) {
			streamErr = fmt.Errorf("unexpected stream result: %+v", result)
		}
		done <- streamErr
	}()
	select {
	case streamErr := <-done:
		if streamErr != nil {
			t.Fatalf("fallback stream failed: %v; output=%q", streamErr, output.String())
		}
	case <-ctx.Done():
		t.Fatalf("fallback stream did not finish: %v", ctx.Err())
	}
	result, err := backing.GetWorkload(context.Background(), row.Request.ID)
	if err != nil || result.Plan == nil || result.Plan.TargetID != secondTarget.ID || fallbackCalls.Load() != 1 || strings.Count(output.String(), "complete answer") != 1 {
		t.Fatalf("fallback did not serve the complete answer once: target=%+v calls=%d output=%q err=%v", result.Plan, fallbackCalls.Load(), output.String(), err)
	}
}

func TestRouteStallWatchdogSkipsUnloadWhenRouterIsUnreachable(t *testing.T) {
	var unloads atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/models/unload" {
			unloads.Add(1)
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
			_, _ = w.Write([]byte(`{"data":[{"id":"gemma","status":"loaded"}]}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	adapter := NewHTTPAdapter("llamacpp", "llama", router.Client())
	m.RegisterAdapter(adapter)
	target := Target{ID: "router", Adapter: "llamacpp", Endpoint: router.URL, AcceleratorID: "gpu0", Models: []string{"gemma"}, SupportsModelLifecycle: true, Enabled: true, Slots: 1}
	m.RegisterTarget(target)
	if _, _, err := m.ConfigureResidency(context.Background(), target.ID, "gemma", domain.ResidencyHotVRAM, domain.ResidencyAuto, "test", "load-gemma"); err != nil {
		t.Fatal(err)
	}
	router.Close()
	for i := 0; i < 2; i++ {
		m.handleRouteStall(context.Background(), routeStall{target: target, model: "gemma", forFor: time.Minute, position: 0}, time.Now().Add(time.Duration(i)*time.Second))
	}
	residency, err := backing.GetModelResidency(context.Background(), target.ID, "gemma")
	if err != nil {
		t.Fatal(err)
	}
	if residency.ObservedTier != domain.ResidencyHotVRAM || unloads.Load() != 0 {
		t.Fatalf("unreachable route unload was not skipped: residency=%+v unloads=%d", residency, unloads.Load())
	}
}

func TestRouteStallWatchdogQuarantinesSecondStall(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	m.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", nil))
	var loaded atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/models/load" {
			loaded.Store(true)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/models/unload" {
			loaded.Store(false)
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/models" {
			if loaded.Load() {
				_, _ = w.Write([]byte(`{"data":[{"id":"gemma","status":"loaded"}]}`))
			} else {
				_, _ = w.Write([]byte(`{"data":[]}`))
			}
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	target := Target{ID: "router", Adapter: "llamacpp", Endpoint: server.URL, AcceleratorID: "gpu0", Models: []string{"gemma"}, SupportsModelLifecycle: true, Enabled: true, Slots: 1, ModelPools: map[string]ModelPool{"gemma": {PromptTPS: 100}}}
	m.RegisterTarget(target)
	if _, _, err := m.ConfigureResidency(context.Background(), target.ID, "gemma", domain.ResidencyHotVRAM, domain.ResidencyAuto, "test", "load-gemma"); err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	for i := 0; i < 2; i++ {
		stall := routeStall{target: target, model: "gemma", slot: 0, forFor: time.Minute, position: 32}
		m.handleRouteStall(context.Background(), stall, base.Add(time.Duration(i)*time.Minute))
	}
	if !m.routeStallQuarantined(target.ID, "gemma", base.Add(2*time.Minute)) {
		t.Fatal("second stall did not activate quarantine")
	}
	if got := m.Targets()[0].ModelQuarantines["gemma"]; !strings.Contains(got, "route stall quarantine until") {
		t.Fatalf("admin target view missing quarantine: %q", got)
	}
	if _, err := json.Marshal(m.Targets()[0]); err != nil {
		t.Fatal(err)
	}
}

func TestRouteStallWatchdogDetectsPromptReprocessingLoop(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	target := Target{ID: "router", Adapter: "llamacpp", ModelPools: map[string]ModelPool{"gemma": {PromptTPS: 1000}}}
	sample := func(done int64) []llamaSlotTelemetry {
		return []llamaSlotTelemetry{{ID: 0, TaskID: 7, Processing: true, PromptTokens: 2000, PromptProcessed: done}}
	}
	base := time.Now()
	// production gemma-26b loop: the same prompt re-processed from a checkpoint
	// again and again, so the counter rises and falls but never passes 1900
	pattern := []int64{1200, 1900, 300, 1100, 1900, 400, 1500, 1900, 200, 1800, 1900, 600}
	var stall *routeStall
	for i, done := range pattern {
		if got := m.observeRouteSlots(target, "gemma", sample(done), base.Add(time.Duration(i)*time.Second)); got != nil {
			stall = got
			break
		}
	}
	if stall == nil {
		t.Fatal("prompt re-processing loop was counted as progress")
	}
	// a new task on the same slot starts its own progress
	if got := m.observeRouteSlots(target, "gemma", []llamaSlotTelemetry{{ID: 0, TaskID: 8, Processing: true, PromptTokens: 2000, PromptProcessed: 100}}, base.Add(20*time.Second)); got != nil {
		t.Fatal("new task inherited the stalled task's state")
	}
}
