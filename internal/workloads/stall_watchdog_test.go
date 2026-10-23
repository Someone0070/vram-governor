package workloads

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestRouteStallWatchdogUnloadsAndRetriesRunningAttempt(t *testing.T) {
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

	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	m.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", router.Client()))
	target := Target{ID: "router", Adapter: "llamacpp", Endpoint: router.URL, AcceleratorID: "gpu0", Models: []string{"gemma"}, SupportsModelLifecycle: true, Enabled: true, Slots: 2, ModelPools: map[string]ModelPool{"gemma": {PromptTPS: 100, DecodeTPS: 10}}}
	m.RegisterTarget(target)
	if _, _, err := m.ConfigureResidency(context.Background(), target.ID, "gemma", domain.ResidencyHotVRAM, domain.ResidencyAuto, "test", "load-gemma"); err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC()
	work := &domain.Workload{Request: domain.WorkloadRequest{ID: "stuck", OwnerID: "owner", Adapter: "llamacpp", Payload: []byte(`{"model":"gemma"}`), QueuePolicy: domain.QueueWait}, Status: domain.WorkloadRunning, CreatedAt: start, UpdatedAt: start, StartedAt: &start, Plan: &domain.ExecutionPlan{ID: "plan", WorkloadID: "stuck", TargetID: target.ID, Adapter: "llamacpp", Model: "gemma"}, Decision: domain.AdmissionDecision{Admitted: true, TargetID: target.ID}}
	if _, _, err := backing.CreateWorkload(context.Background(), work); err != nil {
		t.Fatal(err)
	}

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
	if unloads.Load() != 1 || loaded.Load() {
		t.Fatalf("unload calls=%d loaded=%t", unloads.Load(), loaded.Load())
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
