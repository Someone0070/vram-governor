package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestPhase4bRuntimeRecoveryEvidence(t *testing.T) {
	for _, tc := range []struct {
		name     string
		targets  []string
		aged     bool
		wantFail bool
	}{
		{"all candidates", []string{"a", "b", "c"}, false, true},
		{"same target is not exhaustion", []string{"a", "a", "c"}, false, false},
		{"probe had time to clear", []string{"a", "b", "c"}, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backing := store.NewMemoryStore()
			m := NewManager(quietLogger(), backing, time.Minute)
			defer m.Close()
			for _, id := range []string{"a", "b", "c"} {
				m.runtimeRecoveries.Store(id, runtimeRecovery{at: time.Now(), duration: runtimeFailureProbeCadence + runtimeFailureProbeTimeout})
				m.RegisterTarget(Target{ID: id, Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, ResidentModels: []string{"model"}})
			}
			w := &domain.Workload{Request: domain.WorkloadRequest{ID: "stream", OwnerID: "u", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"model"}`)}}
			s := newStreamSession(nil)
			for i, id := range []string{"a", "b", "c"} {
				s.runtimeAttempts = append(s.runtimeAttempts, streamRuntimeAttempt{Attempt: i + 1, Target: id, At: time.Now().Add(-time.Minute), Pending: true})
			}
			for i, id := range tc.targets {
				w.ExecutionAttempts = len(tc.targets) + i + 1
				exhausted, err := m.streamRuntimeExhausted(context.Background(), w, m.targetByID(id), s, io.ErrUnexpectedEOF, false)
				if err != nil {
					t.Fatal(err)
				}
				if i < 2 && exhausted != nil {
					t.Fatalf("stopped before all candidates: %v", exhausted)
				}
				if i == 2 {
					if (exhausted != nil) != tc.wantFail {
						t.Fatalf("exhausted=%v want=%t", exhausted, tc.wantFail)
					}
					if exhausted != nil {
						for _, id := range []string{"a", "b", "c"} {
							if !strings.Contains(exhausted.Error(), "on "+id+" at") {
								t.Errorf("attempt missing from %v", exhausted)
							}
						}
					}
				}
				if tc.aged && i == 0 {
					s.runtimeAttempts[len(s.runtimeAttempts)-1].At = time.Now().Add(-runtimeFailureProbeCadence - runtimeFailureProbeTimeout - time.Millisecond)
				}
			}
		})
	}
}

func TestPhase4bRuntimeEvidenceSurvivesControllerRestart(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	defer m.Close()
	targets := []Target{{ID: "a", Adapter: "llamacpp", Enabled: true}, {ID: "b", Adapter: "llamacpp", Enabled: true}}
	for _, target := range targets {
		m.RegisterTarget(target)
		m.runtimeRecoveries.Store(target.ID, runtimeRecovery{at: time.Now(), duration: runtimeFailureProbeCadence + runtimeFailureProbeTimeout})
	}
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "stream", OwnerID: "u", Adapter: "llamacpp"}, ExecutionAttempts: 3}
	initial := newStreamSession(nil)
	for i, target := range targets {
		initial.runtimeAttempts = append(initial.runtimeAttempts, streamRuntimeAttempt{Attempt: i + 1, Target: target.ID, At: time.Now().Add(-time.Minute), Pending: true})
	}
	if exhausted, err := m.streamRuntimeExhausted(context.Background(), w, targets[0], initial, io.EOF, false); exhausted != nil || err != nil {
		t.Fatalf("first failure: %v %v", exhausted, err)
	}
	restarted := NewManager(quietLogger(), backing, time.Second)
	defer restarted.Close()
	for _, target := range targets {
		restarted.RegisterTarget(target)
		restarted.runtimeRecoveries.Store(target.ID, runtimeRecovery{at: time.Now(), duration: runtimeFailureProbeCadence + runtimeFailureProbeTimeout})
	}
	w.ExecutionAttempts = 4
	exhausted, err := restarted.streamRuntimeExhausted(context.Background(), w, targets[1], newStreamSession(nil), io.ErrUnexpectedEOF, false)
	if err != nil || exhausted == nil || !strings.Contains(exhausted.Error(), "attempt 3 on a") || !strings.Contains(exhausted.Error(), "attempt 4 on b") {
		t.Fatalf("restart forgot evidence: %v %v", exhausted, err)
	}
}

func TestPhase4bRuntimeFailureFinalizer(t *testing.T) {
	for _, tc := range []struct {
		name, event    string
		failure        error
		marked, unsafe bool
	}{
		{name: "EOF", failure: io.EOF},
		{name: "reset", failure: syscall.ECONNRESET},
		{name: "not loaded", failure: &BackendError{Status: 400, Message: "model is not loaded"}},
		{name: "loading", failure: &BackendError{Status: 400, Message: "loading model"}},
		{name: "502", failure: &BackendError{Status: 502, Message: "bad gateway"}},
		{name: "503", failure: &BackendError{Status: 503, Message: "unavailable"}},
		{name: "504", failure: &BackendError{Status: 504, Message: "gateway timeout"}},
		{name: "runtime marked failed", failure: errors.New("runtime failed"), marked: true},
		{name: "observed failure", failure: errLocalStreamFailed},
		{name: "tool delta", failure: io.EOF, event: `{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"tool","arguments":"{"}}]}}]}`, unsafe: true},
		{name: "responses tool delta", failure: io.EOF, event: `{"type":"response.function_call_arguments.delta","delta":"{"}`, unsafe: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backing := store.NewMemoryStore()
			m := NewManager(quietLogger(), backing, time.Second)
			defer m.Close()
			adapter := NewHTTPAdapter("llamacpp", "llama", nil)
			m.RegisterAdapter(adapter)
			a := Target{ID: "a", Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, ResidentModels: []string{"model"}}
			b := a
			b.ID = "b"
			b.CompanionAcceleratorIDs = []string{"gpu2", "gpu3"}
			b.NodeID = "other-node"
			m.RegisterTarget(a)
			m.RegisterTarget(b)
			w, _, err := backing.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: "stream", OwnerID: "u", Plane: domain.PlaneOpenAI, RequestFingerprint: "fingerprint", Adapter: "llamacpp", InteractiveStream: true, Payload: json.RawMessage(`{"model":"model","messages":[{"role":"user","content":"question"}]}`)}, Status: domain.WorkloadRunning, Plan: &domain.ExecutionPlan{ID: "p", TargetID: "a"}, ExecutionAttempts: 1})
			if err != nil {
				t.Fatal(err)
			}
			s := newStreamSession(nil)
			event := tc.event
			if event == "" {
				event = `{"choices":[{"index":0,"delta":{"content":"prefix "}}]}`
			}
			chunk := []byte("data: " + event + "\n\n")
			s.recordForwardedLocked(chunk)
			s.transcript = chunk
			s.delivered = true
			s.segmentDelivered = true
			if tc.marked {
				m.markRuntimeFailed(a)
			}
			result, err := m.endStreamFailure(context.Background(), w, a, nil, s, adapter, nil, tc.failure, nil)
			if tc.unsafe {
				if !errors.Is(err, ErrUnsafeToolResume) || result.Status != domain.WorkloadFailed {
					t.Fatalf("unsafe tools replayed: %+v %v", result, err)
				}
			} else {
				if !errors.Is(err, errStreamRetry) || result.Status != domain.WorkloadQueued || result.ResumeDelivered == nil || !s.poolPaused {
					t.Fatalf("lost attached prefix: %+v %v", result, err)
				}
			}
			if !m.runtimeUnavailable(a) || m.runtimeUnavailable(b) {
				t.Fatal("failed target gate affected the wrong placement")
			}
		})
	}
}

func TestPhase4bCandidatesIncludeLoadableCardSets(t *testing.T) {
	m := NewManager(quietLogger(), store.NewMemoryStore(), time.Second)
	defer m.Close()
	for _, target := range []Target{
		{ID: "hot", Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, ResidentModels: []string{"model"}},
		{ID: "loadable", NodeID: "another-node", AcceleratorID: "card-1", CompanionAcceleratorIDs: []string{"card-2"}, Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, SupportsModelLifecycle: true},
		{ID: "wrong-model", Adapter: "llamacpp", Enabled: true, Models: []string{"other"}},
		{ID: "disabled", Adapter: "llamacpp", Models: []string{"model"}},
		{ID: "small-context", Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, ResidentModels: []string{"model"}, ContextLimit: 10},
	} {
		m.RegisterTarget(target)
	}
	m.markRuntimeFailed(m.targetByID("hot"))
	w := &domain.Workload{Request: domain.WorkloadRequest{Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"model"}`), Bounds: domain.WorkloadBounds{ContextTokens: 100}}}
	candidates := m.streamRuntimeCandidates(w)
	if len(candidates) != 2 || !candidates["hot"] || !candidates["loadable"] {
		t.Fatalf("candidates=%v", candidates)
	}
}

func TestPhase4bNodeLossWaitsForDifferentPlacements(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	defer m.Close()
	m.SetNodeStore(backing)
	adapter := NewHTTPAdapter("llamacpp", "llama", nil)
	m.RegisterAdapter(adapter)
	targets := []Target{{ID: "a", NodeID: "node-a", Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, ResidentModels: []string{"model"}}, {ID: "b", NodeID: "node-b", Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, ResidentModels: []string{"model"}}}
	for _, target := range targets {
		m.RegisterTarget(target)
		if _, err := backing.UpsertNode(ctx, &domain.Node{ID: target.NodeID, Observed: domain.Observed{Connectivity: domain.ConnectivityLost}}); err != nil {
			t.Fatal(err)
		}
	}
	row, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "lost-stream", OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, Payload: json.RawMessage(`{"model":"model","messages":[{"role":"user","content":"question"}]}`)}, Status: domain.WorkloadRunning, ExecutionAttempts: 1, Plan: &domain.ExecutionPlan{ID: "pa", TargetID: "a"}})
	if err != nil {
		t.Fatal(err)
	}
	s := newStreamSession(nil)
	s.transcript = []byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"prefix \"}}]}\n\n")
	s.recordForwardedLocked(s.transcript)
	s.delivered = true
	row, err = m.endStreamFailure(ctx, row, targets[0], nil, s, adapter, nil, errRunningNodeLost, nil)
	if !errors.Is(err, errStreamRetry) || row.Status != domain.WorkloadQueued {
		t.Fatalf("first node loss: %+v %v", row, err)
	}
	row.Status = domain.WorkloadRunning
	row.ExecutionAttempts = 2
	row.Plan = &domain.ExecutionPlan{ID: "pb", TargetID: "b"}
	row, err = backing.UpdateWorkload(ctx, row)
	if err != nil {
		t.Fatal(err)
	}
	row, err = m.endStreamFailure(ctx, row, targets[1], nil, s, adapter, nil, errRunningNodeLost, nil)
	if !errors.Is(err, errStreamRetry) || row.Status != domain.WorkloadQueued {
		t.Fatalf("node loss did not wait for probes: %+v %v", row, err)
	}
	for _, target := range targets {
		m.runtimeRecoveries.Store(target.ID, runtimeRecovery{duration: time.Second})
		value, _ := m.runtimeFailures.Load(target.ID)
		fault := value.(*runtimeFailure)
		fault.since = time.Now().Add(-time.Minute)
		fault.probed.Store(true)
	}
	exhausted, err := m.streamRuntimeWaitExhausted(ctx, row)
	if err != nil || exhausted == nil || !strings.Contains(exhausted.Error(), "attempt 1 on a") || !strings.Contains(exhausted.Error(), "attempt 2 on b") {
		t.Fatalf("no timeout evidence: %v %v", exhausted, err)
	}
	for _, target := range targets {
		if !m.runtimeUnavailable(target) {
			t.Errorf("lost target %s was not gated", target.ID)
		}
	}
}

func TestSinglePlacementStreamRuntimeRecovery(t *testing.T) {
	for _, phase := range []string{"restart", "not-loaded", "loading", "503", "repeated"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var healthy, loaded atomic.Bool
			healthy.Store(true)
			loaded.Store(true)
			var loads, attempts atomic.Int32
			var mu sync.Mutex
			var resumed map[string]any
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/models":
					if !healthy.Load() {
						http.Error(w, "router restarting", 503)
						return
					}
					status := "unloaded"
					if loaded.Load() {
						status = "loaded"
					}
					fmt.Fprintf(w, "{\"data\":[{\"id\":\"model\",\"status\":{\"value\":%q}}]}", status)
					return
				case "/models/load":
					loads.Add(1)
					loaded.Store(true)
					io.WriteString(w, "{}")
					return
				case "/slots":
					io.WriteString(w, "[]")
					return
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					http.Error(w, err.Error(), 400)
					return
				}
				attempt := attempts.Add(1)
				if attempt == 1 && phase != "restart" && phase != "repeated" {
					loaded.Store(false)
					healthy.Store(false)
					status, message := 400, "model is not loaded"
					if phase == "loading" {
						message = "loading model"
					}
					if phase == "503" {
						status = 503
						message = "loading model"
					}
					http.Error(w, message, status)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				if attempt == 1 {
					healthy.Store(false)
					io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"prefix \"}}]}\n\n")
					return
				}
				mu.Lock()
				resumed = body
				mu.Unlock()
				if phase == "repeated" {
					healthy.Store(false)
					io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"again\"}}]}\n\n")
					return
				}
				text := "prefix suffix"
				if phase == "restart" {
					text = "suffix"
				}
				fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\ndata: [DONE]\n\n", text)
			}))
			defer backend.Close()
			backing := store.NewMemoryStore()
			m := newStreamAttachmentManager(t, backing)
			m.managerCtx, m.managerCancel = context.WithCancel(ctx)
			target := m.targetByID("llm")
			target.Endpoint = backend.URL
			target.SupportsModelLifecycle = true
			target.Capabilities.SupportsModelLifecycle = true
			target.Capabilities.Version = domain.CapabilityContractVersion
			target.ResidentModels = []string{"model"}
			m.RegisterTarget(target)
			if _, err := m.SetModelCapacity(ctx, measuredCapacityWithProfile(m.targetByID(target.ID), "model", 2<<30, 1<<30)); err != nil {
				t.Fatal(err)
			}
			payload, _ := json.Marshal(map[string]any{"model": "model", "messages": []map[string]string{{"role": "user", "content": "question"}}, "max_tokens": 100, "stream": true})
			row, _, err := m.Submit(ctx, domain.WorkloadRequest{ID: "recover", OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: payload})
			if err != nil || row.Status != domain.WorkloadRunning {
				t.Fatalf("submit: %+v %v", row, err)
			}
			var output strings.Builder
			type result struct {
				row *domain.Workload
				err error
			}
			done := make(chan result, 1)
			go func() {
				row, err := m.RunStream(ctx, "recover", func(b []byte) error { _, err := output.Write(b); return err })
				done <- result{row, err}
			}()
			waitPoolStream(t, func() bool { row, _ := backing.GetWorkload(ctx, "recover"); return row.Status == domain.WorkloadQueued })
			m.reconcile(ctx)
			waitPoolStream(t, func() bool {
				value, ok := m.runtimeFailures.Load(target.ID)
				return ok && value.(*runtimeFailure).probed.Load()
			})
			select {
			case got := <-done:
				t.Fatalf("failed before recovery: %+v %v", got.row, got.err)
			default:
			}
			if phase != "restart" && phase != "repeated" {
				residency, err := backing.GetModelResidency(ctx, target.ID, "model")
				if err != nil || residency.ObservedTier != domain.ResidencyColdDisk {
					t.Fatalf("not marked cold: %+v %v", residency, err)
				}
			}
			healthy.Store(true)
			waitPoolStream(t, func() bool { m.probeFailedRuntimes(ctx); return !m.runtimeUnavailable(target) })
			m.reconcile(ctx)
			for attempts.Load() < 2 && ctx.Err() == nil {
				m.reconcile(ctx)
				time.Sleep(time.Millisecond)
			}
			if attempts.Load() < 2 {
				row, _ := backing.GetWorkload(context.Background(), "recover")
				t.Fatalf("no resumed admission: loads=%d row=%+v", loads.Load(), row)
			}
			select {
			case got := <-done:
				if phase == "repeated" {
					if got.err == nil || got.row.Status != domain.WorkloadFailed || !strings.Contains(got.err.Error(), "attempt 1 on llm") || !strings.Contains(got.err.Error(), "attempt 2 on llm") {
						t.Fatalf("recovered failure not exhausted: %+v %v", got.row, got.err)
					}
					return
				}
				if got.err != nil || got.row.Status != domain.WorkloadSucceeded {
					t.Fatalf("resume: %+v %v", got.row, got.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			aggregate := newStreamAggregate(false)
			for _, line := range strings.Split(output.String(), "\n") {
				if data, ok := strings.CutPrefix(line, "data: "); ok {
					aggregate.add([]byte(data))
				}
			}
			raw, err := aggregate.result()
			if err != nil {
				t.Fatal(err)
			}
			var answer struct {
				Choices []struct{ Message struct{ Content string } }
			}
			if err := json.Unmarshal(raw, &answer); err != nil || len(answer.Choices) != 1 || answer.Choices[0].Message.Content != "prefix suffix" {
				t.Fatalf("duplicated or missing output: %s (%s)", raw, output.String())
			}
			if phase == "restart" {
				mu.Lock()
				defer mu.Unlock()
				messages := resumed["messages"].([]any)
				last := messages[len(messages)-1].(map[string]any)
				if last["role"] != "assistant" || last["content"] != "prefix " {
					t.Fatalf("lost prefill: %+v", resumed)
				}
			} else if loads.Load() == 0 {
				t.Fatal("normal load path was not used")
			}
		})
	}
}

func TestRuntimeRecoveryMeasuredWait(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Minute)
	defer m.Close()
	target := Target{ID: "a", Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, ResidentModels: []string{"model"}}
	m.RegisterTarget(target)
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "stream", OwnerID: "u", Adapter: "llamacpp", Payload: json.RawMessage("{\"model\":\"model\"}")}, ExecutionAttempts: 1}
	measured := 12 * time.Second
	if err := backing.AppendCapability(ctx, capability.Record{ID: "load", Kind: "load", At: time.Now(), Load: &capability.LoadObservation{TargetID: target.ID, Model: "model", Cards: []string{"gpu"}, Outcome: "loaded", WallSeconds: measured.Seconds()}}); err != nil {
		t.Fatal(err)
	}
	m.markRuntimeFailed(target)
	value, _ := m.runtimeFailures.Load(target.ID)
	fault := value.(*runtimeFailure)
	m.markRuntimeFailed(target)
	again, _ := m.runtimeFailures.Load(target.ID)
	if again != value {
		t.Fatal("concurrent stream failures reset the outage clock")
	}
	s := newStreamSession(nil)
	if exhausted, err := m.streamRuntimeExhausted(ctx, w, target, s, io.EOF, false); exhausted != nil || err != nil {
		t.Fatalf("initial failure exhausted: %v %v", exhausted, err)
	}
	fault.since = time.Now().Add(-measured - measured)
	if exhausted, err := m.streamRuntimeWaitExhausted(ctx, w); exhausted != nil || err != nil {
		t.Fatalf("expired before a probe: %v %v", exhausted, err)
	}
	fault.probed.Store(true)
	fault.since = time.Now().Add(-measured / 2)
	if exhausted, err := m.streamRuntimeWaitExhausted(ctx, w); exhausted != nil || err != nil {
		t.Fatalf("ignored measured load: %v %v", exhausted, err)
	}
	fault.since = time.Now().Add(-measured - measured)
	fault.probing.Store(true)
	if exhausted, err := m.streamRuntimeWaitExhausted(ctx, w); exhausted != nil || err != nil {
		t.Fatalf("expired during a probe: %v %v", exhausted, err)
	}
	fault.probing.Store(false)
	exhausted, err := m.streamRuntimeWaitExhausted(ctx, w)
	if err != nil || exhausted == nil || !strings.Contains(exhausted.Error(), "attempt 1 on a") {
		t.Fatalf("missing measured expiry: %v %v", exhausted, err)
	}
	// Recovery history replaces the fallback, rather than the old probe cadence.
	m.runtimeRecoveries.Store(target.ID, runtimeRecovery{at: time.Now(), duration: measured + measured + measured})
	if exhausted, err := m.streamRuntimeWaitExhausted(ctx, w); exhausted != nil || err != nil {
		t.Fatalf("ignored slower measured recovery: %v %v", exhausted, err)
	}
	w.ExecutionAttempts++
	if exhausted, err := m.streamRuntimeExhausted(ctx, w, target, s, io.EOF, true); exhausted != nil || err != nil {
		t.Fatalf("counted attempt on still-failed runtime: %v %v", exhausted, err)
	}
	// A healthy candidate keeps the client waiting for admission.
	m.runtimeRecoveries.Store(target.ID, runtimeRecovery{duration: measured})
	target.ID = "b"
	m.RegisterTarget(target)
	if exhausted, err := m.streamRuntimeWaitExhausted(ctx, w); exhausted != nil || err != nil {
		t.Fatalf("failed with healthy candidate: %v %v", exhausted, err)
	}
	m.markRuntimeFailed(target)
	b, _ := m.runtimeFailures.Load(target.ID)
	b.(*runtimeFailure).since = fault.since
	b.(*runtimeFailure).probed.Store(true)
	if exhausted, err := m.streamRuntimeWaitExhausted(ctx, w); exhausted != nil || err != nil {
		t.Fatalf("invented bound for unknown runtime: %v %v", exhausted, err)
	}
	// The first candidate has exhausted its measured outage; the second
	// recovered but has just failed again, so both have had an opportunity.
	m.runtimeRecoveries.Store(target.ID, runtimeRecovery{duration: measured})
	b.(*runtimeFailure).since = time.Now()
	b.(*runtimeFailure).probed.Store(false)
	s.runtimeAttempts = append(s.runtimeAttempts, streamRuntimeAttempt{Attempt: 3, Target: target.ID, At: time.Now(), Error: "failed after recovery"})
	payload, _ := json.Marshal(s.runtimeAttempts)
	if err := backing.AppendAuditEvent(ctx, &domain.AuditEvent{ID: "mixed-failure", Timestamp: time.Now(), OwnerID: "u", WorkloadID: "stream", Type: "workload.stream_runtime_failed", Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if exhausted, err := m.streamRuntimeWaitExhausted(ctx, w); err != nil || exhausted == nil || !strings.Contains(exhausted.Error(), "attempt 3 on b") {
		t.Fatalf("retried recovered placement forever: %v %v", exhausted, err)
	}
}

func TestRuntimeProbeRecoveryHistoryIsDurable(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") }))
	defer server.Close()
	m := NewManager(quietLogger(), backing, time.Minute)
	defer m.Close()
	target := Target{ID: "router", Adapter: "llamacpp", Endpoint: server.URL, Enabled: true}
	m.RegisterTarget(target)
	m.markRuntimeFailed(target)
	value, _ := m.runtimeFailures.Load(target.ID)
	fault := value.(*runtimeFailure)
	fault.since = time.Now().Add(-time.Minute)
	m.probeFailedRuntimes(ctx)
	waitPoolStream(t, func() bool { return !m.runtimeUnavailable(target) })
	measured, err := m.runtimeRecoveryWindow(ctx, target.ID, "model")
	if err != nil || measured < time.Minute {
		t.Fatalf("unmeasured recovery: %v %v", measured, err)
	}
	restarted := NewManager(quietLogger(), backing, time.Minute)
	defer restarted.Close()
	restored, err := restarted.runtimeRecoveryWindow(ctx, target.ID, "model")
	if err != nil || restored != measured {
		t.Fatalf("lost probe history: %v != %v (%v)", restored, measured, err)
	}
}
