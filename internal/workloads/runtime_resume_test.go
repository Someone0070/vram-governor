package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"syscall"
	"testing"
	"time"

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
				m.RegisterTarget(Target{ID: id, Adapter: "llamacpp", Enabled: true, Models: []string{"model"}, ResidentModels: []string{"model"}})
			}
			w := &domain.Workload{Request: domain.WorkloadRequest{ID: "stream", OwnerID: "u", Adapter: "llamacpp", Payload: json.RawMessage(`{"model":"model"}`)}}
			s := newStreamSession(nil)
			for i, id := range tc.targets {
				w.ExecutionAttempts = i + 1
				exhausted, err := m.streamRuntimeExhausted(context.Background(), w, m.targetByID(id), s, io.ErrUnexpectedEOF)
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
					s.runtimeAttempts[0].At = time.Now().Add(-runtimeFailureProbeCadence - runtimeFailureProbeTimeout - time.Millisecond)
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
	}
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "stream", OwnerID: "u", Adapter: "llamacpp"}, ExecutionAttempts: 1}
	if exhausted, err := m.streamRuntimeExhausted(context.Background(), w, targets[0], newStreamSession(nil), io.EOF); exhausted != nil || err != nil {
		t.Fatalf("first failure: %v %v", exhausted, err)
	}
	restarted := NewManager(quietLogger(), backing, time.Second)
	defer restarted.Close()
	for _, target := range targets {
		restarted.RegisterTarget(target)
	}
	w.ExecutionAttempts = 2
	exhausted, err := restarted.streamRuntimeExhausted(context.Background(), w, targets[1], newStreamSession(nil), io.ErrUnexpectedEOF)
	if err != nil || exhausted == nil || !strings.Contains(exhausted.Error(), "attempt 1 on a") || !strings.Contains(exhausted.Error(), "attempt 2 on b") {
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

func TestPhase4bNodeLossExhaustsDifferentPlacements(t *testing.T) {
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
	if err == nil || row.Status != domain.WorkloadFailed || !strings.Contains(err.Error(), "attempt 1 on a") || !strings.Contains(err.Error(), "attempt 2 on b") {
		t.Fatalf("node loss did not exhaust candidates: %+v %v", row, err)
	}
	for _, target := range targets {
		if !m.runtimeUnavailable(target) {
			t.Errorf("lost target %s was not gated", target.ID)
		}
	}
}
