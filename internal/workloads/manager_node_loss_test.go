package workloads

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func nodeLossStreamManager(t *testing.T, endpoint string) (*Manager, *store.MemoryStore, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	backing := store.NewMemoryStore()
	_, err := backing.UpsertNode(ctx, &domain.Node{ID: "node", SchedulingState: domain.SchedulingEnabled,
		Desired: domain.Desired{SchedulingEnabled: true}, Observed: domain.Observed{Connectivity: domain.ConnectivityConnected, Ready: true, LastHeartbeat: time.Now()},
		Accelerators: []domain.Accelerator{{ID: "gpu", NodeID: "node", VRAMTotalMB: 32768, VRAMFreeMB: 32768}}})
	if err != nil {
		t.Fatal(err)
	}
	mgr := newStreamAttachmentManager(t, backing)
	t.Cleanup(cancel)
	mgr.SetNodeStore(backing)
	target := mgr.targetByID("llm")
	target.NodeID, target.Endpoint, target.Authorization = "node", endpoint, "Bearer runtime-secret"
	mgr.RegisterTarget(target)
	if _, err := mgr.SetModelCapacity(ctx, measuredCapacityWithProfile(mgr.targetByID("llm"), "model", 2<<30, 1<<30)); err != nil {
		t.Fatal(err)
	}
	mgr.Start(ctx)
	return mgr, backing, ctx
}

func setNodeLossState(t *testing.T, ctx context.Context, backing *store.MemoryStore, state domain.ConnectivityState) {
	t.Helper()
	if err := backing.UpdateObserved(ctx, "node", func(o *domain.Observed, _ *[]domain.Accelerator) {
		o.Connectivity = state
		o.Ready = state == domain.ConnectivityConnected
	}); err != nil {
		t.Fatal(err)
	}
}

func TestNodeLossKeepsServingStreamsAcrossAgentRestart(t *testing.T) {
	for _, state := range []domain.ConnectivityState{domain.ConnectivityConnected, domain.ConnectivitySuspect, domain.ConnectivityLost} {
		t.Run(string(state), func(t *testing.T) {
			finish := make(chan struct{})
			var release sync.Once
			defer release.Do(func() { close(finish) })
			var probes atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/models" {
					probes.Add(1)
					if r.Header.Get("Authorization") != "Bearer runtime-secret" {
						t.Error("health probe omitted runtime authorization")
						w.WriteHeader(401)
						return
					}
					_, _ = io.WriteString(w, "{}")
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"prefix \"}}]}\n\n")
				w.(http.Flusher).Flush()
				select {
				case <-finish:
					_, _ = io.WriteString(w, "data: [DONE]\n\n")
				case <-r.Context().Done():
				}
			}))
			defer backend.Close()
			// Ensure backend handlers are released before Close on failure.
			defer release.Do(func() { close(finish) })
			mgr, backing, ctx := nodeLossStreamManager(t, backend.URL)
			var outputs [3]strings.Builder
			type result struct {
				row *domain.Workload
				err error
			}
			done := make(chan result, 3)
			prefixes := make(chan struct{}, 3)
			var rows []*domain.Workload
			for i := range outputs {
				row, _, err := mgr.Submit(ctx, domain.WorkloadRequest{OwnerID: "owner", Adapter: "llamacpp", InteractiveStream: true, Payload: json.RawMessage(`{"model":"model","messages":[{"role":"user","content":"hi"}],"stream":true}`)})
				if err != nil || row.Status != domain.WorkloadRunning {
					t.Fatalf("admission: %+v %v", row, err)
				}
				rows = append(rows, row)
				go func(i int, row *domain.Workload) {
					var once sync.Once
					final, err := mgr.RunStream(ctx, row.Request.ID, func(chunk []byte) error {
						outputs[i].Write(chunk)
						once.Do(func() { prefixes <- struct{}{} })
						return nil
					})
					done <- result{final, err}
				}(i, row)
			}
			for range outputs {
				select {
				case <-prefixes:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			setNodeLossState(t, ctx, backing, state)
			// A registration temporarily lacking accelerators is not proof of loss.
			if state == domain.ConnectivityConnected {
				if err := backing.UpdateObserved(ctx, "node", func(o *domain.Observed, a *[]domain.Accelerator) { o.Ready = false; *a = nil }); err != nil {
					t.Fatal(err)
				}
			}
			mgr.reconcileRunningNodeLoss(ctx, rows)
			for _, row := range rows {
				saved, err := mgr.Get(ctx, row.Request.ID)
				if err != nil || saved.Status != domain.WorkloadRunning {
					t.Fatalf("agent restart interrupted stream: %+v %v", saved, err)
				}
			}
			if state == domain.ConnectivityLost && probes.Load() == 0 {
				t.Fatal("lost node backend was not probed")
			}
			if state != domain.ConnectivityLost && probes.Load() != 0 {
				t.Fatal("probed backend before liveness declared loss")
			}
			setNodeLossState(t, ctx, backing, domain.ConnectivityConnected)
			release.Do(func() { close(finish) })
			for range outputs {
				select {
				case got := <-done:
					if got.err != nil || got.row == nil || got.row.Status != domain.WorkloadSucceeded || got.row.ExecutionAttempts != 1 {
						t.Fatalf("stream did not complete normally: %+v %v", got.row, got.err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			for i := range outputs {
				if strings.Count(outputs[i].String(), "prefix ") != 1 || strings.Count(outputs[i].String(), "[DONE]") != 1 {
					t.Fatalf("stream %d: %q", i, outputs[i].String())
				}
			}
		})
	}
}

func TestNodeLossStreamReplayUsesDeliveredPrefix(t *testing.T) {
	for _, tc := range []struct {
		name                                      string
		edge, delivered, naturalFailure, toolCall bool
		fail                                      bool
	}{
		{name: "edge partial", edge: true, delivered: true},
		{name: "edge partial backend ends first", edge: true, delivered: true, naturalFailure: true},
		{name: "HTTP before output"},
		{name: "HTTP partial", delivered: true},
		{name: "edge partial tool call", edge: true, delivered: true, toolCall: true, fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var healthy atomic.Bool
			healthy.Store(true)
			var requests atomic.Int32
			bodies := make(chan json.RawMessage, 2)
			breakFirst := make(chan struct{})
			var breakOnce sync.Once
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/models" {
					if !healthy.Load() {
						w.WriteHeader(503)
					}
					return
				}
				body, _ := io.ReadAll(r.Body)
				bodies <- body
				attempt := requests.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				if attempt == 1 {
					if tc.toolCall {
						_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"tool\",\"arguments\":\"{\"}}]}}]}\n\n")
					} else if tc.delivered {
						_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"prefix \"}}]}\n\n")
					}
					w.(http.Flusher).Flush()
					select {
					case <-r.Context().Done():
					case <-breakFirst:
					}
					return
				}
				_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"suffix\"}}]}\n\ndata: [DONE]\n\n")
			}))
			defer backend.Close()
			defer breakOnce.Do(func() { close(breakFirst) })
			mgr, backing, ctx := nodeLossStreamManager(t, backend.URL)
			// A second candidate keeps this recovery test below exhaustion. Hold
			// its admission so the test can restore and observe the original node.
			spare := mgr.targetByID("llm")
			spare.ID, spare.NodeID, spare.AcceleratorID = "spare", "spare-node", "spare-gpu"
			if _, err := backing.UpsertNode(ctx, &domain.Node{ID: "spare-node", SchedulingState: domain.SchedulingEnabled, Desired: domain.Desired{SchedulingEnabled: true}, Observed: domain.Observed{Connectivity: domain.ConnectivityConnected, Ready: true}, Accelerators: []domain.Accelerator{{ID: "spare-gpu", NodeID: "spare-node", VRAMTotalMB: 32768, VRAMFreeMB: 32768}}}); err != nil {
				t.Fatal(err)
			}
			mgr.SetCalibrationHold("spare-node", "hold-for-test")
			mgr.RegisterTarget(spare)
			if _, err := mgr.SetModelCapacity(ctx, measuredCapacityWithProfile(mgr.targetByID("spare"), "model", 2<<30, 1<<30)); err != nil {
				t.Fatal(err)
			}

			req := domain.WorkloadRequest{OwnerID: "owner", PrincipalID: "principal", Plane: domain.PlaneOpenAI, Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: json.RawMessage(`{"model":"model","messages":[{"role":"user","content":"hi"}],"stream":true,"max_tokens":20}`)}
			if tc.edge {
				req.EdgeRequestID = "edge-request"
			}
			row, _, err := mgr.Submit(ctx, req)
			if err != nil || row.Status != domain.WorkloadRunning {
				t.Fatalf("admission: %+v %v", row, err)
			}
			var output strings.Builder
			prefix := make(chan struct{})
			var prefixOnce sync.Once
			type result struct {
				row *domain.Workload
				err error
			}
			done := make(chan result, 1)
			go func() {
				final, err := mgr.RunStream(ctx, row.Request.ID, func(chunk []byte) error { output.Write(chunk); prefixOnce.Do(func() { close(prefix) }); return nil })
				done <- result{final, err}
			}()
			select {
			case <-bodies:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if tc.delivered {
				select {
				case <-prefix:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			// Wait for the execution handle to be published, including before output.
			for {
				saved, _ := mgr.Get(ctx, row.Request.ID)
				if saved.Execution != nil {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			healthy.Store(false)
			setNodeLossState(t, ctx, backing, domain.ConnectivityLost)
			if tc.naturalFailure {
				breakOnce.Do(func() { close(breakFirst) })
			} else {
				mgr.reconcile(ctx)
			}
			for {
				saved, _ := mgr.Get(ctx, row.Request.ID)
				if saved.Status != domain.WorkloadRunning {
					row = saved
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			if tc.fail {
				if row.Status != domain.WorkloadFailed {
					t.Fatalf("non-edge partial output was replayed: %+v", row)
				}
				select {
				case got := <-done:
					if got.err == nil {
						t.Fatal("failed stream returned success")
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if requests.Load() != 1 {
					t.Fatal("non-replayable stream duplicated")
				}
				return
			}
			if row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting {
				t.Fatalf("replayable stream terminalized: %+v", row)
			}
			select {
			case got := <-done:
				t.Fatalf("client detached during requeue: %+v %v", got.row, got.err)
			default:
			}
			healthy.Store(true)
			setNodeLossState(t, ctx, backing, domain.ConnectivityConnected)
			mgr.reconcile(ctx)
			var resumed json.RawMessage
			select {
			case resumed = <-bodies:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if tc.delivered {
				var body map[string]any
				if err := json.Unmarshal(resumed, &body); err != nil {
					t.Fatal(err)
				}
				messages := body["messages"].([]any)
				last := messages[len(messages)-1].(map[string]any)
				if last["role"] != "assistant" || last["content"] != "prefix " || body["continue_final_message"] != "content" || body["add_generation_prompt"] != false {
					t.Fatalf("delivered prefix not resumed: %s", resumed)
				}
				if body["max_tokens"].(float64) >= 20 {
					t.Fatalf("generation allowance renewed: %s", resumed)
				}
			}
			select {
			case got := <-done:
				if got.err != nil || got.row == nil || got.row.Status != domain.WorkloadSucceeded || got.row.ExecutionAttempts != 2 {
					t.Fatalf("resumed stream: %+v %v", got.row, got.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if strings.Count(output.String(), "suffix") != 1 || strings.Count(output.String(), "[DONE]") != 1 || tc.delivered && strings.Count(output.String(), "prefix ") != 1 {
				t.Fatalf("resumed output: %q", output.String())
			}
		})
	}
}

func TestNodeLossRequiresExplicitLostState(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		state                       domain.ConnectivityState
		missing, healthy, inference bool
		want                        domain.WorkloadStatus
	}{
		{name: "suspect backend down", state: domain.ConnectivitySuspect, want: domain.WorkloadRunning},
		{name: "unlisted accelerator", state: domain.ConnectivityConnected, missing: true, want: domain.WorkloadRunning},
		{name: "lost backend alive", state: domain.ConnectivityLost, healthy: true, want: domain.WorkloadRunning},
		{name: "lost nonrecoverable adapter", state: domain.ConnectivityLost, want: domain.WorkloadFailed},
		{name: "lost buffered inference", state: domain.ConnectivityLost, inference: true, want: domain.WorkloadQueued},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var probes atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				probes.Add(1)
				if !tc.healthy {
					w.WriteHeader(503)
				}
			}))
			defer backend.Close()
			backing := store.NewMemoryStore()
			node := &domain.Node{ID: "node", Observed: domain.Observed{Connectivity: tc.state}, Accelerators: []domain.Accelerator{{ID: "gpu", NodeID: "node"}}}
			if tc.missing {
				node.Accelerators = nil
			}
			if _, err := backing.UpsertNode(ctx, node); err != nil {
				t.Fatal(err)
			}
			mgr := NewManager(quietLogger(), backing, time.Second)
			defer mgr.Close()
			mgr.SetNodeStore(backing)
			var adapter Adapter = NewMockAdapter()
			if tc.inference {
				adapter = NewHTTPAdapter("llamacpp", "llama", backend.Client())
			}
			mgr.RegisterAdapter(adapter)
			target := Target{ID: "target", Adapter: adapter.Name(), AcceleratorID: "gpu", Endpoint: backend.URL, Enabled: true}
			mgr.RegisterTarget(target)
			row, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "running", Adapter: adapter.Name(), Plane: domain.PlaneOpenAI}, Status: domain.WorkloadRunning, Plan: &domain.ExecutionPlan{ID: "plan", TargetID: target.ID, AcceleratorID: "gpu"}})
			if err != nil {
				t.Fatal(err)
			}
			mgr.reconcileRunningNodeLoss(ctx, []*domain.Workload{row})
			saved, err := mgr.Get(ctx, row.Request.ID)
			if err != nil || saved.Status != tc.want {
				t.Fatalf("node-loss result: %+v %v want %s", saved, err, tc.want)
			}
			if tc.state != domain.ConnectivityLost && probes.Load() != 0 {
				t.Fatal("backend probed without a lost declaration")
			}
			if tc.state == domain.ConnectivityLost && probes.Load() == 0 {
				t.Fatal("backend was not directly probed")
			}
		})
	}
}

func TestNodeLossNonrecoverableStreamingAdapterFailsBeforeOutput(t *testing.T) {
	adapter := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
	mgr, backing, row, pending := ghostPending(t, adapter)
	ctx := context.Background()
	_, err := backing.UpsertNode(ctx, &domain.Node{ID: "node", Observed: domain.Observed{Connectivity: domain.ConnectivityLost}, Accelerators: []domain.Accelerator{{ID: "ghost-gpu"}}})
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetNodeStore(backing)
	session := newStreamSession(func([]byte) error { return nil })
	result, err := mgr.endStreamFailure(ctx, row, pending.target, pending.reservation, session, adapter, nil, errRunningNodeLost, nil)
	if err == nil || result == nil || result.Status != domain.WorkloadFailed {
		t.Fatalf("nonrecoverable adapter replayed: %+v %v", result, err)
	}
	assertGhostReleased(t, mgr, backing)
}

func TestNodeLossStreamFinalizerIgnoresReconnectedNode(t *testing.T) {
	adapter := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
	mgr, backing, row, pending := ghostPending(t, adapter)
	ctx := context.Background()
	_, err := backing.UpsertNode(ctx, &domain.Node{ID: "node", Observed: domain.Observed{Connectivity: domain.ConnectivityConnected}, Accelerators: []domain.Accelerator{{ID: "ghost-gpu"}}})
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetNodeStore(backing)
	session := newStreamSession(func([]byte) error { return nil })
	session.delivered = true
	result, err := mgr.endStreamFailure(ctx, row, pending.target, pending.reservation, session, adapter, nil, errRunningNodeLost, nil)
	if err != nil || result == nil || result.Status != domain.WorkloadRunning {
		t.Fatalf("late loss decision interrupted reconnected node: %+v %v", result, err)
	}
}
