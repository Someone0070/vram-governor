package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func waitPoolStream(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("stream condition did not become true")
}

// The fake backend honours final assistant prefills and emits only the new
// suffix. In particular, a continuation may repeat the old prefix verbatim.
func TestPoolPausesAttachedStream(t *testing.T) {
	for _, phase := range []string{"silent", "content", "reasoning", "tool", "disconnect", "restart", "resume400-restart"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			var mu sync.Mutex
			attempts := 0
			var resumed map[string]any
			prefixSeen := make(chan struct{}, 1)
			nudged := make(chan struct{}, 1)
			finishPeer := make(chan struct{})
			peerOnce := sync.Once{}
			defer peerOnce.Do(func() { close(finishPeer) })
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/slots" {
					_, _ = io.WriteString(w, `[]`)
					return
				}
				if r.URL.Path == "/completion" {
					select {
					case nudged <- struct{}{}:
					default:
					}
					_, _ = io.WriteString(w, `{}`)
					return
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				flush := func(s string) { _, _ = io.WriteString(w, s); w.(http.Flusher).Flush() }
				messages, _ := body["messages"].([]any)
				first, _ := messages[0].(map[string]any)
				if first["content"] == "peer" {
					flush("data: {\"prompt_progress\":{\"total\":99000,\"processed\":99000}}\n\n")
					for i := 0; i < 10; i++ {
						flush("data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"peer thinking\"}}]}\n\n")
					}
					select {
					case <-finishPeer:
						flush("data: [DONE]\n\n")
					case <-r.Context().Done():
					}
					return
				}
				mu.Lock()
				attempts++
				attempt := attempts
				if attempt > 1 {
					resumed = body
				}
				mu.Unlock()
				if attempt == 1 {
					flush("data: {\"prompt_progress\":{\"total\":1000,\"processed\":1000}}\n\n")
					switch phase {
					case "content", "restart", "resume400-restart":
						flush("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ha\"}}]}\n\n")
					case "reasoning":
						flush("data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"think\"}}]}\n\n")
					case "tool":
						flush("data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call-1\",\"type\":\"function\",\"function\":{\"name\":\"f\",\"arguments\":\"{\"}}]}}]}\n\n")
					}
					select {
					case prefixSeen <- struct{}{}:
					default:
					}
					<-r.Context().Done()
					return
				}
				if phase == "resume400-restart" && attempt == 2 {
					http.Error(w, "resume rejected", http.StatusBadRequest)
					return
				}
				if phase == "reasoning" {
					flush("data: {\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\" more\"}}]}\n\n")
				}
				text := "ha"
				if phase == "silent" {
					text = "whole answer"
				}
				flush(fmt.Sprintf("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%q}}]}\n\n", text))
				flush("data: [DONE]\n\n")
			}))
			defer server.Close()
			backing := store.NewMemoryStore()
			mgr := NewManager(quietLogger(), backing, time.Minute)
			defer mgr.Close()
			if strings.Contains(phase, "restart") {
				// Own hub lifetime without starting the automatic scheduler: admission
				// is driven explicitly below to inspect the failed resume in queue.
				mgr.managerCtx, mgr.managerCancel = context.WithCancel(ctx)
			}
			defer cancel()
			adapter := NewHTTPAdapter("llamacpp", "llama", server.Client())
			mgr.RegisterAdapter(adapter)
			target := Target{ID: "llm", Adapter: "llamacpp", Endpoint: server.URL, AcceleratorID: "gpu", Models: []string{"model"}, ContextLimit: 100000, Slots: 8, Enabled: true,
				ActiveRuntimeProfile: "pool", RuntimeProfiles: []RuntimeCapacityProfile{{ID: "pool", ContextLimit: 100000, Slots: 8}},
				CapabilityVersion: "v1", CapabilityRevision: domain.CapabilityContractVersion, ModelFingerprint: "fp",
				Capacity: domain.CapacityBudget{VRAMTotalBytes: 32 << 30, VRAMReserveBytes: 1 << 30, VRAMHardCapBytes: 32 << 30}, CapacityVerified: true, CapacitySource: "runtime:/slots",
				ModelPools: map[string]ModelPool{"model": {PoolTokens: 100000, Slots: 8, MaxRequestTokens: 100000, DecodeTPS: 40}}}
			mgr.RegisterTarget(target)
			if _, err := mgr.SetModelCapacity(ctx, measuredCapacityWithProfile(mgr.targetByID(target.ID), "model", 2<<30, 1<<30)); err != nil {
				t.Fatal(err)
			}
			submit := func(id string) {
				row, _, err := mgr.Submit(ctx, domain.WorkloadRequest{ID: id, OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Bounds: domain.WorkloadBounds{ContextTokens: 1000, MaxOutput: 60000}, Payload: json.RawMessage(fmt.Sprintf(`{"model":"model","messages":[{"role":"user","content":%q}],"max_tokens":60000,"stream":true}`, id))})
				if err != nil || row.Status != domain.WorkloadRunning {
					t.Fatalf("submit %s: %+v %v", id, row, err)
				}
			}
			submit("victim")
			if strings.Contains(phase, "restart") {
				_, err := mgr.mutateInference(ctx, "victim", func(w *domain.Workload) error {
					w.Request.Plane = domain.PlaneOpenAI
					w.Request.EdgeRequestID = "edge-victim"
					w.Request.PrincipalID = "principal"
					w.InferenceRevision++
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			var output strings.Builder
			done := make(chan error, 1)
			go func() {
				row, err := mgr.RunStream(ctx, "victim", func(b []byte) error { mu.Lock(); defer mu.Unlock(); _, e := output.Write(b); return e })
				if err == nil && row.Status != domain.WorkloadSucceeded {
					err = fmt.Errorf("status %s", row.Status)
				}
				done <- err
			}()
			select {
			case <-prefixSeen:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			waitPoolStream(t, func() bool { _, ok := mgr.asyncRuns.Load("victim"); return ok })
			// A second real stream puts pressure on the shared pool.
			submit("peer")
			peerDone := make(chan error, 1)
			go func() { _, err := mgr.RunStream(ctx, "peer", func([]byte) error { return nil }); peerDone <- err }()
			waitPoolStream(t, func() bool { p, ok := mgr.LiveProgress("peer"); return ok && p.PromptTotal == 99000 && p.Tokens == 10 })
			mgr.checkOvercommittedPools(ctx, time.Now())
			if phase == "tool" {
				// The peer is safe to pause, but the tool stream must stay in flight.
				value, _ := mgr.asyncRuns.Load("victim")
				ref := value.(asyncRunRef)
				adapter.runMu.Lock()
				victimParked := adapter.runs[ref.runID].parked
				adapter.runMu.Unlock()
				if victimParked {
					t.Fatal("paused a tool-call-in-progress stream")
				}
				cancel()
				<-done
				<-peerDone
				return
			}
			waitPoolStream(t, func() bool {
				row, _ := mgr.Get(ctx, "victim")
				return row != nil && row.Status == domain.WorkloadQueued
			})
			select {
			case <-nudged:
			case <-ctx.Done():
				t.Fatal("no RAM nudge")
			}
			waitPoolStream(t, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return strings.Contains(output.String(), ": waiting for context")
			})
			if strings.Contains(phase, "restart") {
				if phase == "resume400-restart" {
					peerOnce.Do(func() { close(finishPeer) })
					if err := <-peerDone; err != nil {
						t.Fatal(err)
					}
					mgr.reconcile(ctx)
					waitPoolStream(t, func() bool {
						row, _ := backing.GetWorkload(ctx, "victim")
						return row != nil && row.Status == domain.WorkloadQueued && strings.Contains(row.Error, "400")
					})
				} else {
					row, _ := backing.GetWorkload(ctx, "victim")
					row.Status = domain.WorkloadWaiting
					if _, err := mgr.replaceWorkloadCAS(ctx, row, workloadStatuses(domain.WorkloadQueued), ""); err != nil {
						t.Fatal(err)
					}
					mgr.BeginDrain()
				}
				mgr.Close()
				<-done
				row, err := backing.GetWorkload(ctx, "victim")
				if err != nil || isTerminalWorkloadStatus(row.Status) || row.FinishedAt != nil || row.CancellationOwner != "" || row.HeldUntil != nil || row.ResumeDelivered == nil {
					t.Fatalf("shutdown lost paused stream: %+v %v", row, err)
				}
				prefix := row.ResumeDelivered
				recovered := NewManager(quietLogger(), backing, time.Minute)
				defer recovered.Close()
				recovered.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", server.Client()))
				recovered.RegisterTarget(target)
				if _, err := recovered.SetModelCapacity(ctx, measuredCapacityWithProfile(recovered.targetByID(target.ID), "model", 2<<30, 1<<30)); err != nil {
					t.Fatal(err)
				}
				recovered.Start(ctx)
				if _, err := recovered.LookupInference(ctx, row.Request, prefix); err != nil {
					t.Fatal(err)
				}
				result, err := recovered.AttachInferenceStream(ctx, "victim", prefix, func(b []byte) error { mu.Lock(); defer mu.Unlock(); _, err := output.Write(b); return err })
				if err != nil || result.Status != domain.WorkloadSucceeded {
					t.Fatalf("recovery: %+v %v", result, err)
				}
				mu.Lock()
				defer mu.Unlock()
				agg := newStreamAggregate(false)
				for _, line := range strings.Split(output.String(), "\n") {
					if data, ok := strings.CutPrefix(line, "data:"); ok {
						agg.add([]byte(strings.TrimSpace(data)))
					}
				}
				if agg.choices[0] == nil || agg.choices[0].Content.String() != "haha" || strings.Count(output.String(), "data: [DONE]") != 1 {
					t.Fatalf("out-of-order recovery: %s", output.String())
				}
				want := 2
				if phase == "resume400-restart" {
					want = 3
				}
				messages := resumed["messages"].([]any)
				last := messages[len(messages)-1].(map[string]any)
				if attempts != want || last["content"] != "ha" {
					t.Fatalf("attempts=%d prefill=%+v", attempts, last)
				}
				return
			}
			if phase == "disconnect" {
				cancel()
				if err := <-done; err == nil {
					t.Fatal("disconnected paused stream succeeded")
				}
				row, err := mgr.Get(context.Background(), "victim")
				if err != nil || row.Status != domain.WorkloadCancelled {
					t.Fatalf("queued disconnect row=%+v error=%v", row, err)
				}
				<-peerDone
				return
			}
			peerOnce.Do(func() { close(finishPeer) })
			if err := <-peerDone; err != nil {
				t.Fatal(err)
			}
			mgr.reconcile(ctx)
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			mu.Lock()
			defer mu.Unlock()
			agg := newStreamAggregate(false)
			for _, line := range strings.Split(output.String(), "\n") {
				if data, ok := strings.CutPrefix(line, "data:"); ok {
					agg.add([]byte(strings.TrimSpace(data)))
				}
			}
			choice := agg.choices[0]
			if choice == nil {
				t.Fatalf("no content: %s", output.String())
			}
			want := "haha"
			if phase == "silent" {
				want = "whole answer"
			}
			if phase == "reasoning" {
				want = "ha"
			}
			if choice.Content.String() != want || strings.Count(output.String(), "data: [DONE]") != 1 {
				t.Fatalf("output %q, want content %q exactly once", output.String(), want)
			}
			if attempts != 2 {
				t.Fatalf("attempts %d", attempts)
			}
			messages, _ := resumed["messages"].([]any)
			if phase == "silent" {
				if len(messages) != 1 {
					t.Fatal("silent replay added assistant")
				}
			} else {
				last := messages[len(messages)-1].(map[string]any)
				if last["role"] != "assistant" {
					t.Fatal("no assistant prefill")
				}
				// llama.cpp refuses a continuation beside add_generation_prompt=true.
				if resumed["add_generation_prompt"] != false {
					t.Fatalf("resume left add_generation_prompt on: %+v", resumed)
				}
				if phase == "content" && last["content"] != "ha" {
					t.Fatalf("prefill %+v", last)
				}
				if phase == "reasoning" && (last["reasoning_content"] != "think" || resumed["continue_final_message"] != "reasoning_content" || choice.Reasoning.String() != "think more") {
					t.Fatalf("reasoning prefill %+v", resumed)
				}
			}
		})
	}
}
