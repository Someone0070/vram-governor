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
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
)

func TestPlanner27BParkMoveResumesAttachedStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var mu sync.Mutex
	var prefill string
	var output strings.Builder
	var events []string
	resident := map[string]bool{"two": true, "three": false}
	prefix := make(chan struct{}, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		route := "two"
		if strings.HasPrefix(r.URL.Path, "/three/") {
			route = "three"
		}
		if strings.HasSuffix(r.URL.Path, "/models/load") || strings.HasSuffix(r.URL.Path, "/models/unload") {
			mu.Lock()
			hot := strings.HasSuffix(r.URL.Path, "/load")
			resident[route] = hot
			kind := "unload:"
			if hot {
				kind = "load:"
			}
			events = append(events, kind+route)
			mu.Unlock()
			w.WriteHeader(200)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/v1/models") {
			mu.Lock()
			status := "unloaded"
			if resident[route] {
				status = "loaded"
			}
			mu.Unlock()
			json.NewEncoder(w).Encode(map[string]any{"data": []any{map[string]string{"id": "27B", "status": status}}})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/slots") {
			io.WriteString(w, "[]")
			return
		}
		if strings.HasSuffix(r.URL.Path, "/completion") {
			io.WriteString(w, "{}")
			return
		}
		var body map[string]any
		if json.NewDecoder(r.Body).Decode(&body) != nil {
			return
		}
		if body["stream"] != true {
			io.WriteString(w, `{"choices":[{"message":{"content":"queued answer"}}]}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		flush := func(s string) { io.WriteString(w, s); w.(http.Flusher).Flush() }
		if strings.HasPrefix(r.URL.Path, "/two/") {
			flush("data: {\"prompt_progress\":{\"total\":1000,\"processed\":1000}}\n\n")
			flush("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"prefix\"}}]}\n\n")
			select {
			case prefix <- struct{}{}:
			default:
			}
			<-r.Context().Done()
			return
		}
		messages, _ := body["messages"].([]any)
		if len(messages) > 1 {
			last, _ := messages[len(messages)-1].(map[string]any)
			mu.Lock()
			prefill, _ = last["content"].(string)
			events = append(events, "resume-three")
			mu.Unlock()
		}

		flush("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"suffix\"}}]}\n\n")
		flush("data: [DONE]\n\n")
	}))
	defer server.Close()
	m, b := plannerFixture(t)
	defer m.Close()
	adapter := NewHTTPAdapter("llamacpp", "llama", server.Client())
	m.RegisterAdapter(adapter)
	// A disruptive move now requires measured uncertainty below its gain.
	// Supply repeated prompt observations rather than an advertised-only prior.
	for _, target := range m.Targets() {
		for i := 0; i < 2; i++ {
			speed := capability.SpeedObservation{Model: "27B", TargetID: target.ID, Concurrency: 1, DecodeTPS: target.ModelPools["27B"].DecodeTPS, PromptTPS: 1000}
			if err := b.AppendCapability(ctx, capability.Record{ID: fmt.Sprintf("prompt-%s-%d", target.ID, i), At: time.Now(), Kind: "speed", Speed: &speed}); err != nil {
				t.Fatal(err)
			}
		}
	}
	var third Target
	for _, target := range m.Targets() {
		target.Endpoint = server.URL + "/two"
		if target.ID == "n-route3" {
			target.Endpoint = server.URL + "/three"
			target.Enabled = false
		}
		target.ContextLimit = 60000
		target.Slots = target.ModelPools["27B"].Slots
		target.ActiveRuntimeProfile = "pool"
		target.RuntimeProfiles = []RuntimeCapacityProfile{{ID: "pool", ContextLimit: 60000, Slots: target.Slots}}
		target.Capabilities = domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion, SupportsModelLifecycle: true}
		target.CapabilityVersion = "v1"
		target.CapabilityRevision = domain.CapabilityContractVersion
		target.ModelFingerprint = "fp"
		target.Capacity = domain.CapacityBudget{VRAMTotalBytes: 32 << 30, VRAMReserveBytes: 1 << 30, VRAMHardCapBytes: 32 << 30}
		target.CapacityVerified = true
		target.CapacitySource = "runtime:/slots"
		m.RegisterTarget(target)
		if target.ID == "n-route3" {
			third = target
		}
		if _, err := m.SetModelCapacity(ctx, measuredCapacityWithProfile(m.targetByID(target.ID), "27B", 2<<30, 1<<30)); err != nil {
			t.Fatal(err)
		}
	}
	for j := 0; j < 7; j++ {
		w, _ := b.GetWorkload(ctx, fmt.Sprintf("job-%d", j))
		w.Status = domain.WorkloadSucceeded
		if _, err := b.UpdateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	row, _, err := m.Submit(ctx, domain.WorkloadRequest{ID: "stream", OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Bounds: domain.WorkloadBounds{ContextTokens: 1000, MaxOutput: 1000}, Payload: json.RawMessage(`{"model":"27B","messages":[{"role":"user","content":"hello"}],"max_tokens":1000,"stream":true}`)})
	if err != nil || row.Status != domain.WorkloadRunning {
		t.Fatalf("%+v %v", row, err)
	}
	done := make(chan error, 1)
	go func() {
		w, err := m.RunStream(ctx, "stream", func(b []byte) error { mu.Lock(); defer mu.Unlock(); _, e := output.Write(b); return e })
		if err == nil && w.Status != domain.WorkloadSucceeded {
			err = fmt.Errorf("stream status %s", w.Status)
		}
		done <- err
	}()
	select {
	case <-prefix:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitPoolStream(t, func() bool {
		v, ok := m.asyncRuns.Load("stream")
		if !ok {
			return false
		}
		ref := v.(asyncRunRef)
		safe, _ := ref.pauseState()
		return safe
	})
	for j := 0; j < 7; j++ {
		w, _ := b.GetWorkload(ctx, fmt.Sprintf("job-%d", j))
		w.Status = domain.WorkloadWaiting
		if _, err := b.UpdateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	third.Enabled = true
	m.RegisterTarget(third)
	if err := m.SetPlannerRuntime(ctx, "live", nil); err != nil {
		t.Fatal(err)
	}
	if err := m.plannerPass(ctx); err != nil {
		t.Fatal(err)
	}
	actions, _ := b.ListPlannerActions(ctx, true, 0)
	if len(actions) != 1 || actions[0].Action.Kind != "park-and-move" {
		t.Fatalf("missing park plan: %+v", actions)
	}
	for i := 0; i < 100; i++ {
		if _, err := m.advancePlannerActions(ctx); err != nil {
			t.Fatal(err)
		}
		actions, _ = b.ListPlannerActions(ctx, true, 0)
		if len(actions) == 0 {
			break
		}
		if actions[0].Next > 0 {
			for j := 0; j < 7; j++ {
				w, _ := b.GetWorkload(ctx, fmt.Sprintf("job-%d", j))
				if w.Status == domain.WorkloadWaiting || w.Status == domain.WorkloadQueued {
					m.tryAdmit(ctx, w)
				}
			}
			m.reconcile(ctx)
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	actions, _ = b.ListPlannerActions(ctx, true, 0)
	if len(actions) != 0 {
		t.Fatalf("unfinished %+v", actions)
	}
	for j := 0; j < 7; j++ {
		w, _ := b.GetWorkload(ctx, fmt.Sprintf("job-%d", j))
		if w.Decision.TargetID != "n-route3" || w.Status == domain.WorkloadCancelled || w.Status == domain.WorkloadFailed {
			t.Fatalf("queued job %+v", w)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if prefill != "prefix" || !strings.Contains(output.String(), "suffix") || strings.Count(output.String(), "data: [DONE]") != 1 {
		t.Fatalf("prefill=%q output=%s", prefill, output.String())
	}
	if strings.Join(events, ",") != "unload:two,load:three,resume-three" {
		t.Fatal(events)
	}
}
