package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/runtime/llamacpp"
)

// Controller endpoints include the prefix used by the node's fixed tunnel.
func TestLlamaInstancePathPrefixedEndpoint(t *testing.T) {
	const prefix = "/i/instance-generation-1"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	firstReceived := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test" && r.URL.Path != prefix+"/slots" {
			t.Errorf("authorization lost: %v", r.Header)
		}
		switch r.URL.Path {
		case prefix + "/v1/chat/completions":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-firstReceived:
			case <-r.Context().Done():
				return
			}
			fmt.Fprint(w, "data: [DONE]\n\n")
		case prefix + "/v1/completions", prefix + "/v1/embeddings":
			fmt.Fprint(w, "{\"id\":\"prefixed\",\"choices\":[],\"data\":[]}")
		case prefix + "/slots":
			fmt.Fprint(w, "[{\"id\":0,\"n_ctx\":4096,\"is_processing\":true}]")
		default:
			t.Errorf("endpoint prefix lost: %s", r.URL)
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	adapter := NewHTTPAdapter("llamacpp", "llama", backend.Client())
	target := Target{ID: "instance", Endpoint: backend.URL + prefix + "/", Authorization: "Bearer test"}
	request := domain.WorkloadRequest{Payload: json.RawMessage(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)}
	var stream strings.Builder
	handle, err := adapter.StartStream(ctx, request, nil, target, func(block []byte) error {
		stream.Write(block)
		if strings.Contains(string(block), "hello") {
			close(firstReceived)
		}
		return nil
	})
	if err != nil || handle == nil || !strings.Contains(stream.String(), "hello") || !strings.Contains(stream.String(), "[DONE]") {
		t.Fatalf("prefixed streaming chat: %+v %q %v", handle, stream.String(), err)
	}
	if count := adapter.processingSlots(strings.TrimRight(target.Endpoint, "/"), target, "m"); count != 1 {
		t.Fatalf("prefixed slots probe: %d", count)
	}
	// The checkpoint driver's inventory uses the same endpoint prefix.
	inventory, err := llamacpp.NewEndpointDriver(target.Endpoint, t.TempDir()).QuerySlots(ctx)
	if err != nil || len(inventory.Slots) != 1 || inventory.Slots[0].ContextLimit != 4096 {
		t.Fatalf("prefixed checkpoint slots probe: %+v %v", inventory, err)
	}
	for _, kind := range []string{WorkloadTypeCompletion, WorkloadTypeEmbeddings} {
		request.WorkloadType = kind
		request.Payload = json.RawMessage(`{"model":"m","prompt":"hi","input":"hi"}`)
		if _, err := adapter.Start(ctx, request, nil, target); err != nil {
			t.Fatalf("prefixed %s: %v", kind, err)
		}
	}
}
