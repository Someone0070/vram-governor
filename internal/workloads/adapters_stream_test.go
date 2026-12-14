package workloads

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestStreamErrorEventIsRetryable(t *testing.T) {
	var emitted []byte
	_, err := consumeSSEStream(bufio.NewReader(strings.NewReader("data: {\"error\":{\"code\":400,\"message\":\"Context size has been exceeded\",\"type\":\"invalid_request_error\"}}\n\n")), newStreamSSEState(nil), func(chunk []byte) error {
		emitted = append(emitted, chunk...)
		return nil
	}, nil)
	var backendErr *BackendError
	if !errors.As(err, &backendErr) {
		t.Fatalf("error type = %T, want BackendError: %v", err, err)
	}
	if !backendErr.Retryable || backendErr.Status != 400 || backendErr.Message != "Context size has been exceeded" {
		t.Fatalf("unexpected backend error: %+v", backendErr)
	}
	if len(emitted) != 0 {
		t.Fatalf("backend error event was emitted: %q", emitted)
	}
}

func TestStreamEarlyEOFIsRetryable(t *testing.T) {
	_, err := consumeSSEStream(bufio.NewReader(strings.NewReader("data: {\"choices\":[{\"delta\":{}}]}\n\n")), newStreamSSEState(nil), nil, nil)
	var backendErr *BackendError
	if !errors.As(err, &backendErr) {
		t.Fatalf("error type = %T, want BackendError: %v", err, err)
	}
	if !backendErr.Retryable || !strings.Contains(backendErr.Message, "stream ended before terminal data") {
		t.Fatalf("unexpected backend error: %+v", backendErr)
	}
}

// A live stream reports progress to RunProgress, so the park watchdog and
// admission by actual use can see it (2026-11-22: streams were invisible and
// over-admission overflowed a gemma pool).
func TestLiveStreamReportsRunProgress(t *testing.T) {
	release := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, token := range []string{"a", "b", "c"} {
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"" + token + "\"}}]}\n\n"))
		}
		w.(http.Flusher).Flush()
		<-release
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer backend.Close()
	defer close(release)
	adapter := NewHTTPAdapter("llamacpp", "llama", backend.Client())
	request := domain.WorkloadRequest{ID: "stream-progress", Payload: json.RawMessage(`{"model":"model","max_tokens":64}`)}
	handle, err := adapter.StartStreamLive(context.Background(), request, nil, Target{ID: "target", Endpoint: backend.URL}, func([]byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		if progress, alive := adapter.RunProgress(handle.ExternalID); alive && progress.Tokens >= 3 {
			if progress.MaxTokens != 64 {
				t.Fatalf("max tokens %d, want 64", progress.MaxTokens)
			}
			return
		}
		if time.Now().After(deadline) {
			progress, alive := adapter.RunProgress(handle.ExternalID)
			t.Fatalf("live stream progress not visible: alive=%v tokens=%d", alive, progress.Tokens)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
