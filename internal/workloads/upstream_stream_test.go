package workloads

import (
	"context"
	"encoding/json"
	"io"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func sseServer(t *testing.T, chunks []string, hold time.Duration, sawStream *bool) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		if sawStream != nil {
			*sawStream = body["stream"] == true
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, chunk := range chunks {
			fmt.Fprintf(w, "data: %s\n\n", chunk)
			w.(http.Flusher).Flush()
		}
		if hold > 0 {
			select {
			case <-r.Context().Done():
			case <-time.After(hold):
			}
			return
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
}

func TestRequestAggregatedRebuildsChatCompletion(t *testing.T) {
	var sawStream bool
	server := sseServer(t, []string{
		`{"id":"c1","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"think "}}]}`,
		`{"id":"c1","choices":[{"index":0,"delta":{"reasoning_content":"more"}}]}`,
		`{"id":"c1","choices":[{"index":0,"delta":{"content":"Hello"}}]}`,
		`{"id":"c1","choices":[{"index":0,"delta":{"content":" world"}}]}`,
		`{"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"t1","type":"function","function":{"name":"get","arguments":"{\"a\":"}}]}}]}`,
		`{"id":"c1","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}`,
		`{"id":"c1","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
		`{"id":"c1","choices":[],"usage":{"prompt_tokens":5,"completion_tokens":6,"total_tokens":11},"timings":{"predicted_per_second":42}}`,
	}, 0, &sawStream)
	defer server.Close()
	adapter := NewHTTPAdapter("llamacpp", "llama", nil)
	progress := &streamProgress{maxTokens: 100}
	out, status, _, err := adapter.requestAggregated(context.Background(), server.URL, "", map[string]any{"stream": false}, false, progress)
	if err != nil || status != http.StatusOK {
		t.Fatalf("status %d err %v", status, err)
	}
	if !sawStream {
		t.Fatal("upstream request was not streamed")
	}
	var got struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Role             string `json:"role"`
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				ToolCalls        []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage   struct{ CompletionTokens int `json:"completion_tokens"` } `json:"usage"`
		Timings map[string]any `json:"timings"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	m := got.Choices[0].Message
	if got.ID != "c1" || got.Object != "chat.completion" || m.Role != "assistant" || m.Content != "Hello world" || m.ReasoningContent != "think more" {
		t.Fatalf("bad rebuild: %s", out)
	}
	if len(m.ToolCalls) != 1 || m.ToolCalls[0].ID != "t1" || m.ToolCalls[0].Function.Name != "get" || m.ToolCalls[0].Function.Arguments != `{"a":1}` {
		t.Fatalf("bad tool call: %s", out)
	}
	if got.Choices[0].FinishReason != "tool_calls" || got.Usage.CompletionTokens != 6 || got.Timings["predicted_per_second"] != float64(42) {
		t.Fatalf("bad tail: %s", out)
	}
	if progress.tokens.Load() != 6 || progress.firstTokenSample().token == 0 {
		t.Fatalf("progress %d", progress.tokens.Load())
	}
}

func TestRequestAggregatedPassesErrorsThrough(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":{"message":"context too long"}}`)
	}))
	defer server.Close()
	out, status, _, err := NewHTTPAdapter("llamacpp", "llama", nil).requestAggregated(context.Background(), server.URL, "", map[string]any{}, false, nil)
	if err != nil || status != http.StatusBadRequest || !strings.Contains(string(out), "context too long") {
		t.Fatalf("status %d err %v out %s", status, err, out)
	}
}

func TestRequestAggregatedIdleTimeoutEndsSilentStream(t *testing.T) {
	previous := upstreamIdleTimeout
	upstreamIdleTimeout = 100 * time.Millisecond
	defer func() { upstreamIdleTimeout = previous }()
	server := sseServer(t, []string{`{"choices":[{"index":0,"delta":{"content":"a"}}]}`}, 5*time.Second, nil)
	defer server.Close()
	started := time.Now()
	_, _, _, err := NewHTTPAdapter("llamacpp", "llama", nil).requestAggregated(context.Background(), server.URL, "", map[string]any{}, false, nil)
	if err != context.DeadlineExceeded || time.Since(started) > 3*time.Second {
		t.Fatalf("err %v after %s", err, time.Since(started))
	}
}

func TestStreamedLLMPath(t *testing.T) {
	cases := map[string]bool{"llm.chat": true, WorkloadTypeCompletion: true, WorkloadTypeEmbeddings: false, WorkloadTypeResponses: false}
	for workloadType, want := range cases {
		if got := streamedLLMPath("llama", workloadType); got != want {
			t.Errorf("%s: got %v", workloadType, got)
		}
	}
	if streamedLLMPath("openrouter", "llm.chat") {
		t.Error("cloud routes keep their non-streaming path")
	}
}

func TestStreamClientHasNoTotalLimitAndIdleBodyCloses(t *testing.T) {
	adapter := NewHTTPAdapter("llamacpp", "llama", nil)
	if adapter.streamClient().Timeout != 0 || adapter.client.Timeout == 0 {
		t.Fatalf("stream client timeout %s, regular %s", adapter.streamClient().Timeout, adapter.client.Timeout)
	}
	reader, writer := io.Pipe()
	body := withIdleTimeout(reader, 50*time.Millisecond)
	go func() { _, _ = writer.Write([]byte("data: x\n\n")) }()
	buf := make([]byte, 64)
	if n, err := body.Read(buf); err != nil || n == 0 {
		t.Fatalf("first read n=%d err=%v", n, err)
	}
	started := time.Now()
	if _, err := body.Read(buf); err == nil || time.Since(started) > 2*time.Second {
		t.Fatalf("silent body was not closed: err=%v after %s", err, time.Since(started))
	}
}
