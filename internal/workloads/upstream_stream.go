package workloads

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// upstreamIdleTimeout ends an upstream stream that sends nothing for this
// long. llama.cpp is silent while it reads a prompt, and a 77k-token prompt
// on the split pair takes minutes, so this is generous; it replaces the old
// 10-minute limit on the whole request, which cut off long reasoning runs.
var upstreamIdleTimeout = 20 * time.Minute

// streamedLLMPath reports whether a non-streaming client request should be
// sent upstream as a stream. llama.cpp only notices a closed connection when
// it writes, so a non-streaming request the client gave up on kept generating
// to the end (16k tokens, about 20 minutes on the 27B) while holding a slot
// and part of the context pool. A stream stops at the next token.
func streamedLLMPath(kind, workloadType string) bool {
	if kind != "llama" {
		return false
	}
	switch workloadType {
	case WorkloadTypeEmbeddings, WorkloadTypeResponses:
		// Embeddings do not stream; llama.cpp's Responses stream uses its own
		// event format, which this aggregator does not rebuild.
		return false
	}
	return true
}

// streamProgress is updated as tokens arrive so Observe can report them.
type streamProgress struct {
	tokens     atomic.Int64
	maxTokens  int64
	firstToken atomic.Pointer[clockSample]
	// Prompt reading, from llama.cpp's prompt_progress (tokens).
	promptProcessed, promptTotal atomic.Int64
}

// notePromptProgress records llama.cpp's prompt_progress if data has one.
func (p *streamProgress) notePromptProgress(data []byte) {
	if p == nil || !bytes.Contains(data, []byte(`"prompt_progress"`)) {
		return
	}
	if processed, total, ok := parsePromptProgress(data); ok {
		p.promptProcessed.Store(processed)
		p.promptTotal.Store(total)
	}
}

// parsePromptProgress reads {"prompt_progress":{"total","cache","processed"}};
// cached tokens count as read.
func parsePromptProgress(data []byte) (processed, total int64, ok bool) {
	var chunk struct {
		Progress *struct {
			Total     int64 `json:"total"`
			Cache     int64 `json:"cache"`
			Processed int64 `json:"processed"`
		} `json:"prompt_progress"`
	}
	if json.Unmarshal(data, &chunk) != nil || chunk.Progress == nil || chunk.Progress.Total <= 0 {
		return 0, 0, false
	}
	return min(chunk.Progress.Processed+chunk.Progress.Cache, chunk.Progress.Total), chunk.Progress.Total, true
}

// requestMaxTokens is the request's output limit (0 when it sets none).
func requestMaxTokens(body map[string]any) int64 {
	for _, key := range []string{"max_completion_tokens", "max_tokens", "n_predict"} {
		if value, ok := body[key].(float64); ok && value > 0 {
			return int64(value)
		}
	}
	return 0
}

// firstTokenSample is the clock sample of the first streamed token, or the
// zero sample when none arrived.
func (p *streamProgress) firstTokenSample() clockSample {
	if p == nil {
		return clockSample{}
	}
	if first := p.firstToken.Load(); first != nil {
		return *first
	}
	return clockSample{}
}

// requestAggregated sends body upstream with stream=true and rebuilds the
// OpenAI non-streaming response (chat.completion or text_completion) from
// the chunks. Errors and non-SSE replies are returned as they came.
func (a *HTTPAdapter) requestAggregated(ctx context.Context, url, authorization string, body map[string]any, completion bool, progress *streamProgress, cloud ...bool) ([]byte, int, http.Header, error) {
	body["stream"] = true
	body["stream_options"] = map[string]any{"include_usage": true}
	if len(cloud) == 0 || !cloud[0] {
		body["return_progress"] = true
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, 0, nil, err
	}
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := http.NewRequestWithContext(streamCtx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return nil, 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	client := *a.client
	if len(cloud) > 0 && cloud[0] {
		client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	client.Timeout = 0 // the idle watchdog below bounds the stream instead
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, nil, err
	}
	defer resp.Body.Close()
	headers := resp.Header.Clone()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
		return data, resp.StatusCode, headers, readErr
	}
	idle := time.AfterFunc(upstreamIdleTimeout, cancel)
	defer idle.Stop()
	agg := newStreamAggregate(completion)
	reader := bufio.NewReaderSize(resp.Body, 64<<10)
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			idle.Reset(upstreamIdleTimeout)
			data, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
			if ok {
				data = bytes.TrimSpace(data)
				if bytes.Equal(data, []byte("[DONE]")) {
					break
				}
				progress.notePromptProgress(data)
				if n := agg.add(data); n > 0 && progress != nil {
					if progress.tokens.Add(int64(n)) == int64(n) {
						first := a.clockNow()
						progress.firstToken.Store(&first)
					}
				}
			}
		}
		if readErr == io.EOF {
			if progress == nil || progress.tokens.Load() == 0 {
				return nil, 0, headers, io.ErrUnexpectedEOF
			}
			break
		}
		if readErr != nil {
			if streamCtx.Err() != nil && ctx.Err() == nil {
				return nil, 0, headers, context.DeadlineExceeded
			}
			return nil, 0, headers, readErr
		}
	}
	out, err := agg.result()
	return out, resp.StatusCode, headers, err
}

type aggregatedToolCall struct {
	ID        string
	Type      string
	Name      string
	Arguments strings.Builder
}

type aggregatedChoice struct {
	Role         string
	Content      strings.Builder
	Reasoning    strings.Builder
	Text         strings.Builder
	ToolCalls    map[int]*aggregatedToolCall
	ToolOrder    []int
	FinishReason any
}

type streamAggregate struct {
	completion bool
	meta       map[string]json.RawMessage
	choices    map[int]*aggregatedChoice
	order      []int
	usage      json.RawMessage
	timings    json.RawMessage
}

func newStreamAggregate(completion bool) *streamAggregate {
	return &streamAggregate{completion: completion, meta: map[string]json.RawMessage{}, choices: map[int]*aggregatedChoice{}}
}

// add folds one chunk in and returns how many content pieces it carried
// (llama.cpp sends about one token per chunk).
func (s *streamAggregate) add(data []byte) int {
	var chunk struct {
		ID                string          `json:"id"`
		Created           json.RawMessage `json:"created"`
		Model             json.RawMessage `json:"model"`
		SystemFingerprint json.RawMessage `json:"system_fingerprint"`
		Usage             json.RawMessage `json:"usage"`
		Timings           json.RawMessage `json:"timings"`
		Choices           []struct {
			Index int    `json:"index"`
			Text  string `json:"text"`
			Delta struct {
				Role             string `json:"role"`
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				ToolCalls        []struct {
					Index    int    `json:"index"`
					ID       string `json:"id"`
					Type     string `json:"type"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
			FinishReason any `json:"finish_reason"`
		} `json:"choices"`
	}
	if json.Unmarshal(data, &chunk) != nil {
		return 0
	}
	if chunk.ID != "" {
		s.meta["id"], _ = json.Marshal(chunk.ID)
	}
	for key, value := range map[string]json.RawMessage{"created": chunk.Created, "model": chunk.Model, "system_fingerprint": chunk.SystemFingerprint} {
		if len(value) > 0 && string(value) != "null" {
			s.meta[key] = value
		}
	}
	if len(chunk.Usage) > 0 && string(chunk.Usage) != "null" {
		s.usage = chunk.Usage
	}
	if len(chunk.Timings) > 0 && string(chunk.Timings) != "null" {
		s.timings = chunk.Timings
	}
	pieces := 0
	for _, c := range chunk.Choices {
		choice := s.choices[c.Index]
		if choice == nil {
			choice = &aggregatedChoice{ToolCalls: map[int]*aggregatedToolCall{}}
			s.choices[c.Index] = choice
			s.order = append(s.order, c.Index)
		}
		if c.Delta.Role != "" {
			choice.Role = c.Delta.Role
		}
		if c.Text != "" || c.Delta.Content != "" || c.Delta.ReasoningContent != "" {
			pieces++
		}
		choice.Text.WriteString(c.Text)
		choice.Content.WriteString(c.Delta.Content)
		choice.Reasoning.WriteString(c.Delta.ReasoningContent)
		for _, call := range c.Delta.ToolCalls {
			tool := choice.ToolCalls[call.Index]
			if tool == nil {
				tool = &aggregatedToolCall{}
				choice.ToolCalls[call.Index] = tool
				choice.ToolOrder = append(choice.ToolOrder, call.Index)
			}
			if call.ID != "" {
				tool.ID = call.ID
			}
			if call.Type != "" {
				tool.Type = call.Type
			}
			if call.Function.Name != "" {
				tool.Name += call.Function.Name
			}
			tool.Arguments.WriteString(call.Function.Arguments)
			pieces++
		}
		if c.FinishReason != nil {
			choice.FinishReason = c.FinishReason
		}
	}
	return pieces
}

func (s *streamAggregate) result() ([]byte, error) {
	out := map[string]any{}
	for key, value := range s.meta {
		out[key] = value
	}
	choices := make([]map[string]any, 0, len(s.order))
	for _, index := range s.order {
		c := s.choices[index]
		choice := map[string]any{"index": index, "finish_reason": c.FinishReason}
		if s.completion {
			out["object"] = "text_completion"
			choice["text"] = c.Text.String()
		} else {
			out["object"] = "chat.completion"
			role := c.Role
			if role == "" {
				role = "assistant"
			}
			message := map[string]any{"role": role, "content": c.Content.String()}
			if c.Reasoning.Len() > 0 {
				message["reasoning_content"] = c.Reasoning.String()
			}
			if len(c.ToolOrder) > 0 {
				calls := make([]map[string]any, 0, len(c.ToolOrder))
				for _, i := range c.ToolOrder {
					tool := c.ToolCalls[i]
					kind := tool.Type
					if kind == "" {
						kind = "function"
					}
					calls = append(calls, map[string]any{"id": tool.ID, "type": kind, "function": map[string]any{"name": tool.Name, "arguments": tool.Arguments.String()}})
				}
				message["tool_calls"] = calls
				if c.Content.Len() == 0 {
					message["content"] = nil
				}
			}
			choice["message"] = message
		}
		choices = append(choices, choice)
	}
	if s.completion {
		out["object"] = "text_completion"
	} else {
		out["object"] = "chat.completion"
	}
	out["choices"] = choices
	if s.usage != nil {
		out["usage"] = s.usage
	}
	if s.timings != nil {
		out["timings"] = s.timings
	}
	return json.Marshal(out)
}

// streamClient is the adapter's client without a whole-request time limit:
// a long answer streams for many minutes. withIdleTimeout bounds silence
// instead.
func (a *HTTPAdapter) streamClient() *http.Client {
	client := *a.client
	client.Timeout = 0
	return &client
}

// idleTimeoutBody closes a response body that sends nothing for d, which
// makes the blocked Read return an error.
type idleTimeoutBody struct {
	io.ReadCloser
	timer *time.Timer
	d     time.Duration
}

func withIdleTimeout(body io.ReadCloser, d time.Duration) io.ReadCloser {
	wrapped := &idleTimeoutBody{ReadCloser: body, d: d}
	wrapped.timer = time.AfterFunc(d, func() { _ = body.Close() })
	return wrapped
}

func (b *idleTimeoutBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 {
		b.timer.Reset(b.d)
	}
	return n, err
}

func (b *idleTimeoutBody) Close() error {
	b.timer.Stop()
	return b.ReadCloser.Close()
}
