package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"

	"vram-governor/internal/domain"
)

// Live progress of streaming requests: tokens forwarded to the client so far,
// counted as they pass through. Kept in memory only (writing every token to
// the store would be pointless churn); the console reads it with the
// overview while the stream runs.

type liveProgress struct {
	tokens    atomic.Int64
	maxTokens int64
	prefilled atomic.Int64   // output already included in the resumed prompt
	prompt    streamProgress // prompt reading, from llama.cpp's prompt_progress
}

// LiveProgressSnapshot is a streaming request's progress right now.
type LiveProgressSnapshot struct {
	Tokens, MaxTokens            int64
	PromptProcessed, PromptTotal int64
	PrefilledTokens              int64
}

type liveProgressTable struct {
	byID sync.Map // workload id -> *liveProgress
}

// countStreamTokens estimates tokens in one forwarded SSE chunk: llama.cpp
// sends about one token per delta.
func countStreamTokens(chunk []byte) int64 {
	var n int64
	for _, line := range bytes.Split(chunk, []byte("\n")) {
		data, ok := bytes.CutPrefix(bytes.TrimSpace(line), []byte("data:"))
		if !ok {
			continue
		}
		var event struct {
			Choices []struct {
				Text  string
				Delta struct {
					Content   string
					Reasoning string            `json:"reasoning_content"`
					ToolCalls []json.RawMessage `json:"tool_calls"`
				}
			}
		}
		if json.Unmarshal(bytes.TrimSpace(data), &event) != nil {
			continue
		}
		for _, c := range event.Choices {
			if c.Text != "" || c.Delta.Content != "" || c.Delta.Reasoning != "" {
				n++
			}
			n += int64(len(c.Delta.ToolCalls))
		}
	}
	return n
}

func requestOutputLimit(payload json.RawMessage) int64 {
	var body map[string]any
	if json.Unmarshal(payload, &body) != nil {
		return 0
	}
	return requestMaxTokens(body)
}

func (m *Manager) trackLiveProgress(id string, payload json.RawMessage, emit func([]byte) error, adapters ...string) (func([]byte) error, func()) {
	progress := &liveProgress{maxTokens: requestOutputLimit(payload)}
	m.liveProgress.byID.Store(id, progress)
	var watched *domain.Workload
	var keys []string
	if len(adapters) > 0 {
		watched = &domain.Workload{Request: domain.WorkloadRequest{Adapter: adapters[0], Payload: payload}}
		for _, model := range progressModels(watched) {
			keys = append(keys, progressKey(adapters[0], model))
		}
	}
	wrapped := func(chunk []byte) error {
		if bytes.Contains(chunk, []byte(`"prompt_progress"`)) {
			chunk = progress.takePromptProgress(chunk)
			if len(chunk) == 0 {
				return nil
			}
		}
		tokens := countStreamTokens(chunk)
		progress.tokens.Add(tokens)
		if tokens > 0 {
			for _, key := range keys {
				if _, safe := m.progress.safe.Load(key); safe {
					m.progressStarted(context.Background(), watched)
					break
				}
			}
		}
		return emit(chunk)
	}
	return wrapped, func() { m.liveProgress.byID.Delete(id) }
}

// takePromptProgress records llama.cpp's prompt_progress events and turns
// the ones that carry nothing else into SSE comments: OpenAI clients ignore
// comments, and the bytes keep the connection alive during a long read.
func (p *liveProgress) takePromptProgress(chunk []byte) []byte {
	var out bytes.Buffer
	for _, event := range bytes.SplitAfter(chunk, []byte("\n\n")) {
		data, isData := bytes.CutPrefix(bytes.TrimSpace(event), []byte("data:"))
		if !isData || !bytes.Contains(data, []byte(`"prompt_progress"`)) {
			out.Write(event)
			continue
		}
		p.prompt.notePromptProgress(bytes.TrimSpace(data))
		if countStreamTokens(event) > 0 || bytes.Contains(event, []byte(`"tool_calls"`)) {
			out.Write(event) // a real delta that also carries progress
			continue
		}
		fmt.Fprintf(&out, ": reading prompt %d/%d\n\n", p.prompt.promptProcessed.Load(), p.prompt.promptTotal.Load())
	}
	return out.Bytes()
}

// LiveProgress reports a running request's progress.
func (m *Manager) LiveProgress(id string) (LiveProgressSnapshot, bool) {
	value, found := m.liveProgress.byID.Load(id)
	if !found {
		// a request whose client does not stream runs in the background
		return m.asyncProgress(id)
	}
	progress := value.(*liveProgress)
	return LiveProgressSnapshot{Tokens: progress.tokens.Load(), MaxTokens: progress.maxTokens, PromptProcessed: progress.prompt.promptProcessed.Load(), PromptTotal: progress.prompt.promptTotal.Load(), PrefilledTokens: progress.prefilled.Load()}, true
}

// beginStreamPrompt avoids counting the assistant prefill twice once the
// runtime reports the resumed prompt's full length.
func (m *Manager) beginStreamPrompt(id string) {
	if value, ok := m.liveProgress.byID.Load(id); ok {
		p := value.(*liveProgress)
		p.prefilled.Store(p.tokens.Load())
		p.prompt.promptTotal.Store(0)
		p.prompt.promptProcessed.Store(0)
	}
}
