package workloads

import (
	"bytes"
	"encoding/json"
	"sync"
	"sync/atomic"
)

// Live progress of streaming requests: tokens forwarded to the client so far,
// counted as they pass through. Kept in memory only (writing every token to
// the store would be pointless churn); the console reads it with the
// overview while the stream runs.

type liveProgress struct {
	tokens    atomic.Int64
	maxTokens int64
}

type liveProgressTable struct {
	byID sync.Map // workload id -> *liveProgress
}

var (
	contentDelta   = []byte(`"content":"`)
	reasoningDelta = []byte(`"reasoning_content":"`)
	emptyContent   = []byte(`"content":""`)
)

// countStreamTokens estimates tokens in one forwarded SSE chunk: llama.cpp
// sends about one token per delta.
func countStreamTokens(chunk []byte) int64 {
	n := bytes.Count(chunk, contentDelta) + bytes.Count(chunk, reasoningDelta) - bytes.Count(chunk, emptyContent)
	if n < 0 {
		return 0
	}
	return int64(n)
}

func requestOutputLimit(payload json.RawMessage) int64 {
	var body map[string]any
	if json.Unmarshal(payload, &body) != nil {
		return 0
	}
	return requestMaxTokens(body)
}

func (m *Manager) trackLiveProgress(id string, payload json.RawMessage, emit func([]byte) error) (func([]byte) error, func()) {
	progress := &liveProgress{maxTokens: requestOutputLimit(payload)}
	m.liveProgress.byID.Store(id, progress)
	wrapped := func(chunk []byte) error {
		progress.tokens.Add(countStreamTokens(chunk))
		return emit(chunk)
	}
	return wrapped, func() { m.liveProgress.byID.Delete(id) }
}

// LiveProgress reports tokens streamed so far for a running streaming
// request, and its output limit (0 when unset).
func (m *Manager) LiveProgress(id string) (tokens, maxTokens int64, ok bool) {
	value, found := m.liveProgress.byID.Load(id)
	if !found {
		return 0, 0, false
	}
	progress := value.(*liveProgress)
	return progress.tokens.Load(), progress.maxTokens, true
}
