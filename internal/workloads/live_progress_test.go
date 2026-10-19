package workloads

import (
	"encoding/json"
	"testing"
)

func TestLiveProgressCountsStreamedTokens(t *testing.T) {
	m := &Manager{}
	var forwarded int
	emit, stop := m.trackLiveProgress("wl-1", json.RawMessage(`{"max_tokens":100}`), func(chunk []byte) error { forwarded++; return nil })
	_ = emit([]byte(`data: {"choices":[{"delta":{"role":"assistant","content":""}}]}` + "\n\n"))
	_ = emit([]byte(`data: {"choices":[{"delta":{"reasoning_content":"think"}}]}` + "\n\n"))
	_ = emit([]byte(`data: {"choices":[{"delta":{"content":"Hi"}}]}` + "\n\n" + `data: {"choices":[{"delta":{"content":" there"}}]}` + "\n\n"))
	tokens, limit, ok := m.LiveProgress("wl-1")
	if !ok || tokens != 3 || limit != 100 || forwarded != 3 {
		t.Fatalf("tokens=%d limit=%d ok=%v forwarded=%d", tokens, limit, ok, forwarded)
	}
	stop()
	if _, _, ok := m.LiveProgress("wl-1"); ok {
		t.Fatal("progress kept after the stream ended")
	}
}
