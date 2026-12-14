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
	live, ok := m.LiveProgress("wl-1")
	if !ok || live.Tokens != 3 || live.MaxTokens != 100 || forwarded != 3 {
		t.Fatalf("live=%+v ok=%v forwarded=%d", live, ok, forwarded)
	}
	stop()
	if _, ok := m.LiveProgress("wl-1"); ok {
		t.Fatal("progress kept after the stream ended")
	}
}

func TestLiveProgressTurnsPromptProgressIntoComments(t *testing.T) {
	m := &Manager{}
	var sent []string
	emit, stop := m.trackLiveProgress("wl-2", json.RawMessage(`{}`), func(chunk []byte) error { sent = append(sent, string(chunk)); return nil })
	defer stop()
	_ = emit([]byte(`data: {"choices":[{"delta":{}}],"prompt_progress":{"total":20000,"cache":1000,"processed":3096,"time_ms":900}}` + "\n\n"))
	live, _ := m.LiveProgress("wl-2")
	if live.PromptProcessed != 4096 || live.PromptTotal != 20000 || live.Tokens != 0 {
		t.Fatalf("live %+v", live)
	}
	if len(sent) != 1 || sent[0] != ": reading prompt 4096/20000\n\n" {
		t.Fatalf("client got %q", sent)
	}
	_ = emit([]byte(`data: {"choices":[{"delta":{"content":"Hi"}}]}` + "\n\n"))
	if live, _ := m.LiveProgress("wl-2"); live.Tokens != 1 || len(sent) != 2 {
		t.Fatalf("live %+v sent %q", live, sent)
	}
}

func TestResumedStreamCountsAssistantPrefillOnlyOnce(t *testing.T) {
	m := &Manager{}
	emit, stop := m.trackLiveProgress("resumed", json.RawMessage(`{"max_tokens":1000}`), func([]byte) error { return nil })
	defer stop()
	delta := []byte("data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n")
	_ = emit(delta)
	_ = emit(delta)
	m.beginStreamPrompt("resumed")
	_ = emit([]byte("data: {\"prompt_progress\":{\"total\":102,\"processed\":102}}\n\n"))
	_ = emit(delta)
	used, written := m.placementUsage(activePlacement{workloadID: "resumed", contextTokens: 1100, outputTokens: 1000})
	if used != 103 || written != 3 {
		t.Fatalf("used=%d written=%d; assistant prefill was counted twice", used, written)
	}
}
