package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/edge"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func TestPhase4bRuntimeDropContinuesOnAnotherPlacement(t *testing.T) {
	for _, kind := range []string{"chat", "completion", "responses"} {
		for _, mode := range []string{"direct", "edge", "edge-restart", "exhausted"} {
			t.Run(kind+"/"+mode, func(t *testing.T) { testRuntimeDropContinuation(t, kind, mode) })
		}
	}
}

func testRuntimeDropContinuation(t *testing.T, kind, mode string) {
	t.Helper()
	backing := store.NewMemoryStore()
	drop := make(chan struct{})
	var dropOnce sync.Once
	defer dropOnce.Do(func() { close(drop) })
	var aCalls, bCalls atomic.Int32
	delta := func(w http.ResponseWriter, text string) {
		switch kind {
		case "responses":
			fmt.Fprintf(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\n", text)
		case "completion":
			fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"text\":%q}]}\n\n", text)
		default:
			phaseDelta(w, text)
		}
		w.(http.Flusher).Flush()
	}
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			w.WriteHeader(503)
			return
		}
		aCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		delta(w, "alpha ")
		select {
		case <-drop:
		case <-r.Context().Done():
		}
	}))
	defer a.Close()
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			if mode == "exhausted" && bCalls.Load() > 0 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			io.WriteString(w, "{}")
			return
		}
		bCalls.Add(1)
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		json.Unmarshal(raw, &body)
		if kind == "completion" {
			if body["prompt"] != "question alpha " {
				t.Errorf("resumed prompt: %s", raw)
			}
		} else {
			key := "messages"
			if kind == "responses" {
				key = "input"
			}
			messages, _ := body[key].([]any)
			if len(messages) == 0 {
				t.Errorf("missing assistant prefill: %s", raw)
			} else {
				last, _ := messages[len(messages)-1].(map[string]any)
				if last["role"] != "assistant" || last["content"] != "alpha " || body["continue_final_message"] != "content" || body["add_generation_prompt"] != false {
					t.Errorf("unsafe prefill: %s", raw)
				}
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		delta(w, "beta")
		if mode == "exhausted" {
			return
		}
		if kind == "responses" {
			io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":6,\"output_tokens\":2,\"total_tokens\":8},\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"beta\"}]}]}}\n\n")
		} else {
			io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"length\"}],\"usage\":{\"prompt_tokens\":6,\"completion_tokens\":2,\"total_tokens\":8}}\n\ndata: [DONE]\n\n")
		}
	}))
	defer b.Close()
	configure := func(enabled bool) func(*workloads.Manager) {
		return func(m *workloads.Manager) {
			target := m.Targets()[0]
			for _, v := range m.Targets() {
				if v.ID == "target-1" {
					target = v
				}
			}
			target.Endpoint = b.URL
			target.Models = []string{"m0"}
			target.ResidentModels = []string{"m0"}
			target.Enabled = enabled
			m.RegisterTarget(target)
		}
	}
	socket := ""
	if mode == "edge" || mode == "edge-restart" {
		dir, err := os.MkdirTemp("", "p4b-")
		if err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
		socket = filepath.Join(dir, "core.sock")
	}
	core := startPhaseCore(t, backing, a.URL, socket, configure(false))
	if mode == "exhausted" {
		// Both routers remain unavailable after their first interruption. Seed
		// measured load evidence so the attached stream has a recovery deadline.
		for _, target := range core.manager.Targets() {
			if err := backing.AppendCapability(context.Background(), capability.Record{ID: "load-" + target.ID, At: time.Now(), Kind: "load", Load: &capability.LoadObservation{TargetID: target.ID, Model: "m0", Cards: []string{target.AcceleratorID}, Outcome: "loaded", WallSeconds: 1}}); err != nil {
				t.Fatal(err)
			}
		}
	}
	defer func() { core.stop() }()
	publicURL := core.http.URL
	client := core.http.Client()
	if mode == "edge" || mode == "edge-restart" {
		proxy := edge.New(edge.Config{CoreSocketPath: socket})
		defer proxy.Close()
		public := httptest.NewServer(proxy)
		defer public.Close()
		publicURL = public.URL
		client = public.Client()
	}
	path := "/v1/chat/completions"
	body := `{"model":"m0","messages":[{"role":"user","content":"question"}],"stream":true,"max_tokens":20}`
	if kind == "completion" {
		path = "/v1/completions"
		body = `{"model":"m0","prompt":"question ","stream":true,"max_tokens":20}`
	}
	if kind == "responses" {
		path = "/v1/responses"
		body = `{"model":"m0","input":"question","stream":true,"max_output_tokens":20}`
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, publicURL+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer test-only-token")
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	reader := bufio.NewReader(resp.Body)
	var output strings.Builder
	for !strings.Contains(output.String(), "alpha ") {
		line, err := reader.ReadString('\n')
		output.WriteString(line)
		if err != nil {
			t.Fatalf("prefix: %v %s", err, output.String())
		}
	}
	// Consume the complete event before forcing the two failures to coincide.
	for {
		line, err := reader.ReadString('\n')
		output.WriteString(line)
		if err != nil {
			t.Fatal(err)
		}
		if line == "\n" {
			break
		}
	}
	if mode == "edge-restart" {
		core.stop()
		dropOnce.Do(func() { close(drop) })
		core = startPhaseCore(t, backing, a.URL, socket, configure(true), func(m *workloads.Manager) {
			for _, target := range m.Targets() {
				if target.ID == "target-0" {
					target.Enabled = false
					m.RegisterTarget(target)
				}
			}
		})
	} else {
		configure(true)(core.manager)
		dropOnce.Do(func() { close(drop) })
	}
	rest, err := io.ReadAll(reader)
	output.Write(rest)
	if err != nil {
		t.Fatal(err)
	}
	if mode == "exhausted" {
		if !strings.Contains(output.String(), "stream recovery exhausted all 2 candidate placements") || !strings.Contains(output.String(), "attempt 1 on target-0") || !strings.Contains(output.String(), "attempt 2 on target-1") {
			t.Fatalf("missing exhaustion evidence: %s", output.String())
		}
		phaseEventually(t, func() bool {
			rows := phaseRows(t, backing)
			return len(rows) == 1 && rows[0].Status == domain.WorkloadFailed
		})
		return
	}
	var text strings.Builder
	var usage map[string]float64
	finish := ""
	for _, line := range strings.Split(output.String(), "\n") {
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		var event struct {
			Type, Delta string
			Choices     []struct {
				Text         string
				Delta        struct{ Content string }
				FinishReason string `json:"finish_reason"`
			}
			Usage    map[string]float64
			Response struct{ Usage map[string]float64 }
		}
		if json.Unmarshal([]byte(strings.TrimSpace(strings.TrimPrefix(line, "data:"))), &event) != nil {
			continue
		}
		if event.Type == "response.output_text.delta" {
			text.WriteString(event.Delta)
		}
		for _, c := range event.Choices {
			text.WriteString(c.Text)
			text.WriteString(c.Delta.Content)
			if c.FinishReason != "" {
				finish = c.FinishReason
			}
		}
		if event.Usage != nil {
			usage = event.Usage
		}
		if event.Response.Usage != nil {
			usage = event.Response.Usage
		}
	}
	if text.String() != "alpha beta" || aCalls.Load() != 1 || bCalls.Load() != 1 {
		t.Fatalf("continuation text=%q A=%d B=%d raw=%s", text.String(), aCalls.Load(), bCalls.Load(), output.String())
	}
	key := "completion_tokens"
	if kind == "responses" {
		key = "output_tokens"
	} else if finish != "length" {
		t.Errorf("final finish_reason=%q", finish)
	}
	if usage[key] != 3 || usage["total_tokens"] != 9 {
		t.Errorf("usage=%v raw=%s", usage, output.String())
	}
	phaseEventually(t, func() bool {
		rows := phaseRows(t, backing)
		return len(rows) == 1 && rows[0].Status == domain.WorkloadSucceeded
	})
	var held struct{ Usage map[string]float64 }
	if err := json.Unmarshal(phaseRows(t, backing)[0].InlineOutput, &held); err != nil || held.Usage[key] != 3 || held.Usage["total_tokens"] != 9 {
		t.Errorf("held usage=%v error=%v", held.Usage, err)
	}
}

func TestPhase4bToolRuntimeInterruptionIsCounted(t *testing.T) {
	for _, delivered := range []bool{false, true} {
		t.Run(fmt.Sprint("delivered=", delivered), func(t *testing.T) {
			var calls atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/models" {
					w.WriteHeader(503)
					return
				}
				calls.Add(1)
				if !delivered {
					w.WriteHeader(502)
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call\",\"type\":\"function\",\"function\":{\"name\":\"tool\",\"arguments\":\"{\"}}]}}]}\n\n")
			}))
			defer backend.Close()
			var retries atomic.Int32
			alternate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/models" {
					return
				}
				retries.Add(1)
				raw, _ := io.ReadAll(r.Body)
				if strings.Contains(string(raw), "continue_final_message") || strings.Contains(string(raw), "assistant") {
					t.Errorf("tool request used partial prefill: %s", raw)
				}
				w.Header().Set("Content-Type", "text/event-stream")
				io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call\",\"type\":\"function\",\"function\":{\"name\":\"tool\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n")
			}))
			defer alternate.Close()
			dir, err := os.MkdirTemp("", "p4bt-")
			if err != nil {
				t.Fatal(err)
			}
			defer os.RemoveAll(dir)
			socket := filepath.Join(dir, "core.sock")
			backing := store.NewMemoryStore()
			core := startPhaseCore(t, backing, backend.URL, socket, func(m *workloads.Manager) {
				for _, target := range m.Targets() {
					if target.ID == "target-1" {
						target.Models = []string{"m0"}
						target.ResidentModels = []string{"m0"}
						target.Endpoint = alternate.URL
						m.RegisterTarget(target)
					}
				}
			})
			defer core.stop()
			proxy := edge.New(edge.Config{CoreSocketPath: socket})
			defer proxy.Close()
			public := httptest.NewServer(proxy)
			defer public.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			resp, err := phasePost(ctx, public.Client(), public.URL, `{"model":"m0","messages":[{"role":"user","content":"question"}],"tools":[{"type":"function","function":{"name":"tool","parameters":{"type":"object"}}}],"stream":true}`)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			raw, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			if delivered {
				if !strings.Contains(string(raw), "edge_tool_resume_unsafe") || core.api.toolResumeErrors.Load() != 1 || proxy.ToolInterruptions.Load() != 1 || retries.Load() != 0 {
					t.Fatalf("tool interruption not counted or replayed: raw=%s core=%d edge=%d retries=%d", raw, core.api.toolResumeErrors.Load(), proxy.ToolInterruptions.Load(), retries.Load())
				}
			} else if !strings.Contains(string(raw), "[DONE]") || retries.Load() != 1 || calls.Load() != 1 || core.api.toolResumeErrors.Load() != 0 || proxy.ToolInterruptions.Load() != 0 {
				t.Fatalf("pre-output tool request did not rerun safely: %s A=%d B=%d", raw, calls.Load(), retries.Load())
			}
		})
	}
}
