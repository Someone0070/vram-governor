package nodeagent

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"vram-governor/internal/wsproto"
)

func TestB8CommandStatusReflectsRuntimeActivity(t *testing.T) {
	for _, state := range []string{"loaded", "unloaded", "loading"} {
		t.Run(state, func(t *testing.T) {
			runtime := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, "{\"data\":[{\"id\":\"qwen\",\"status\":%q}]}", state)
			}))
			defer runtime.Close()
			cfg := &Config{NodeID: "node"}
			cfg.LlamaCPP.Servers = []LlamaCPPServerConfig{{ID: "split", Endpoint: runtime.URL, RouterManaged: true}}
			p := newCommandProcessor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			original := wsproto.CommandPayload{ID: "load", IdempotencyKey: "key", Command: "load_model", Args: map[string]any{"target_id": "node-split", "model": "qwen"}}
			probe := &runtimeLoadProbe{command: original, check: make(chan struct{}, 1)}
			probe.polling.Store(true)
			p.runtimeLoads.Store(original.ID, probe)
			p.activeCommands.Store(original.ID, original.IdempotencyKey)
			p.mu.Lock()
			defer p.mu.Unlock()
			result := p.commandStatus(context.Background(), wsproto.CommandPayload{Args: map[string]any{"original_command_id": "load", "original_idempotency_key": "key"}})
			want := "unknown"
			if state == "loading" {
				want = "running"
			}
			if result.Result["status"] != want {
				t.Fatalf("runtime %s reported %v", state, result.Result["status"])
			}
			select {
			case <-probe.check:
				if state == "loading" {
					t.Fatal("interrupted an active load")
				}
			default:
				if state != "loading" {
					t.Fatal("inactive runtime did not wake original handler")
				}
			}
		})
	}
}
