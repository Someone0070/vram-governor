package nodeagent

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"

	"vram-governor/internal/wsproto"
)

func TestCommandStatusRecoversDurableResultsAfterRestart(t *testing.T) {
	for _, succeeded := range []bool{true, false} {
		name := "failed"
		if succeeded {
			name = "succeeded"
		}
		t.Run(name, func(t *testing.T) {
			cfg := &Config{NodeID: "node", CommandSigningSecret: "command-status-test-secret", CommandStatePath: filepath.Join(t.TempDir(), "commands.json")}
			log := slog.New(slog.NewTextHandler(io.Discard, nil))
			p := newCommandProcessor(cfg, log)
			result := wsproto.CommandResultPayload{ID: "original", NodeID: cfg.NodeID, OK: succeeded, CompletedAt: time.Now().UTC()}
			if !succeeded {
				result.Error = "model failed to load in the runtime"
			}
			p.results["original"], p.results["key:original-key"] = result, result
			if err := p.save(); err != nil {
				t.Fatal(err)
			}
			restarted := newCommandProcessor(cfg, log)
			now := time.Now().UTC()
			query := wsproto.CommandPayload{ID: "lookup", IdempotencyKey: "lookup", NodeID: cfg.NodeID, Command: wsproto.CommandStatus, Args: map[string]any{"original_command_id": "original", "original_idempotency_key": "original-key"}, IssuedAt: now, ExpiresAt: now.Add(time.Minute)}
			query.Signature, _ = wsproto.SignCommand(query, []byte(cfg.CommandSigningSecret))
			reply := restarted.Handle(context.Background(), query)
			body, _ := json.Marshal(reply.Result)
			var status wsproto.CommandStatusResult
			if json.Unmarshal(body, &status) != nil || !reply.OK || status.Status != name || status.Result == nil || status.Result.Error != result.Error {
				t.Fatalf("lost result not recovered: %+v", reply)
			}
		})
	}
}

func TestCommandStatusRunningAndUnknown(t *testing.T) {
	p := newCommandProcessor(&Config{NodeID: "node", CommandSigningSecret: "command-status-test-secret"}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	query := wsproto.CommandPayload{Args: map[string]any{"original_command_id": "original", "original_idempotency_key": "key"}}
	for _, state := range []string{"running", "unknown"} {
		if state == "running" {
			p.activeCommands.Store("original", "key")
			p.mu.Lock()
		} else {
			p.mu.Unlock()
			p.activeCommands.Delete("original")
		}
		result := p.commandStatus(context.Background(), query)
		if result.Result["status"] != state {
			t.Fatalf("expected %s: %+v", state, result)
		}
	}
}
