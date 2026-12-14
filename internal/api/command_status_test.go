package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"vram-governor/internal/domain"
	"vram-governor/internal/nodeagent"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

func TestLostResidencyResultRecoveredFromNodeLedger(t *testing.T) {
	for _, variant := range []string{"succeeded", "failed", "unknown", "expired-succeeded", "expired-failed", "expired-unknown", "unknown-loaded", "indeterminate-failed", "measured-succeeded", "running-unloaded", "running-loaded", "running-post-unloaded"} {
		t.Run(variant, func(t *testing.T) {
			state := "unloaded"
			if variant == "unknown-loaded" {
				state = "loaded"
			}
			outcome := strings.TrimPrefix(strings.TrimPrefix(variant, "expired-"), "measured-")
			if variant == "running-unloaded" || variant == "running-post-unloaded" {
				outcome = "failed"
			}
			if variant == "running-loaded" {
				outcome = "succeeded"
			}
			node := newSignedBoundaryNode(t, "node-a", state, filepath.Join(t.TempDir(), "ledger.json"))
			defer node.endpoint.Close()
			original := node.command(t, "lost-command", "lost-key", "load_model", "hot_vram", 1)
			if outcome == "failed" && !strings.HasPrefix(variant, "running-") {
				original.Args["model"] = "missing"
				resignBoundaryCommand(t, &original, []byte(node.cfg.CommandSigningSecret))
			}
			lostError := ""
			if strings.HasPrefix(variant, "running-") {
				if variant == "running-post-unloaded" {
					node.runtime.holdLoadResponse = true
				} else {
					node.runtime.holdNextLoad = true
				}
				activeCtx, activeCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer activeCancel()
				finished := make(chan struct{})
				go func() { defer close(finished); node.handler.Handle(activeCtx, original) }()
				defer func() { activeCancel(); <-finished }()
				for node.runtime.loadCalls.Load() == 0 {
					select {
					case <-activeCtx.Done():
						t.Fatal("load did not start")
					case <-time.After(time.Millisecond):
					}
				}
				node.runtime.mu.Lock()
				node.runtime.state = strings.TrimPrefix(strings.TrimPrefix(variant, "running-"), "post-")
				node.runtime.mu.Unlock()
			}
			if outcome != "unknown" && outcome != "unknown-loaded" && variant != "measured-succeeded" && !strings.HasPrefix(variant, "running-") {
				commandCtx := context.Background()
				if variant == "indeterminate-failed" {
					node.runtime.holdNextLoad = true
					bounded, cancel := context.WithTimeout(commandCtx, 200*time.Millisecond)
					defer cancel()
					commandCtx = bounded
				}
				discarded := node.handler.Handle(commandCtx, original)
				lostError = discarded.Error
				if discarded.OK != (outcome == "succeeded" || outcome == "unknown-loaded") || discarded.Uncertain != (variant == "indeterminate-failed") {
					t.Fatalf("bad lost-result fixture: %+v", discarded)
				}
				node.handler = nodeagent.NewCommandHandler(node.cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			}
			if outcome == "unknown" || outcome == "unknown-loaded" {
				original.IssuedAt = time.Now().UTC().Add(-48 * time.Hour)
				original.ExpiresAt = original.IssuedAt.Add(time.Minute)
				resignBoundaryCommand(t, &original, []byte(node.cfg.CommandSigningSecret))
			}
			if strings.HasPrefix(variant, "expired-") && outcome != "unknown" {
				original.ExpiresAt = time.Now().UTC().Add(-time.Nanosecond)
				resignBoundaryCommand(t, &original, []byte(node.cfg.CommandSigningSecret))
			}
			srv, _, stop := testServer(t)
			defer stop()
			srv.commandSecret = []byte(node.cfg.CommandSigningSecret)
			gateway := httptest.NewServer(srv.Handler())
			defer gateway.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(gateway.URL, "http")+"/ws/node", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer node-a-token"}}})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.CloseNow()
			ready := true
			if err := wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgRegister, Payload: mustJSON(wsproto.RegisterPayload{NodeID: "node-a", Ready: &ready})}); err != nil {
				t.Fatal(err)
			}
			var ack wsproto.Envelope
			if err := wsjson.Read(ctx, conn, &ack); err != nil || ack.Type != wsproto.MsgAck {
				t.Fatalf("register: %v %s", err, ack.Type)
			}
			row := &domain.NodeCommand{ID: original.ID, IdempotencyKey: original.IdempotencyKey, NodeID: original.NodeID, Command: original.Command, Args: original.Args, Signature: original.Signature, CreatedAt: original.IssuedAt, ExpiresAt: original.ExpiresAt, Status: domain.NodeCommandSent, Uncertain: true, Attempts: 1, UpdatedAt: time.Now().UTC()}
			if variant == "measured-succeeded" || variant == "indeterminate-failed" || strings.HasPrefix(variant, "running-") {
				if variant == "measured-succeeded" {
					row.Uncertain = false
					row.Status = domain.NodeCommandQueued
				} else {
					sent := time.Now().Add(-time.Second)
					row.SentAt = &sent
				}
				finished := time.Now().UTC()
				sent := finished.Add(-20 * time.Millisecond)
				if _, _, err := srv.workloadStore.CreateNodeCommand(ctx, &domain.NodeCommand{ID: "measured-load", IdempotencyKey: "measured-load", NodeID: row.NodeID, Command: row.Command, Status: domain.NodeCommandSucceeded, SentAt: &sent, CompletedAt: &finished, CreatedAt: sent, ExpiresAt: finished}); err != nil {
					t.Fatal(err)
				}
			}
			stored, _, err := srv.workloadStore.CreateNodeCommand(ctx, row)
			if err != nil {
				t.Fatal(err)
			}
			commands := make(chan string, 8)
			go func() {
				for {
					var envelope wsproto.Envelope
					if wsjson.Read(ctx, conn, &envelope) != nil {
						return
					}
					if envelope.Type != wsproto.MsgCommand {
						continue
					}
					var command wsproto.CommandPayload
					if json.Unmarshal(envelope.Payload, &command) != nil {
						return
					}
					commands <- command.Command
					result := wsproto.CommandResultPayload{}
					if strings.HasPrefix(variant, "running-") && command.Command == wsproto.CommandStatus {
						result = wsproto.CommandResultPayload{ID: command.ID, NodeID: "node-a", OK: true, CompletedAt: time.Now().UTC(), Result: map[string]any{"command_id": original.ID, "idempotency_key": original.IdempotencyKey, "status": "running"}}
					} else {
						result = node.handler.Handle(ctx, command)
					}
					if variant == "measured-succeeded" && command.Command == "load_model" {
						continue
					}
					if wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgCommandResult, Payload: mustJSON(result)}) != nil {
						return
					}
				}
			}()
			if variant == "measured-succeeded" {
				_, err = srv.waitForNodeCommand(ctx, stored)
			} else {
				_, err = srv.reconcileUncertainNodeCommand(ctx, stored)
			}
			if (err == nil) != (outcome == "succeeded" || outcome == "unknown-loaded") {
				t.Fatalf("variant %s err=%v", variant, err)
			}
			settled, getErr := srv.workloadStore.GetNodeCommand(ctx, row.ID)
			if getErr != nil || settled.Uncertain || (settled.Status != domain.NodeCommandSucceeded && settled.Status != domain.NodeCommandFailed) {
				t.Fatalf("unsettled: %+v %v", settled, getErr)
			}
			if variant == "measured-succeeded" {
				if first := <-commands; first != "load_model" {
					t.Fatalf("initial delivery: %s", first)
				}
			}
			if lostError != "" && err != nil && !strings.Contains(err.Error(), lostError) {
				t.Fatalf("node failure was lost: %v; wanted %s", err, lostError)
			}
			if first := <-commands; first != wsproto.CommandStatus {
				t.Fatalf("recovery sent %s before ledger query", first)
			}
			if node.runtime.loadCalls.Load() > 1 {
				t.Fatal("lost result replayed load mutation")
			}
			if variant == "unknown" && node.runtime.loadCalls.Load() != 0 {
				t.Fatal("unknown command executed a load")
			}
		})
	}
}

func TestRecoveryWaitUsesMeasuredCommandDuration(t *testing.T) {
	backing := store.NewMemoryStore()
	srv := &Server{workloadStore: backing}
	now := time.Now().UTC()
	for _, sample := range []struct {
		id, command string
		duration    time.Duration
	}{{"short", "load_model", 7 * time.Second}, {"long", "load_model", 19 * time.Second}, {"other", "unload_model", time.Hour}} {
		sent := now.Add(-sample.duration)
		finished := now
		_, _, err := backing.CreateNodeCommand(context.Background(), &domain.NodeCommand{ID: sample.id, IdempotencyKey: sample.id, NodeID: "node", Command: sample.command, Status: domain.NodeCommandSucceeded, SentAt: &sent, CompletedAt: &finished, CreatedAt: sent})
		if err != nil {
			t.Fatal(err)
		}
	}
	command := &domain.NodeCommand{NodeID: "node", Command: "load_model"}
	if got := srv.measuredNodeCommandDuration(context.Background(), command); got != 19*time.Second {
		t.Fatalf("wait=%s; wanted measured load duration", got)
	}
	command.Command = "offload_model"
	if got := srv.measuredNodeCommandDuration(context.Background(), command); got != 0 {
		t.Fatalf("invented wait without observations: %s", got)
	}
}
