package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"vram-governor/internal/domain"
	"vram-governor/internal/nodeagent"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

type registrationRecoveryStore struct {
	store.WorkloadStore
	scans atomic.Int32
}

func (s *registrationRecoveryStore) ListNodeCommandRecovery(ctx context.Context, nodeID, originalID string) ([]*domain.NodeCommand, error) {
	if nodeID == "node-a" && originalID == "" {
		s.scans.Add(1)
	}
	return s.WorkloadStore.ListNodeCommandRecovery(ctx, nodeID, originalID)
}

func TestRouterLoadRecoveryAfterLedgerReset(t *testing.T) {
	for _, trigger := range []string{"admission", "registration"} {
		for _, state := range []string{"unloaded", "loaded", "loading", "fresh", "offline", "silent"} {
			t.Run(trigger+"/"+state, func(t *testing.T) {
				ledger := filepath.Join(t.TempDir(), "ledger.json")
				node := newSignedBoundaryNode(t, "node-a", "unloaded", ledger)
				defer node.endpoint.Close()
				original := node.command(t, "pre-reset-load", "pre-reset-key", "load_model", "hot_vram", 1)
				// Execute once and lose the result, then replace the agent's ledger.
				if result := node.handler.Handle(context.Background(), original); !result.OK {
					t.Fatalf("fixture load: %+v", result)
				}
				if err := os.Rename(ledger, ledger+".quarantined"); err != nil {
					t.Fatal(err)
				}
				// A replacement agent has no primary, journal, or recovery anchor.
				node.cfg.CommandStatePath = filepath.Join(t.TempDir(), "replacement-ledger.json")
				node.handler = nodeagent.NewCommandHandler(node.cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
				node.runtime.mu.Lock()
				node.runtime.state = state
				if state == "fresh" || state == "offline" || state == "silent" {
					node.runtime.state = "unloaded"
				}
				node.runtime.mu.Unlock()
				original.IssuedAt = time.Now().UTC().Add(-48 * time.Hour)
				original.ExpiresAt = original.IssuedAt.Add(time.Minute)
				if state == "fresh" {
					original.IssuedAt = time.Now().UTC()
					original.ExpiresAt = original.IssuedAt.Add(time.Minute)
				}
				resignBoundaryCommand(t, &original, []byte(node.cfg.CommandSigningSecret))
				cfg := &Config{}
				cfg.Auth.Credentials = []CredentialConfig{{ID: "node-a", Token: "node-a-token", Plane: "node", NodeID: "node-a", Scopes: []string{"node:connect", "node:report"}}}
				srv := NewServer(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), store.NewMemoryStore(), nil, nil)
				defer srv.Close()
				srv.commandSecret = []byte(node.cfg.CommandSigningSecret)
				recoveryStore := &registrationRecoveryStore{WorkloadStore: srv.workloadStore}
				srv.workloadStore = recoveryStore
				if state == "silent" {
					srv.nodeCommandExpiry = 150 * time.Millisecond
				}
				// Keep autonomous timers out of this single-pass assertion. Registration
				// and admission must recover now even when a durable retry is not due.
				future := time.Now().UTC().Add(time.Hour)
				row := &domain.NodeCommand{ID: original.ID, NodeID: original.NodeID, IdempotencyKey: original.IdempotencyKey, Command: original.Command, Args: original.Args, Signature: original.Signature, Status: domain.NodeCommandSent, Uncertain: true, Attempts: 1, CreatedAt: original.IssuedAt, SentAt: &original.IssuedAt, ExpiresAt: original.ExpiresAt, RecoveryNextAt: &future}
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				finished := time.Now().UTC()
				sent := finished.Add(-time.Second)
				if _, _, err := srv.workloadStore.CreateNodeCommand(ctx, &domain.NodeCommand{ID: "sample", NodeID: row.NodeID, IdempotencyKey: "sample", Command: "load_model", Status: domain.NodeCommandSucceeded, SentAt: &sent, CompletedAt: &finished, CreatedAt: sent}); err != nil {
					t.Fatal(err)
				}
				seed := func() {
					if _, _, err := srv.workloadStore.CreateNodeCommand(ctx, row); err != nil {
						t.Fatal(err)
					}
					if _, _, err := srv.workloadStore.CreateResidencyTransition(ctx, &domain.ResidencyTransition{ID: "transition", IdempotencyKey: row.IdempotencyKey, TargetID: fmt.Sprint(row.Args["target_id"]), Model: "model", ToTier: domain.ResidencyHotVRAM, Status: domain.ResidencyTransitionRunning, FencingToken: 1, CreatedAt: row.CreatedAt}); err != nil {
						t.Fatal(err)
					}
				}
				if trigger == "registration" {
					seed()
				}
				var statusReads atomic.Int32
				var conn *websocket.Conn
				gateway := httptest.NewServer(srv.Handler())
				defer gateway.Close()
				if state != "offline" {
					var err error
					conn, _, err = websocket.Dial(ctx, "ws"+strings.TrimPrefix(gateway.URL, "http")+"/ws/node", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer node-a-token"}}})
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
						t.Fatalf("register: %v %+v", err, ack)
					}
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
							if command.Command == wsproto.CommandStatus {
								statusReads.Add(1)
								if state == "silent" {
									continue
								}
							}
							result := node.handler.Handle(ctx, command)
							if wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgCommandResult, Payload: mustJSON(result)}) != nil {
								return
							}
						}
					}()
				}
				if trigger == "admission" {
					seed()
					attemptCtx, attemptCancel := context.WithTimeout(ctx, 500*time.Millisecond)
					_, _, err := srv.createRouterCommand(attemptCtx, &domain.NodeCommand{ID: "next-load", NodeID: row.NodeID, IdempotencyKey: "next-key", Command: "load_model", Args: row.Args, Status: domain.NodeCommandQueued, CreatedAt: time.Now().UTC()})
					attemptCancel()
					if state == "unloaded" || state == "loaded" {
						if err != nil {
							t.Fatalf("stale owner still blocked: %v", err)
						}
					} else if !errors.Is(err, store.ErrNodeCommandConflict) || !strings.Contains(err.Error(), "age=") || !strings.Contains(err.Error(), "status=sent") || !strings.Contains(err.Error(), "uncertain=true") {
						t.Fatalf("missing blocker details: %v", err)
					}
				}
				if trigger == "registration" && (state == "loading" || state == "silent") {
					for statusReads.Load() == 0 {
						select {
						case <-ctx.Done():
							t.Fatal("registration did not query ledger")
						case <-time.After(time.Millisecond):
						}
					}
					if state == "silent" {
						// The signed read expires without a reply. The registration
						// snapshot must not restart or spin on this missing ledger.
						time.Sleep(2 * srv.nodeCommandExpiry)
						if recoveryStore.scans.Load() != 1 || statusReads.Load() != 1 {
							t.Fatalf("unbounded registration pass: scans=%d queries=%d", recoveryStore.scans.Load(), statusReads.Load())
						}
					}
				}
				want := domain.NodeCommandSent
				if state == "unloaded" {
					want = domain.NodeCommandFailed
				}
				if state == "loaded" {
					want = domain.NodeCommandSucceeded
				}
				for {
					current, err := srv.workloadStore.GetNodeCommand(ctx, row.ID)
					if err != nil {
						t.Fatal(err)
					}
					if current.Status == want {
						if want != domain.NodeCommandSent && current.Uncertain {
							t.Fatal("terminal command still uncertain")
						}
						break
					}
					select {
					case <-ctx.Done():
						t.Fatalf("command status=%s wanted %s", current.Status, want)
					case <-time.After(time.Millisecond):
					}
				}
				if want != domain.NodeCommandSent {
					for {
						transition, err := srv.workloadStore.GetResidencyTransition(ctx, "transition")
						if err != nil {
							t.Fatal(err)
						}
						expected := domain.ResidencyTransitionFailed
						if want == domain.NodeCommandSucceeded {
							expected = domain.ResidencyTransitionSucceeded
						}
						if transition.Status == expected {
							if transition.ObservedTier == "" || transition.RuntimeIdentity != node.identity {
								t.Fatalf("missing runtime observation: %+v", transition)
							}
							break
						}
						select {
						case <-ctx.Done():
							t.Fatalf("transition remained %s", transition.Status)
						case <-time.After(time.Millisecond):
						}
					}
					if statusReads.Load() < 1 || (trigger == "registration" && statusReads.Load() != 1) {
						t.Fatalf("registration/admission pass queried ledger %d times", statusReads.Load())
					}
				}
				if state == "offline" && statusReads.Load() != 0 {
					t.Fatal("queried offline node")
				}
				if node.runtime.loadCalls.Load() != 1 {
					t.Fatal("recovery replayed load")
				}
			})
		}
	}
}

func TestLoadRecoveryBoundIncludesOneCadence(t *testing.T) {
	backing := store.NewMemoryStore()
	srv := &Server{workloadStore: backing}
	ctx := context.Background()
	now := time.Now().UTC()
	sent := now.Add(-time.Hour)
	_, _, err := backing.CreateNodeCommand(ctx, &domain.NodeCommand{ID: "sample", NodeID: "node", IdempotencyKey: "sample", Command: "load_model", Status: domain.NodeCommandSucceeded, SentAt: &sent, CompletedAt: &now})
	if err != nil {
		t.Fatal(err)
	}
	row := &domain.NodeCommand{NodeID: "node", Command: "load_model", CreatedAt: time.Now().Add(-time.Hour)}
	if srv.nodeCommandOverdue(ctx, row) {
		t.Fatal("omitted recovery cadence")
	}
	row.CreatedAt = row.CreatedAt.Add(-srv.nodeRecoveryDelay(ctx, row))
	if !srv.nodeCommandOverdue(ctx, row) {
		t.Fatal("did not recover after measured duration plus cadence")
	}
}

func TestRecoveryPromotionCannotReopenSettledLedgerLoad(t *testing.T) {
	for _, status := range []domain.NodeCommandStatus{domain.NodeCommandSucceeded, domain.NodeCommandFailed} {
		t.Run(string(status), func(t *testing.T) {
			backing := store.NewMemoryStore()
			srv := &Server{workloadStore: backing}
			row, _, err := backing.CreateNodeCommand(context.Background(), &domain.NodeCommand{ID: "load", NodeID: "node", IdempotencyKey: "key", Command: "load_model", Status: status, EvidenceKind: "node_command_ledger"})
			if err != nil {
				t.Fatal(err)
			}
			stale := *row
			stale.Status = domain.NodeCommandSent
			stale.Uncertain = true
			current, err := srv.promoteResidencyCommand(context.Background(), &stale)
			if err != nil || current.Status != status || current.Uncertain || current.Revision != row.Revision {
				t.Fatalf("reopened settled ledger result: %+v %v", current, err)
			}
		})
	}
}

func TestRecoveryWaitExcludesReconciliationLatency(t *testing.T) {
	backing := store.NewMemoryStore()
	srv := &Server{workloadStore: backing}
	ctx := context.Background()
	now := time.Now().UTC()
	for _, sample := range []struct {
		id, kind string
		duration time.Duration
		result   string
	}{
		{"measured", "", 7 * time.Second, "{}"},
		{"observed", "authoritative_observation", 48 * time.Hour, "{}"},
		{"legacy-observed", "node_command_ledger", 48 * time.Hour, "{\"reconciled\":true}"},
	} {
		sent := now.Add(-sample.duration)
		_, _, err := backing.CreateNodeCommand(ctx, &domain.NodeCommand{ID: sample.id, NodeID: "node", IdempotencyKey: sample.id, Command: "load_model", Status: domain.NodeCommandSucceeded, EvidenceKind: sample.kind, Result: json.RawMessage(sample.result), SentAt: &sent, CompletedAt: &now})
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := srv.measuredNodeCommandDuration(ctx, &domain.NodeCommand{NodeID: "node", Command: "load_model"}); got != 7*time.Second {
		t.Fatalf("recovery latency polluted measured duration: %s", got)
	}
}
