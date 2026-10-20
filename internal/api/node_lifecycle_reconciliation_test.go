package api

import (
	"context"
	"encoding/json"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/workloads"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

func TestReconciledReplacementLifecycleSettlesOriginalAfterExpiry(t *testing.T) {
	for _, tier := range []string{"cold_disk", "hot_vram"} {
		t.Run(tier, func(t *testing.T) {
			for _, corrupt := range []string{"", "fingerprint", "target_id", "original_runtime_identity", "observed_after_fence", "resident", "unknown"} {
				t.Run(corrupt, func(t *testing.T) {
					ctx := context.Background()
					backing := store.NewMemoryStore()
					secret := []byte(strings.Repeat("s", 32))
					server := &Server{workloadStore: backing, commandSecret: secret, log: slog.New(slog.NewTextHandler(io.Discard, nil))}
					now := time.Now().UTC()
					command := &domain.NodeCommand{ID: "original", IdempotencyKey: "original-key", NodeID: "node", Command: "load_model", Status: domain.NodeCommandSent, Uncertain: true, CreatedAt: now.Add(-time.Hour), ExpiresAt: now.Add(-time.Minute), Args: wsproto.CanonicalResidencyCommandArgs("node-a", "model", "old-runtime", "v1", domain.CapabilityContractVersion, "hot_vram", 17)}
					command.Signature, _ = wsproto.SignCommand(nodeCommandPayload(command), secret)
					if _, _, err := backing.CreateNodeCommand(ctx, command); err != nil {
						t.Fatal(err)
					}
					fingerprint := wsproto.ResidencyCommandFingerprint(command.NodeID, command.Command, command.IdempotencyKey, command.Args)
					observed := map[string]any{"action": "load_model", "target_kind": "llamacpp", "target_id": "node-a", "model": "model", "node_id": "node", "runtime_identity": "replacement-runtime", "original_runtime_identity": "old-runtime", "capability_version": "v1", "capability_revision": domain.CapabilityContractVersion, "tier": tier, "resident": tier == "hot_vram", "warm_ram": false, "changed": false, "reconciled": true, "command_id": command.ID, "idempotency_key": command.IdempotencyKey, "command_fingerprint": fingerprint, "fingerprint": fingerprint, "original_command_id": command.ID, "original_idempotency_key": command.IdempotencyKey, "expected_fence": int64(17), "fencing_token": int64(17), "observed_after_fence": int64(17)}
					if tier == "cold_disk" {
						observed["cleaned"], observed["warm_entry_absent"], observed["warm_release_verified"] = true, true, true
						observed["warm_model_bytes"], observed["locked_bytes"] = int64(0), int64(0)
					}
					if corrupt != "" {
						observed[corrupt] = "corrupt"
					}
					server.handleNodeCommandResult(ctx, wsproto.CommandResultPayload{ID: command.ID, NodeID: command.NodeID, OK: tier == "hot_vram", Result: observed, CompletedAt: now})
					settled, err := backing.GetNodeCommand(ctx, command.ID)
					if err != nil {
						t.Fatal(err)
					}
					if corrupt != "" {
						if !settled.Uncertain || settled.Status != domain.NodeCommandSent {
							t.Fatalf("corrupt observation settled original: %+v", settled)
						}
						return
					}
					expected := domain.NodeCommandFailed
					if tier == "hot_vram" {
						expected = domain.NodeCommandSucceeded
					}
					if settled.Uncertain || settled.Status != expected || settled.EvidenceKind != "authoritative_observation" {
						t.Fatalf("original did not settle: %+v", settled)
					}
					var durable map[string]any
					if err := json.Unmarshal(settled.Result, &durable); err != nil || durable["runtime_identity"] != "replacement-runtime" {
						t.Fatalf("replacement observation lost: %+v %v", durable, err)
					}
				})
			}
		})
	}
}

func TestTargetCommandBlockRegistrationAndHeartbeatLeaveOtherTargetServing(t *testing.T) {
	server, manager, stop := testServer(t)
	defer stop()
	gateway := httptest.NewServer(server.Handler())
	defer gateway.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(gateway.URL, "http")+"/ws/node", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer node-a-token"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	send := func(kind wsproto.MsgType, payload any) {
		t.Helper()
		if err := wsjson.Write(ctx, conn, wsproto.Envelope{Type: kind, Payload: mustJSON(payload)}); err != nil {
			t.Fatal(err)
		}
		for {
			var envelope wsproto.Envelope
			if err := wsjson.Read(ctx, conn, &envelope); err != nil {
				t.Fatal(err)
			}
			if envelope.Type == wsproto.MsgAck {
				return
			}
		}
	}
	send(wsproto.MsgRegister, map[string]any{"node_id": "node-a", "ready": true, "unavailable_targets": []string{"node-a-router-a"}})
	for _, id := range []string{"node-a-router-a", "node-a-router-b"} {
		manager.RegisterTarget(workloads.Target{ID: id, NodeID: "node-a", Adapter: "mock", Slots: 1, Enabled: true})
	}
	submit := func(id, target string) *domain.Workload {
		row, _, err := manager.Submit(ctx, domain.WorkloadRequest{ID: id, OwnerID: "owner", Adapter: "mock", PinnedTargetID: target, QueuePolicy: domain.QueueWait, Payload: json.RawMessage("{}")})
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	waiting := submit("waiting-a", "node-a-router-a")
	if waiting.Status != domain.WorkloadWaiting {
		t.Fatalf("pending target admitted: %+v", waiting)
	}
	other := submit("serving-b", "node-a-router-b")
	if other.Status != domain.WorkloadRunning && other.Status != domain.WorkloadSucceeded {
		t.Fatalf("other target stopped serving: %+v", other)
	}
	send(wsproto.MsgHeartbeat, map[string]any{"node_id": "node-a", "ready": true, "unavailable_targets": []string{"node-a-router-a"}})
	send(wsproto.MsgHeartbeat, map[string]any{"node_id": "node-a", "ready": true, "unavailable_targets": []string{}})
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		row, err := manager.Get(ctx, waiting.Request.ID)
		if err != nil {
			t.Fatal(err)
		}
		if row.Status == domain.WorkloadRunning || row.Status == domain.WorkloadSucceeded {
			return
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("settled target did not readmit waiting work: %+v", row)
		}
	}
}

func TestCommandAvailabilityRegistrationRetainsStrictValidation(t *testing.T) {
	for _, body := range []string{
		`{"node_id":"node","node_id":"other"}`,
		`{"node_id":"node","unavailable_targets":[],"unavailable_targets":[]}`,
		`{"node_id":"node","unavailable_targets":[7]}`,
		`{"node_id":"node","unexpected":true}`,
		`{"node_id":"node"} {}`,
	} {
		if _, _, _, err := decodeNodeCommandRegistration([]byte(body)); err == nil {
			t.Fatalf("invalid register accepted: %s", body)
		}
	}
	reg, targets, accelerators, err := decodeNodeCommandRegistration([]byte(`{"node_id":"node","ready":true,"unavailable_targets":["node-a"],"unavailable_accelerators":["node-gpu1"]}`))
	if err != nil || reg.NodeID != "node" || reg.Ready == nil || !*reg.Ready || len(targets) != 1 || len(accelerators) != 1 {
		t.Fatalf("availability register rejected: %+v %v %v %v", reg, targets, accelerators, err)
	}
}
