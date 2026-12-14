package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
	"vram-governor/internal/wsproto"
)

type progressRecoveryScanBarrier struct {
	store.WorkloadStore
	scanned chan struct{}
	once    sync.Once
}

func (b *progressRecoveryScanBarrier) ListNodeCommandRecovery(ctx context.Context, node, parent string) ([]*domain.NodeCommand, error) {
	rows, err := b.WorkloadStore.ListNodeCommandRecovery(ctx, node, parent)
	b.once.Do(func() { close(b.scanned) })
	return rows, err
}

func TestProgressAdminVisibilityAndTrace(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	for _, path := range []string{"/v1/admin/progress", "/v1/admin/planner"} {
		for _, tc := range []struct {
			token string
			want  int
		}{{"", 401}, {"alice-token", 403}, {"admin-token", 200}} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.RemoteAddr = "127.0.0.1:1234"
			req.Header.Set("Authorization", "Bearer "+tc.token)
			response := httptest.NewRecorder()
			srv.Handler().ServeHTTP(response, req)
			if response.Code != tc.want {
				t.Fatalf("%s %q: %d %s", path, tc.token, response.Code, response.Body.String())
			}
			if tc.want == 200 && path == "/v1/admin/planner" && !strings.Contains(response.Body.String(), "\"progress\"") {
				t.Fatal("planner omitted safe mode visibility")
			}
		}
	}
	now := time.Now().UTC().Add(-time.Second)
	payload, _ := json.Marshal(workloads.ProgressStatus{Model: "gemma", Adapter: "llamacpp", Step: 2, State: "escalating", Blockers: []string{"planner is draining"}, SafeMode: true, Since: now.Add(-time.Second)})
	if err := srv.workloadStore.AppendAuditEvent(context.Background(), &domain.AuditEvent{ID: "progress-event", OwnerID: "progress-watchdog", Timestamp: now, Type: "progress.escalation", Severity: "warning", Payload: payload}); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/admin/trace", nil)
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer admin-token")
	response := httptest.NewRecorder()
	srv.Handler().ServeHTTP(response, req)
	if response.Code != 200 || !strings.Contains(response.Body.String(), "progress.escalation") || !strings.Contains(response.Body.String(), "planner is draining") {
		t.Fatalf("missing progress trace: %s", response.Body.String())
	}
}

func TestProgressNodeRefreshRecoversLostResult(t *testing.T) {
	node := newSignedBoundaryNode(t, "node-a", "unloaded", filepath.Join(t.TempDir(), "progress-ledger.json"))
	defer node.endpoint.Close()
	original := node.command(t, "lost-progress-command", "lost-progress-key", "load_model", "hot_vram", 1)
	discarded := node.handler.Handle(context.Background(), original)
	if !discarded.OK {
		t.Fatalf("fixture: %+v", discarded)
	}
	srv, _, stop := testServer(t)
	defer stop()
	srv.commandSecret = []byte(node.cfg.CommandSigningSecret)
	barrier := &progressRecoveryScanBarrier{WorkloadStore: srv.workloadStore, scanned: make(chan struct{})}
	srv.workloadStore = barrier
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
		t.Fatalf("register: %v", err)
	}
	select {
	case <-barrier.scanned:
	case <-ctx.Done():
		t.Fatal("registration recovery scan did not complete")
	}
	sent := time.Now().Add(-time.Minute)
	if _, _, err := srv.workloadStore.CreateNodeCommand(ctx, &domain.NodeCommand{ID: original.ID, IdempotencyKey: original.IdempotencyKey, NodeID: original.NodeID, Command: original.Command, Args: original.Args, Signature: original.Signature, CreatedAt: sent, SentAt: &sent, ExpiresAt: original.ExpiresAt, Status: domain.NodeCommandSent, Attempts: 1, UpdatedAt: sent}); err != nil {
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
			result := node.handler.Handle(ctx, command)
			// Refresh is independently acknowledged here; the R9 command is processed
			// by the real node ledger with its exact signed original envelope.
			if command.Command == "refresh_capabilities" {
				result = wsproto.CommandResultPayload{ID: command.ID, NodeID: "node-a", OK: true, CompletedAt: time.Now(), Result: map[string]any{}}
			}
			if wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgCommandResult, Payload: mustJSON(result)}) != nil {
				return
			}
		}
	}()
	if err := srv.recoverProgressNode(ctx, "node-a", time.Millisecond); err != nil {
		t.Fatal(err)
	}
	row, err := srv.workloadStore.GetNodeCommand(ctx, original.ID)
	if err != nil || row.Status != domain.NodeCommandSucceeded || row.Uncertain {
		t.Fatalf("lost result not settled: %+v %v", row, err)
	}
	seen := map[string]bool{}
	for len(commands) > 0 {
		seen[<-commands] = true
	}
	if !seen[wsproto.CommandStatus] || !seen["refresh_capabilities"] || seen["load_model"] {
		t.Fatalf("recovery commands: %v", seen)
	}
	if node.runtime.loadCalls.Load() != 1 {
		t.Fatal("watchdog replayed the mutation")
	}
}

func TestProgressAlertConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "controller.yaml")
	if err := os.WriteFile(path, []byte("alerts:\n  webhook_url: http://alerts.invalid/config.json\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("VG_ALERT_WEBHOOK", "")
	cfg, err := LoadConfig(path)
	if err != nil || cfg.Alerts.WebhookURL != "http://alerts.invalid/config.json" {
		t.Fatalf("config alert: %+v %v", cfg, err)
	}
	t.Setenv("VG_ALERT_WEBHOOK", "http://alerts.invalid/env")
	cfg, err = LoadConfig(path)
	if err != nil || cfg.Alerts.WebhookURL != "http://alerts.invalid/env" {
		t.Fatalf("env alert: %+v %v", cfg, err)
	}
}

func TestProgressGenericLedgerResultDoesNotRequireResidencyFields(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	ctx := context.Background()
	now := time.Now()
	command := &domain.NodeCommand{ID: "generic-refresh", IdempotencyKey: "generic-refresh-key", NodeID: "node-a", Command: "refresh_capabilities", Status: domain.NodeCommandSent, CreatedAt: now, ExpiresAt: now.Add(time.Minute), SentAt: &now}
	if _, _, err := srv.workloadStore.CreateNodeCommand(ctx, command); err != nil {
		t.Fatal(err)
	}
	original, err := srv.workloadStore.GetNodeCommand(ctx, command.ID)
	if err != nil {
		t.Fatal(err)
	}
	status := wsproto.CommandStatusResult{CommandID: command.ID, IdempotencyKey: command.IdempotencyKey, Status: "succeeded", Result: &wsproto.CommandResultPayload{ID: command.ID, NodeID: command.NodeID, OK: true, CompletedAt: now, Result: map[string]any{"adapters": []any{}}}}
	if _, settled, err := srv.settleCommandLedger(ctx, original, status); err != nil || !settled {
		t.Fatalf("generic ledger result stayed pending: settled=%t err=%v", settled, err)
	}
	got, err := srv.workloadStore.GetNodeCommand(ctx, command.ID)
	if err != nil || got.Status != domain.NodeCommandSucceeded || got.Uncertain {
		t.Fatalf("generic result not durable: %+v %v", got, err)
	}
}

func TestRuntimeVRAMTelemetryWithoutProgressWatchdog(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	// This manager is never started or configured with the progress watchdog.
	manager := workloads.NewManager(srv.log, srv.workloadStore, time.Minute)
	srv.workloads = manager
	gateway := httptest.NewServer(srv.Handler())
	defer gateway.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(gateway.URL, "http")+"/ws/node", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer node-a-token"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if err := wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgRegister, Payload: mustJSON(wsproto.RegisterPayload{NodeID: "node-a"})}); err != nil {
		t.Fatal(err)
	}
	var ack wsproto.Envelope
	if err := wsjson.Read(ctx, conn, &ack); err != nil || ack.Type != wsproto.MsgAck {
		t.Fatalf("register: %v %s", err, ack.Type)
	}
	target := workloads.Target{ID: "cmp170-video-managed", Adapter: "comfy", NodeID: "node-a", AcceleratorID: "cmp170-node-gpu0", RuntimeProtocol: "managed_comfy_v1", SupportsAcceleratorReclaim: true}
	manager.RegisterTarget(target)
	at := time.Now().UTC()
	payload := map[string]any{"node_id": "node-a", "processes": []workloads.RuntimeVRAMObservation{
		{TargetID: target.ID, AcceleratorID: target.AcceleratorID, PID: 232, VRAMUsedMB: 182, SampledAt: at},
		{TargetID: target.ID, AcceleratorID: "cmp170-node-gpu2", PID: 232, VRAMUsedMB: 156, SampledAt: at},
	}}
	if err := wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgTelemetry, Payload: mustJSON(payload)}); err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Read(ctx, conn, &ack); err != nil || ack.Type != wsproto.MsgAck {
		t.Fatalf("telemetry: %v %s", err, ack.Type)
	}
	response := capabilityAdminRequest(t, srv, "/v1/admin/planner", "admin-token", nil)
	var view map[string]json.RawMessage
	if err := json.Unmarshal(response.Body.Bytes(), &view); err != nil {
		t.Fatal(err)
	}
	var evidence []map[string]json.RawMessage
	if err := json.Unmarshal(view["runtime_cache_evidence"], &evidence); err != nil {
		t.Fatal(err)
	}
	if response.Code != 200 || len(evidence) != 1 {
		t.Fatalf("%d %s", response.Code, response.Body.String())
	}
	for _, field := range []string{"reclaims_skipped", "reclaims_issued"} {
		if string(evidence[0][field]) != "0" {
			t.Fatalf("missing zero counter %s: %s", field, response.Body.String())
		}
	}
	for _, field := range []string{"last_skip_reason", "last_issue_reason"} {
		var reason string
		if err := json.Unmarshal(evidence[0][field], &reason); err != nil || reason != "" {
			t.Fatalf("initial %s: %s", field, response.Body.String())
		}
	}
	var samples map[string]map[string]any
	if err := json.Unmarshal(evidence[0]["latest_samples"], &samples); err != nil {
		t.Fatal(err)
	}
	var processes []workloads.RuntimeVRAMObservation
	if err := json.Unmarshal(evidence[0]["latest_processes"], &processes); err != nil {
		t.Fatal(err)
	}
	sample := samples[target.AcceleratorID]
	if string(evidence[0]["target_id"]) != "\""+target.ID+"\"" || string(evidence[0]["reason"]) != "\"successful_reclaim_missing\"" || sample["pid"] != float64(232) || sample["vram_used_mb"] != float64(182) || len(samples) != 1 || len(processes) != 2 {
		t.Fatalf("evidence: %s", response.Body.String())
	}
}
