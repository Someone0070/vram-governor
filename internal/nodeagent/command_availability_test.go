package nodeagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/wsproto"
)

func TestPendingLoadRuntimeReplacementSettlesWithoutBlockingOtherTargets(t *testing.T) {
	for _, loaded := range []bool{false, true} {
		t.Run(map[bool]string{false: "unloaded", true: "loaded"}[loaded], func(t *testing.T) {
			var unavailable, restarted atomic.Bool
			var mutations atomic.Int32
			router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/models":
					if unavailable.Load() {
						http.Error(w, "restarting", 503)
						return
					}
					state := "unloaded"
					if restarted.Load() && loaded {
						state = "loaded"
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"id": "model", "status": state}}})
				case "/slots":
					ctx := 4096
					if restarted.Load() {
						ctx = 8192
					}
					_ = json.NewEncoder(w).Encode([]map[string]any{{"n_ctx": ctx, "is_processing": false}})
				case "/models/load":
					mutations.Add(1)
					unavailable.Store(true)
				default:
					http.NotFound(w, r)
				}
			}))
			defer router.Close()
			healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/models":
					_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]string{{"id": "other", "status": "loaded"}}})
				case "/slots":
					_ = json.NewEncoder(w).Encode([]map[string]any{{"n_ctx": 4096, "is_processing": false}})
				default:
					http.NotFound(w, r)
				}
			}))
			defer healthy.Close()
			cfg := &Config{NodeID: "node", CommandSigningSecret: strings.Repeat("s", 32), CommandStatePath: filepath.Join(t.TempDir(), "commands.json"), CommandRecoveryGeneration: 1}
			cfg.LlamaCPP.Servers = []LlamaCPPServerConfig{{ID: "a", Endpoint: router.URL, RouterManaged: true, ContextLimit: 4096, Slots: 1}, {ID: "b", Endpoint: healthy.URL, RouterManaged: true, ContextLimit: 4096, Slots: 1}}
			discovery, err := DiscoverLlamaCPP(context.Background(), cfg.NodeID, cfg.LlamaCPP.Servers[0])
			if err != nil {
				t.Fatal(err)
			}
			cfg.Capabilities.Version = domain.CapabilityContractVersion
			p := newCommandProcessor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			makeCommand := func(id, target, model string, d wsproto.AdapterAdvertisement) wsproto.CommandPayload {
				c := wsproto.CommandPayload{ID: id, IdempotencyKey: id, NodeID: cfg.NodeID, Command: "load_model", Args: wsproto.CanonicalResidencyCommandArgs(target, model, canonicalCommandRuntimeIdentity(target, d), d.Version, domain.CapabilityContractVersion, "hot_vram", 1), IssuedAt: time.Now().UTC(), ExpiresAt: time.Now().UTC().Add(time.Minute)}
				c.Signature, _ = wsproto.SignCommand(c, []byte(cfg.CommandSigningSecret))
				return c
			}
			command := makeCommand("load-a", "node-a", "model", discovery)
			result := p.Handle(context.Background(), command)
			if result.OK || !result.Uncertain || !p.HasPending() || !p.Ready() || p.TargetReady("node-a") || !p.TargetReady("node-b") {
				t.Fatalf("uncertainty escaped target: %+v ready=%v availability=%+v", result, p.Ready(), p.availability())
			}
			other, err := DiscoverLlamaCPP(context.Background(), cfg.NodeID, cfg.LlamaCPP.Servers[1])
			if err != nil {
				t.Fatal(err)
			}
			if r := p.Handle(context.Background(), makeCommand("load-b", "node-b", "other", other)); !r.OK {
				t.Fatalf("other target stopped serving: %+v", r)
			}
			q := newCommandProcessor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if !q.Ready() || q.TargetReady("node-a") || !q.TargetReady("node-b") {
				t.Fatalf("restart widened durable target block: %+v", q.availability())
			}
			restarted.Store(true)
			unavailable.Store(false)
			if !loaded {
				q.afterReconciledJournal = func() error { return errors.New("crash after durable observation") }
				if err := q.ReconcilePending(context.Background()); err == nil || !q.HasPending() || !q.Ready() {
					t.Fatalf("crash lost target intent: err=%v pending=%v ready=%v", err, q.HasPending(), q.Ready())
				}
				unavailable.Store(true)
				q = newCommandProcessor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			}
			if err := q.ReconcilePending(context.Background()); err != nil {
				t.Fatal(err)
			}
			unavailable.Store(false)
			if q.HasPending() || !q.Ready() || !q.TargetReady("node-a") || !q.TargetReady("node-b") {
				t.Fatalf("replacement did not settle: %+v", q.availability())
			}
			settled := q.results[command.ID]
			if settled.Uncertain || settled.OK != loaded || settled.Result["resident"] != loaded || settled.Result["original_runtime_identity"] != command.Args["runtime_identity"] || mutations.Load() != 1 {
				t.Fatalf("wrong replacement outcome: %+v mutations=%d", settled, mutations.Load())
			}
			rebuilt := newCommandProcessor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if rebuilt.HasPending() || rebuilt.results[command.ID].OK != loaded {
				t.Fatal("terminal observation was not durable")
			}
		})
	}
}

func TestReconciliationReportRetriesUntilAcknowledged(t *testing.T) {
	result := wsproto.CommandResultPayload{ID: "settled", NodeID: "node", Status: "failed", Result: map[string]any{"action": "load_model", "reconciled": true}}
	p := &commandProcessor{pending: make(map[string]pendingCommand), results: map[string]wsproto.CommandResultPayload{result.ID: result}}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	out := make(chan wsproto.CommandResultPayload)
	acknowledged := make(chan string)
	done := make(chan struct{})
	go func() { defer close(done); p.reconciliationLoop(ctx, out, acknowledged) }()
	for i := 0; i < 2; i++ {
		select {
		case observed := <-out:
			if observed.ID != result.ID {
				t.Fatalf("wrong observation: %+v", observed)
			}
		case <-ctx.Done():
			t.Fatal("unacknowledged observation was not retried")
		}
	}
	select {
	case acknowledged <- result.ID:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	timer := time.NewTimer(2100 * time.Millisecond)
	defer timer.Stop()
	select {
	case observed := <-out:
		t.Fatalf("acknowledged observation retransmitted: %+v", observed)
	case <-timer.C:
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reconciliation worker did not stop")
	}
}

func TestRemovedWarmHandleClearsTargetFence(t *testing.T) {
	cfg := &Config{NodeID: "node"}
	p := newCommandProcessor(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	p.warmBlocked = map[string]bool{"node-a": true}
	p.refreshReady()
	if !p.Ready() || p.TargetReady("node-a") {
		t.Fatal("warm failure escaped its target fence")
	}
	if err := p.ReconcileWarmManifests(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !p.TargetReady("node-a") {
		t.Fatal("removed cleanup handle left a permanent target fence")
	}
}

func TestReconciliationReportDrainsAcksWhileSendingHistory(t *testing.T) {
	p := &commandProcessor{pending: make(map[string]pendingCommand), results: make(map[string]wsproto.CommandResultPayload)}
	for i := 0; i < 32; i++ {
		id := fmt.Sprint(i)
		p.results[id] = wsproto.CommandResultPayload{ID: id, Result: map[string]any{"action": "load_model", "reconciled": true}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	out := make(chan wsproto.CommandResultPayload)
	acknowledged := make(chan string)
	done := make(chan struct{})
	go func() { defer close(done); p.reconciliationLoop(ctx, out, acknowledged) }()
	for i := 0; i < 32; i++ {
		var result wsproto.CommandResultPayload
		select {
		case result = <-out:
		case <-ctx.Done():
			t.Fatal("result history blocked while delivering acknowledgements")
		}
		select {
		case acknowledged <- result.ID:
		case <-ctx.Done():
			t.Fatal("acknowledgement blocked result delivery")
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker did not stop")
	}
}
