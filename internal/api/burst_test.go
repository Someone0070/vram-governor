package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func TestBurstDemandThreshold(t *testing.T) {
	if !BurstDemandJustifiesOn(5000, 3000, 120, 400) {
		t.Fatal("expected production-like queue to justify burst node")
	}
	if BurstDemandJustifiesOn(180, 100, 120, 30) {
		t.Fatal("small queue must not justify startup")
	}
	if BurstDemandJustifiesOn(300, 200, 120, 30) {
		t.Fatal("equal projected savings must not trigger")
	}
}

type apiBurstStub struct {
	state        workloads.BurstState
	action, mode string
	calls        int
}

func (b *apiBurstStub) State() workloads.BurstState { return b.state }
func (b *apiBurstStub) ManualPower(_ context.Context, action string) error {
	b.action = action
	b.calls++
	return nil
}
func (b *apiBurstStub) SetMode(_ context.Context, mode string) error {
	b.mode = mode
	b.state.Mode = mode
	return nil
}

func newBurstAPITestServer(t *testing.T, node BurstNodeConfig, plugs []SmartPlugConfig) (*Server, *store.MemoryStore) {
	t.Helper()
	backing := store.NewMemoryStore()
	_, err := backing.UpsertNode(context.Background(), &domain.Node{ID: node.NodeID, Name: "Test Rig", LocationClass: domain.LocationLocal, PriorityTier: domain.PriorityP1, SchedulingState: domain.SchedulingEnabled, Accelerators: []domain.Accelerator{{ID: node.NodeID + "-gpu0", NodeID: node.NodeID}}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &Config{BurstNodes: []BurstNodeConfig{node}, SmartPlugs: plugs}
	cfg.Auth.AdminPrivateCIDRs = []string{"127.0.0.0/8"}
	cfg.Auth.Credentials = []CredentialConfig{{ID: "admin", Token: "admin-token", Plane: "admin", OwnerID: "tester", Scopes: []string{"*"}, Adapters: []string{"*"}}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := workloads.NewManager(logger, backing, time.Hour)
	srv := NewServer(cfg, logger, backing, nil, nil)
	srv.SetWorkloadManager(manager, backing)
	t.Cleanup(func() { srv.Close(); manager.Close() })
	return srv, backing
}

func burstRequest(t *testing.T, srv *Server, method, path, body string, idempotency bool) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer admin-token")
	req.Header.Set("Content-Type", "application/json")
	if idempotency {
		req.Header.Set("Idempotency-Key", "test-key")
	}
	res := httptest.NewRecorder()
	srv.Handler().ServeHTTP(res, req)
	return res
}

func TestNodePowerAPIRequiresConfirmAndIdempotencyKey(t *testing.T) {
	srv, _ := newBurstAPITestServer(t, BurstNodeConfig{NodeID: "rig", Mode: "always_on"}, nil)
	withoutKey := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/rig/power", `{"action":"power_on","confirm":true}`, false)
	if withoutKey.Code != http.StatusBadRequest {
		t.Fatalf("missing key: %d %s", withoutKey.Code, withoutKey.Body.String())
	}
	withoutConfirm := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/rig/power", `{"action":"power_on"}`, true)
	if withoutConfirm.Code != http.StatusBadRequest {
		t.Fatalf("missing confirm: %d %s", withoutConfirm.Code, withoutConfirm.Body.String())
	}
}

func TestNodePowerAPIReportsDisabledPlugAndRejectsPowerAction(t *testing.T) {
	srv, _ := newBurstAPITestServer(t, BurstNodeConfig{NodeID: "rig", Mode: "always_on", Plug: "plug-rig"}, []SmartPlugConfig{{NodeID: "plug-rig", ControlEnabled: false}})
	status := burstRequest(t, srv, http.MethodGet, "/admin/api/nodes/rig/power", "", false)
	if status.Code != http.StatusOK {
		t.Fatalf("status: %d %s", status.Code, status.Body.String())
	}
	var info nodePowerCapabilities
	if err := json.Unmarshal(status.Body.Bytes(), &info); err != nil {
		t.Fatal(err)
	}
	if !info.PlugConfigured || info.PlugControlEnabled || !strings.Contains(info.DisabledReason, "control_enabled is false") {
		t.Fatalf("missing disabled plug reason: %+v", info)
	}
	res := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/rig/power", `{"action":"power_on","confirm":true}`, true)
	if res.Code != http.StatusConflict || !strings.Contains(res.Body.String(), "control_enabled is false") {
		t.Fatalf("disabled plug action was not refused: %d %s", res.Code, res.Body.String())
	}
	mode := burstRequest(t, srv, http.MethodPut, "/admin/api/nodes/rig/power-mode", `{"mode":"always_on"}`, false)
	if mode.Code != http.StatusConflict || !strings.Contains(mode.Body.String(), "control_enabled is false") {
		t.Fatalf("disabled plug mode change was not refused: %d %s", mode.Code, mode.Body.String())
	}
}

func TestNodePowerAPIRefusesControllerHostWallCut(t *testing.T) {
	srv, _ := newBurstAPITestServer(t, BurstNodeConfig{NodeID: "lb", Mode: "always_on", Plug: "lb", PoweroffSSH: PoweroffSSHConfig{Host: "10.0.0.250", User: "root", KeyFile: "/key", KnownHosts: "/known"}}, []SmartPlugConfig{{NodeID: "lb", ControlEnabled: true, PowersController: true}})
	controller := &apiBurstStub{state: workloads.BurstState{NodeID: "lb", Phase: workloads.BurstOff}}
	srv.SetBurstController("lb", controller)
	res := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/lb/power", `{"action":"plug_off","confirm":true,"confirm_node_name":"Test Rig"}`, true)
	if res.Code != http.StatusForbidden || controller.action != "" {
		t.Fatalf("controller host cut was not refused: status=%d action=%q body=%s", res.Code, controller.action, res.Body.String())
	}
}

func TestNodePowerAPITypedNameAndIdempotency(t *testing.T) {
	srv, backing := newBurstAPITestServer(t, BurstNodeConfig{NodeID: "rig", Mode: "always_on", Plug: "rig"}, []SmartPlugConfig{{NodeID: "rig", ControlEnabled: true}})
	controller := &apiBurstStub{state: workloads.BurstState{NodeID: "rig", Phase: workloads.BurstOff}}
	srv.SetBurstController("rig", controller)
	wrongName := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/rig/power", `{"action":"plug_off","confirm":true,"confirm_node_name":"Wrong"}`, true)
	if wrongName.Code != http.StatusBadRequest {
		t.Fatalf("wrong typed name was accepted: %d %s", wrongName.Code, wrongName.Body.String())
	}
	first := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/rig/power", `{"action":"power_on","confirm":true}`, true)
	if first.Code != http.StatusAccepted || controller.calls != 1 {
		t.Fatalf("power action failed: %d calls=%d body=%s", first.Code, controller.calls, first.Body.String())
	}
	delete(srv.powerActions, "admin\x00rig\x00test-key") // simulate an API process restart; audit history remains
	retry := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/rig/power", `{"action":"power_on","confirm":true}`, true)
	if retry.Code != http.StatusAccepted || controller.calls != 1 {
		t.Fatalf("idempotent retry repeated action: %d calls=%d body=%s", retry.Code, controller.calls, retry.Body.String())
	}
	conflict := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/rig/power", `{"action":"plug_off","confirm":true,"confirm_node_name":"Test Rig"}`, true)
	if conflict.Code != http.StatusConflict || controller.calls != 1 {
		t.Fatalf("idempotency key was reused for another action: %d %s", conflict.Code, conflict.Body.String())
	}
	events, err := backing.ListAuditEvents(context.Background(), "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].ActorID != "admin" || events[0].Type != "node.power.action" {
		t.Fatalf("power action audit missing actor or event: %+v", events)
	}
}

func TestNodePowerAPICapabilityDependentActions(t *testing.T) {
	t.Run("plug only", func(t *testing.T) {
		srv, _ := newBurstAPITestServer(t, BurstNodeConfig{NodeID: "plug-node", Mode: "always_on", Plug: "plug-node"}, []SmartPlugConfig{{NodeID: "plug-node", ControlEnabled: true}})
		controller := &apiBurstStub{state: workloads.BurstState{NodeID: "plug-node", Phase: workloads.BurstOff}}
		srv.SetBurstController("plug-node", controller)
		soft := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/plug-node/power", `{"action":"shutdown_soft_then_plug","confirm":true}`, true)
		if soft.Code != http.StatusConflict {
			t.Fatalf("software action offered without SSH: %d %s", soft.Code, soft.Body.String())
		}
		on := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/plug-node/power", `{"action":"power_on","confirm":true}`, true)
		if on.Code != http.StatusAccepted || controller.action != "power_on" {
			t.Fatalf("plug action unavailable: %d %s", on.Code, on.Body.String())
		}
	})
	t.Run("software only", func(t *testing.T) {
		node := BurstNodeConfig{NodeID: "software-node", Mode: "always_on", PoweroffSSH: PoweroffSSHConfig{Host: "10.0.0.9", User: "root", KeyFile: "/key", KnownHosts: "/known"}}
		srv, _ := newBurstAPITestServer(t, node, nil)
		controller := &apiBurstStub{state: workloads.BurstState{NodeID: "software-node", Phase: workloads.BurstOn}}
		srv.SetBurstController("software-node", controller)
		status := burstRequest(t, srv, http.MethodGet, "/admin/api/nodes/software-node/power", "", false)
		var capabilities nodePowerCapabilities
		if status.Code != http.StatusOK || json.Unmarshal(status.Body.Bytes(), &capabilities) != nil || !capabilities.PoweroffSSHConfigured || capabilities.PoweroffSSHRestart {
			t.Fatalf("software-only capabilities wrong: %d %+v %s", status.Code, capabilities, status.Body.String())
		}
		off := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/software-node/power", `{"action":"plug_off","confirm":true,"confirm_node_name":"Test Rig"}`, true)
		if off.Code != http.StatusConflict {
			t.Fatalf("plug action offered without plug: %d %s", off.Code, off.Body.String())
		}
		restart := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/software-node/power", `{"action":"restart","confirm":true}`, true)
		if restart.Code != http.StatusConflict {
			t.Fatalf("restart offered without restart-enabled SSH key: %d %s", restart.Code, restart.Body.String())
		}
		soft := burstRequest(t, srv, http.MethodPost, "/admin/api/nodes/software-node/power", `{"action":"shutdown_soft_then_plug","confirm":true}`, true)
		if soft.Code != http.StatusAccepted || controller.action != "shutdown_soft_then_plug" {
			t.Fatalf("software action unavailable: %d %s", soft.Code, soft.Body.String())
		}
	})
}

func TestBurstTransitionsRefuseReachableCut(t *testing.T) {
	now := time.Now()
	state := BurstState{NodeID: "pve5-node", Phase: BurstWaitingDown}
	if _, err := AdvanceBurstPhase(state, BurstCutting, now, true); err == nil {
		t.Fatal("reachable host was allowed to be cut")
	}
	state, err := AdvanceBurstPhase(state, BurstCutting, now, false)
	if err != nil || state.Phase != BurstCutting {
		t.Fatalf("safe transition failed: %+v %v", state, err)
	}
	state, err = AdvanceBurstPhase(state, BurstOff, now, false)
	if err != nil || state.LastOff == nil {
		t.Fatalf("off transition failed: %+v %v", state, err)
	}
}
