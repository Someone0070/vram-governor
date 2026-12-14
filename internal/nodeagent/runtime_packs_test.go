package nodeagent

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/wsproto"
)

func TestRuntimePackProgressParsing(t *testing.T) {
	phase, percent, ok := parsePackProgressLine("speech-pack: progress 42 downloading model")
	if !ok || phase != "progress 42 downloading model" || percent != 42 {
		t.Fatalf("progress parse = %q %d %v", phase, percent, ok)
	}
	if _, _, ok := parsePackProgressLine("unrelated progress 50"); ok {
		t.Fatal("unrelated stderr line was treated as speech pack progress")
	}
	phase, percent, ok = parsePackProgressLine("speech-pack: server venv ready")
	if !ok || percent != 0 || phase != "server venv ready" {
		t.Fatalf("phase parse = %q %d %v", phase, percent, ok)
	}
}

func TestAllocateRuntimeTunnelPortSkipsUnitAndAdvertisedPorts(t *testing.T) {
	unit := "ExecStart=/usr/bin/ssh -R 127.0.0.1:9500:127.0.0.1:8080 -R 127.0.0.1:9501:127.0.0.1:8081\n"
	port, err := allocateRuntimeTunnelPort(9500, 9504, unit, []string{"http://127.0.0.1:9502/gpu0"})
	if err != nil || port != 9503 {
		t.Fatalf("allocation = %d, %v; want 9503", port, err)
	}
	if _, err := allocateRuntimeTunnelPort(9500, 9502, unit, []string{"http://127.0.0.1:9502/gpu0"}); err == nil {
		t.Fatal("allocated a used port")
	}
	if _, err := allocateRuntimeTunnelPort(900, 9502, unit, nil); err == nil {
		t.Fatal("accepted port range outside the permitted range")
	}
}

func TestSpeechPackTargetsUseNodePrefixAndPackMetadata(t *testing.T) {
	targets, err := buildSpeechPackTargetsWithVRAM("node-b", 8091, map[string]any{"cuda_devices": "gpu0=0,gpu1=1", "default_slots": 2}, []any{"whisper-large-v3", "parakeet-tdt-0.6b-v3"}, map[int]int64{0: 24576, 1: 24576})
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 2 || targets[0].ID != "node-b-speech-gpu0" || targets[1].ID != "node-b-speech-gpu1" {
		t.Fatalf("target IDs = %+v", targets)
	}
	for i, target := range targets {
		if target.Adapter != "speech" || target.AcceleratorIndex != i || target.Endpoint != "http://127.0.0.1:8091/gpu"+strconv.Itoa(i) || target.Slots != 2 || target.WorkloadClass != "speech" || target.VRAMReserveMB != 1024 || target.AcceleratorVRAMMB != 24576 || len(target.Models) != 2 {
			t.Fatalf("speech target metadata is incomplete: %+v", target)
		}
	}
	cfg := &Config{NodeID: "node-b", RuntimePackTargets: targets}
	ads := discoverAdaptersForSession(context.Background(), cfg, nil, nil, false)
	if len(ads) != 2 || ads[0].ID != "node-b-speech-gpu0" {
		t.Fatalf("pack targets not advertised: %+v", ads)
	}
}

func TestRuntimePackTargetsRestoreFromAgentStateAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node-command-state.json")
	want := []wsproto.AdapterAdvertisement{{ID: "node-speech-gpu0", Adapter: "speech", Endpoint: "http://127.0.0.1:9500/gpu0", AcceleratorIndex: 0, Slots: 2, WorkloadClass: "speech", VRAMReserveMB: 1024, AcceleratorVRAMMB: 24576, Models: []string{"model"}}}
	cfg := &Config{NodeID: "node", CommandStatePath: path, RuntimePackTargets: want}
	if err := saveRuntimePackTargets(cfg); err != nil {
		t.Fatal(err)
	}
	restarted, err := LoadConfig(writeAgentConfig(t, "controller_url: ws://127.0.0.1/ws/node\ntoken: node-token\nnode_id: node\ncommand_state_path: "+strconv.Quote(path)+"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(restarted.RuntimePackTargets) != 1 || restarted.RuntimePackTargets[0].ID != want[0].ID || restarted.RuntimePackTargets[0].Endpoint != want[0].Endpoint {
		t.Fatalf("restored targets = %+v", restarted.RuntimePackTargets)
	}
	data, err := os.ReadFile(runtimePackTargetsPath(restarted))
	if err != nil {
		t.Fatal(err)
	}
	var decoded runtimePackTargetState
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimePackRouteRestartWaitsForIdleAndReportsProgress(t *testing.T) {
	old := runtimePackIdlePollInterval
	runtimePackIdlePollInterval = time.Millisecond
	defer func() { runtimePackIdlePollInterval = old }()
	checks := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/node/runtime-routes-idle" || r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer node-token" {
			t.Errorf("idle request = %s %q", r.URL.Path, r.Header.Get("Authorization"))
		}
		checks++
		_ = json.NewEncoder(w).Encode(map[string]bool{"idle": checks >= 3})
	}))
	defer server.Close()
	cfg := &Config{ControllerURL: "ws" + strings.TrimPrefix(server.URL, "http") + "/ws/node", Token: "node-token", RuntimeTunnel: RuntimeTunnelConfig{IdleWaitSeconds: 2}}
	waiting := false
	err := waitForRuntimeRoutesIdle(context.Background(), cfg, func(phase string, _ int) {
		if phase == "waiting for idle" {
			waiting = true
		}
	})
	if err != nil || checks < 3 || !waiting {
		t.Fatalf("idle wait err=%v checks=%d progress=%v", err, checks, waiting)
	}
}

func TestRemovePackReversesItsPersistedTargetsAndTunnelForward(t *testing.T) {
	oldWait, oldHelper, oldVRAM := runtimePackWaitIdle, runtimePackTunnelHelper, runtimePackVRAM
	defer func() { runtimePackWaitIdle, runtimePackTunnelHelper, runtimePackVRAM = oldWait, oldHelper, oldVRAM }()
	waits := 0
	runtimePackWaitIdle = func(context.Context, *Config, runtimePackProgressFunc) error { waits++; return nil }
	runtimePackVRAM = func() map[int]int64 { return map[int]int64{0: 24576, 1: 24576} }
	actions := []map[string]any{}
	runtimePackTunnelHelper = func(_ context.Context, request map[string]any) error { actions = append(actions, request); return nil }
	unit := filepath.Join(t.TempDir(), "runtime-tunnel.service")
	if err := os.WriteFile(unit, []byte("ExecStart=/usr/bin/ssh -R 127.0.0.1:9500:127.0.0.1:8080\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := &Config{NodeID: "node", CommandStatePath: filepath.Join(t.TempDir(), "command.json"), RuntimeTunnel: RuntimeTunnelConfig{Unit: unit, PortRangeStart: 9500, PortRangeEnd: 9503}}
	install := wsproto.CommandPayload{Command: "install_pack", Args: map[string]any{"pack": "speech", "models": []any{"model-a"}}}
	if message := updateRuntimePackRoutes(context.Background(), cfg, install, map[string]any{"port": 8091, "cuda_devices": "gpu0=0,gpu1=1", "default_slots": 2}); message != "" {
		t.Fatal(message)
	}
	if len(cfg.RuntimePackTargets) != 2 || len(actions) != 1 || actions[0]["action"] != "tunnel_add" || actions[0]["remote_port"] != 9501 {
		t.Fatalf("installed routes=%+v helper calls=%+v", cfg.RuntimePackTargets, actions)
	}
	remove := wsproto.CommandPayload{Command: "remove_pack", Args: map[string]any{"pack": "speech"}}
	if message := updateRuntimePackRoutes(context.Background(), cfg, remove, map[string]any{}); message != "" {
		t.Fatal(message)
	}
	if len(cfg.RuntimePackTargets) != 0 || len(actions) != 2 || actions[1]["action"] != "tunnel_remove" || actions[1]["remote_port"] != 9501 || waits != 2 {
		t.Fatalf("removed routes=%+v helper calls=%+v idle checks=%d", cfg.RuntimePackTargets, actions, waits)
	}
}

func TestRuntimePackBundleDigestRejectsMismatch(t *testing.T) {
	want := sha256.Sum256([]byte("bundle"))
	if err := verifyPackBundleDigest(want[:], want[:]); err != nil {
		t.Fatalf("matching digest rejected: %v", err)
	}
	other := sha256.Sum256([]byte("tampered"))
	if err := verifyPackBundleDigest(other[:], want[:]); err == nil {
		t.Fatal("mismatched bundle digest accepted")
	}
}

func TestRuntimePackRejectsUnsignedCommand(t *testing.T) {
	cfg := &Config{NodeID: "node", CommandSigningSecret: strings.Repeat("s", 32)}
	p := NewCommandHandler(cfg, nil).(*commandProcessor)
	now := time.Now().UTC()
	result := p.Handle(context.Background(), wsproto.CommandPayload{
		ID: "pack-install", IdempotencyKey: "pack-install", NodeID: cfg.NodeID,
		Command: "install_pack", Args: map[string]any{"pack": "speech", "models": []any{}},
		IssuedAt: now, ExpiresAt: now.Add(time.Minute),
	})
	if result.OK || !strings.Contains(result.Error, "signature") {
		t.Fatalf("unsigned pack command was not rejected: %+v", result)
	}
}

func TestRuntimePackRejectsUnknownPackBeforePrivilegeBoundary(t *testing.T) {
	_, message := executeRuntimePack(context.Background(), wsproto.CommandPayload{
		Command: "install_pack", Args: map[string]any{"pack": "unknown"},
	})
	if !strings.Contains(message, "not allowlisted") {
		t.Fatalf("unknown pack was not rejected: %q", message)
	}
}
