package nodeagent

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/wsproto"
)

func TestCapabilityJournalMultiDevice(t *testing.T) {
	log := `load_tensors: CUDA0 model buffer size = 9123.45 MiB
CUDA0 non-SWA KV buffer size = 2048.00 MiB
CUDA0 SWA KV buffer size = 96.00 MiB
CUDA0 RS buffer size = 30.25 MiB
CUDA0 compute buffer size = 200.00 MiB
CUDA0 output buffer size = 1.25 MiB
CUDA1 model buffer size = 4000.00 MiB
CUDA1 KV buffer size = 512.00 MiB
Vulkan1 model buffer size = 8000.00 MiB
Vulkan1 SWA KV buffer size = 64.00 MiB
Vulkan1 non-SWA KV buffer size = 1024.00 MiB
Vulkan1 RS buffer size = 15.50 MiB`
	b, oom, reasons := parseCapabilityJournal(log, map[string]string{"CUDA0": "n-gpu3", "CUDA1": "n-gpu7", "Vulkan1": "n-gpu2"})
	if oom || len(reasons) != 0 || len(b) != 3 {
		t.Fatalf("%+v %v %v", b, oom, reasons)
	}
	if b["n-gpu3"].KV != 2048 || b["n-gpu3"].SWAKV != 96 || b["n-gpu3"].RS != 30.25 || b["n-gpu2"].KV != 1024 {
		t.Fatal(b)
	}
	b, oom, reasons = parseCapabilityJournal(log+"\nCUDA2 model buffer size = 20.00 MiB\nCUDA error: failed to allocate 1024 bytes", map[string]string{"CUDA0": "n-gpu0"})
	if !oom || b["CUDA2"].Model != 20 || !strings.Contains(strings.Join(reasons, " "), "unmapped device: CUDA2") {
		t.Fatalf("%v %v %v", b, oom, reasons)
	}
	_, _, reasons = parseCapabilityJournal("", map[string]string{"Vulkan1": "n-gpu2"})
	if len(reasons) < 2 {
		t.Fatal(reasons)
	}
}
func TestCapabilityExactlyOnePerTransition(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "m.gguf")
	if err := os.WriteFile(path, []byte("gguf"), 0600); err != nil {
		t.Fatal(err)
	}
	server := LlamaCPPServerConfig{ID: "router", ModelPaths: map[string]string{"m": path}, RuntimeArgs: []string{"--ctx-size", "4096", "--parallel", "2", "--device", "CUDA0", "--mtp", "off"}}
	o := newCapabilityObserver("n")
	o.telemetry = []wsproto.AcceleratorTelemetry{{Index: 0, VRAMFreeMB: 10000}}
	o.telemetryAt = time.Now()
	o.runtimes[capabilityAttemptKey(server, "m")] = capabilityRuntime{unit: "llama-server.service", values: capabilityArgs(server.RuntimeArgs), mapping: map[string]string{"CUDA0": "n-gpu0"}}
	o.journal = func(context.Context, string, time.Time, time.Time) (string, error) {
		return "CUDA0 model buffer size = 1000.00 MiB\nCUDA0 KV buffer size = 100.00 MiB", nil
	}
	ctx := context.Background()
	o.transition(ctx, server, "m", "loaded", "")
	o.transition(ctx, server, "m", "loaded", "")
	if len(o.completed) != 0 {
		t.Fatal("serving emitted")
	}
	o.transition(ctx, server, "m", "unloaded", "")
	o.start(server, "m", false)
	o.transition(ctx, server, "m", "loading", "")
	o.transition(ctx, server, "m", "loaded", "")
	for i := 0; i < 10; i++ {
		o.transition(ctx, server, "m", "loaded", "")
	}
	if len(o.completed) != 1 {
		t.Fatalf("got %d observations", len(o.completed))
	}
	got, _ := o.next()
	o.sent()
	if got.Outcome != "loaded" || got.NodeID != "n" || got.TargetID != "n-router" || got.Config.Context != 4096 || got.Identity.GGUF.Size != 4 || got.FreeMiB["n-gpu0"] != 10000 || got.WallSeconds < 0 {
		t.Fatalf("%+v", got)
	}
	o.transition(ctx, server, "m", "unloaded", "")
	o.transition(ctx, server, "m", "loading", "")
	o.transition(ctx, server, "m", "failed", "router child exited")
	o.transition(ctx, server, "m", "failed", "router child exited")
	if len(o.completed) != 1 {
		t.Fatalf("failed got %d", len(o.completed))
	}
	got, _ = o.next()
	o.sent()
	if got.Error != "router child exited" || got.Outcome != "failed" {
		t.Fatal(got)
	}
}
func TestCapabilityIncompleteNeverBreaksLoad(t *testing.T) {
	o := newCapabilityObserver("n")
	s := LlamaCPPServerConfig{ID: "router", ModelPaths: map[string]string{"m": "/does-not-exist.gguf"}}
	o.journal = func(context.Context, string, time.Time, time.Time) (string, error) {
		return "", fmt.Errorf("permission denied")
	}
	o.transition(context.Background(), s, "m", "unloaded", "")
	o.transition(context.Background(), s, "m", "loading", "")
	o.transition(context.Background(), s, "m", "loaded", "")
	got, _ := o.next()
	o.sent()
	if got.Outcome != "loaded" || len(got.Incomplete) < 4 {
		t.Fatalf("%+v", got)
	}
}
func TestCapabilityArgsAndPreset(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "preset.ini")
	if err := os.WriteFile(path, []byte("[*]\ncache-type-k = q8_0\nparallel=2\n[m]\nctx-size=8192\nparallel=4\ndevice=Vulkan1,CUDA0\ntensor-split=60,40\nflash-attn=on\nswa-full=off\n"), 0600); err != nil {
		t.Fatal(err)
	}
	v, err := capabilityPreset(path, "m")
	if err != nil {
		t.Fatal(err)
	}
	c := capabilityConfig(v)
	if c.Context != 8192 || c.Slots != 4 || c.Flags["cache-type-k"] != "q8_0" || c.TensorSplit != "60,40" {
		t.Fatal(c)
	}
	v = capabilityArgs([]string{"-c", "4096", "-np", "3", "--cache-type-v=q4_0", "-fa", "1"})
	if v["ctx-size"] != "4096" || v["parallel"] != "3" || v["cache-type-v"] != "q4_0" {
		t.Fatal(v)
	}
	capabilityJSONValues([]byte(`{"data":[{"id":"other","n_ctx":1},{"id":"m","params":{"n_ctx":12345,"n_parallel":6,"devices":["CUDA0","Vulkan1"]}}]}`), "m", v)
	if v["ctx-size"] != "12345" || v["parallel"] != "6" || v["device"] != "CUDA0,Vulkan1" {
		t.Fatal(v)
	}
}

func TestCapabilityCanceledRequestAndStalePoll(t *testing.T) {
	o := newCapabilityObserver("n")
	s := LlamaCPPServerConfig{ID: "router"}
	old := time.Now().Add(-time.Second)
	o.start(s, "m", false)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	o.journal = func(context.Context, string, time.Time, time.Time) (string, error) {
		return "", fmt.Errorf("journal canceled")
	}
	o.finish(ctx, s, "m", "failed", "request failed")
	o.transitionAt(context.Background(), s, "m", "unloaded", "", old)
	o.transition(context.Background(), s, "m", "failed", "request failed")
	if len(o.completed) != 1 {
		t.Fatalf("got %d observations", len(o.completed))
	}
	got, _ := o.next()
	if got.Outcome != "failed" || got.Error != "request failed" {
		t.Fatal(got)
	}
	o.wake()
	o.wake()
	retry, _ := o.next()
	if retry.StartedAt != got.StartedAt {
		t.Fatal("retry changed observation")
	}
	o.sent()
	if _, ok := o.next(); ok {
		t.Fatal("sent observation retained")
	}
}

func TestCapabilityWebsocketEmission(t *testing.T) {
	observer := newCapabilityObserver("n")
	router := LlamaCPPServerConfig{ID: "router"}
	observer.journal = func(context.Context, string, time.Time, time.Time) (string, error) {
		return "CUDA0 model buffer size = 100.00 MiB", nil
	}
	observer.transition(context.Background(), router, "m", "unloaded", "")
	observer.transition(context.Background(), router, "m", "loading", "")
	observer.transition(context.Background(), router, "m", "loaded", "")
	for i := 0; i < 5; i++ {
		observer.transition(context.Background(), router, "m", "loaded", "")
	}
	results := make(chan []capability.LoadObservation, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		var env wsproto.Envelope
		if wsjson.Read(ctx, conn, &env) != nil {
			return
		}
		if wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgAck}) != nil {
			return
		}
		var rows []capability.LoadObservation
		heartbeats := 0
		for {
			if wsjson.Read(ctx, conn, &env) != nil {
				break
			}
			if env.Type == wsproto.MsgLoadObservation {
				var row capability.LoadObservation
				if json.Unmarshal(env.Payload, &row) == nil {
					rows = append(rows, row)
				}
			}
			if env.Type == wsproto.MsgHeartbeat {
				heartbeats++
			}
			if heartbeats >= 2 && len(rows) > 0 {
				break
			}
		}
		results <- rows
	}))
	defer server.Close()
	cfg := &Config{NodeID: "n", ControllerURL: "ws" + strings.TrimPrefix(server.URL, "http"), CommandStatePath: filepath.Join(t.TempDir(), "commands.json"), HeartbeatIntervalSeconds: 1, CapabilityRefreshSeconds: 30}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := newCommandProcessor(cfg, log)
	p.capabilityOnce.Do(func() { p.capability = observer })
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	_, _ = runOnce(ctx, cfg, log, &SystemSampler{}, nil, p)
	select {
	case rows := <-results:
		if len(rows) != 1 || rows[0].Outcome != "loaded" || rows[0].TargetID != "n-router" {
			t.Fatalf("observations %+v", rows)
		}
	case <-time.After(time.Second):
		t.Fatal("no websocket observation")
	}
}

func TestCapabilityDeviceBindingUsesRuntimeNamesAndTelemetry(t *testing.T) {
	s := LlamaCPPServerConfig{AcceleratorIndex: 7, CompanionAcceleratorIndexes: []int{2}}
	values := map[string]string{"device": "Vulkan1,CUDA0"}
	descriptions := map[string]string{"CUDA0": "Card Alpha", "Vulkan1": "Card Beta", "CUDA1": "Card Gamma"}
	telemetry := []wsproto.AcceleratorTelemetry{{Index: 7, Name: "Card Alpha"}, {Index: 2, Name: "Card Beta"}, {Index: 5, Name: "Card Gamma"}}
	mapping := capabilityBindDevices("n", s, values, nil, descriptions, telemetry)
	if len(mapping) != 2 || mapping["Vulkan1"] != "n-gpu2" || mapping["CUDA0"] != "n-gpu7" {
		t.Fatal(mapping)
	}
	telemetry = append(telemetry, wsproto.AcceleratorTelemetry{Index: 9, Name: "Card Alpha"})
	mapping = capabilityBindDevices("n", s, values, nil, descriptions, telemetry)
	if _, ok := mapping["CUDA0"]; ok {
		t.Fatal("ambiguous hardware identity was guessed")
	}
	v := map[string]string{"ctx-size": "8192"}
	capabilityJSONValues([]byte(`{"default_generation_settings":{"n_ctx":1024},"total_slots":8,"build_info":{"build_number":123,"build_commit":"abcdef"}}`), "m", v)
	if v["ctx-size"] != "8192" || v["parallel"] != "8" || v["build-commit"] != "abcdef" {
		t.Fatal(v)
	}
}

func TestCapabilityUncertainRequestWaitsForRuntime(t *testing.T) {
	o := newCapabilityObserver("n")
	s := LlamaCPPServerConfig{ID: "r"}
	o.journal = func(context.Context, string, time.Time, time.Time) (string, error) { return "", nil }
	o.start(s, "m", false)
	o.requestError(s, "m", "request timed out")
	if len(o.completed) != 0 {
		t.Fatal("transport error treated as final load failure")
	}
	o.transition(context.Background(), s, "m", "loaded", "")
	o.transition(context.Background(), s, "m", "loaded", "")
	if len(o.completed) != 1 || o.completed[0].Outcome != "loaded" {
		t.Fatal(o.completed)
	}
}

func TestCapabilityModelsDirPathFindsFileOrDirectoryWeights(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "plain.gguf"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "vision"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"mmproj-vision.gguf", "vision-00002-of-00002.gguf", "vision-00001-of-00002.gguf"} {
		if err := os.WriteFile(filepath.Join(dir, "vision", name), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if got := capabilityModelsDirPath(dir, "plain"); got != filepath.Join(dir, "plain.gguf") {
		t.Fatalf("plain: %q", got)
	}
	if got := capabilityModelsDirPath(dir, "vision"); got != filepath.Join(dir, "vision", "vision-00001-of-00002.gguf") {
		t.Fatalf("vision: %q", got)
	}
	if got := capabilityModelsDirPath(dir, "missing"); got != "" {
		t.Fatalf("missing: %q", got)
	}
}
