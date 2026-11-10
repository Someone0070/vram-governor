package nodeagent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
	"vram-governor/internal/wsproto"
)

func processFixture(t *testing.T, root, name, body string) {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestProcessVRAMNvidiaUUIDMapping(t *testing.T) {
	mapping, err := processGPUUUIDs("GPU-second, 00000000:06:00.0\nGPU-first, 00000000:07:00.0\n", map[string]string{"0000:06:00.0": "cmp170-gpu2", "0000:07:00.0": "cmp170-gpu0"})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC()
	rows, err := parseProcessNvidiaCSV("GPU-first, 101, 4096\nGPU-second, 101, 1024\nGPU-second, 202, 0\n", mapping, at)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[0].AcceleratorID != "cmp170-gpu0" || rows[1].AcceleratorID != "cmp170-gpu2" || rows[0].PID != 101 || rows[0].VRAMUsedMB != 4096 || !rows[0].SampledAt.Equal(at) || rows[0].TargetID != "" {
		t.Fatalf("%+v", rows)
	}
	for _, raw := range []string{"GPU-first,101,[N/A]\n", "GPU-missing,101,12\n", "GPU-first,-1,12\n", "GPU-first,101,-2\n", "bad row\n"} {
		if _, err := parseProcessNvidiaCSV(raw, mapping, at); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
	if _, err := processGPUUUIDs("GPU-first,0000:08:00.0\n", map[string]string{}); err == nil {
		t.Fatal("unmapped card accepted")
	}
}

func TestProcessVRAMAMDMultiFDSummation(t *testing.T) {
	root := t.TempDir()
	processFixture(t, root, "42/fdinfo/3", "pos:\t0\ndrm-driver:\tamdgpu\ndrm-pdev:\t0000:09:00.0\ndrm-client-id:\t1\ndrm-memory-vram:\t1536 KiB\n")
	processFixture(t, root, "42/fdinfo/4", "drm-pdev:\t0000:09:00.0\ndrm-client-id:\t2\ndrm-memory-vram:\t512 KiB\n")
	processFixture(t, root, "42/fdinfo/5", "drm-pdev:\t0000:09:00.0\ndrm-client-id:\t1\ndrm-memory-vram:\t1536 KiB\n")
	processFixture(t, root, "42/fdinfo/6", "drm-pdev:\t0000:0a:00.0\ndrm-client-id:\t3\ndrm-memory-vram:\t3 MiB\n")
	processFixture(t, root, "43/fdinfo/3", "drm-pdev:\t0000:09:00.0\ndrm-client-id:\t4\ndrm-memory-vram:\t0 KiB\n")
	processFixture(t, root, "43/fdinfo/4", "pos:\t0\nflags:\t02\n")
	c := processVRAMCollector{procRoot: root}
	at := time.Now().UTC()
	rows, err := c.amdProcesses(context.Background(), map[string]string{"0000:09:00.0": "cmp170-gpu1", "0000:0a:00.0": "cmp170-gpu3"}, at)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, r := range rows {
		got[fmt.Sprintf("%d/%s", r.PID, r.AcceleratorID)] = r.VRAMUsedMB
		if !r.SampledAt.Equal(at) {
			t.Fatal(r)
		}
	}
	want := map[string]int64{"42/cmp170-gpu1": 2, "42/cmp170-gpu3": 3, "43/cmp170-gpu1": 0}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	for _, raw := range []string{"drm-memory-vram: -1 KiB\n", "drm-memory-vram: 1 unknown\n", "drm-memory-vram: 9223372036854775807 GiB\n"} {
		if _, err := parseProcessFDInfo(raw); err == nil {
			t.Fatalf("accepted %q", raw)
		}
	}
}

func TestProcessVRAMAMDRenderNodeFallback(t *testing.T) {
	root := t.TempDir()
	proc := filepath.Join(root, "proc")
	drm := filepath.Join(root, "drm")
	processFixture(t, proc, "42/fdinfo/3", "drm-client-id: 7\ndrm-memory-vram: 2048 KiB\n")
	if err := os.MkdirAll(filepath.Join(proc, "42", "fd"), 0700); err != nil {
		t.Fatal(err)
	}
	// Relative links work with both Linux and Windows when symlink privileges exist.
	if err := os.Symlink("/dev/dri/renderD128", filepath.Join(proc, "42", "fd", "3")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	device := filepath.Join(drm, "renderD128", "device")
	if err := os.MkdirAll(filepath.Dir(device), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(root, "0000:09:00.0"), 0700); err != nil {
		t.Skipf("PCI directory names unavailable: %v", err)
	}
	if err := os.Symlink(filepath.Join(root, "0000:09:00.0"), device); err != nil {
		t.Skip(err)
	}
	c := processVRAMCollector{procRoot: proc, drmRoot: drm}
	rows, err := c.amdProcesses(context.Background(), map[string]string{"0000:09:00.0": "cmp170-gpu1"}, time.Now())
	if err != nil || len(rows) != 1 || rows[0].VRAMUsedMB != 2 {
		t.Fatalf("%+v %v", rows, err)
	}
}

func TestProcessVRAMCollectAndUnitAttribution(t *testing.T) {
	root := t.TempDir()
	var cfg Config
	if err := yaml.Unmarshal([]byte("node_id: cmp170\nyielding_gpu_units:\n  - vram-gpu-filler.service\n  - vram-gpu-filler@*.service\nllamacpp:\n  servers:\n    - id: router\n      journal_unit: llama-router.service\n      model_paths:\n        model-a: /models/a.gguf\nruntime_targets:\n  - target_id: cmp170-speech\n    unit: vram-governor-speech.service\n  - target_id: cmp170-video-managed\n    unit: comfy-managed.service\n  - target_id: cmp170-comfy\n    unit: comfy.service\n"), &cfg); err != nil {
		t.Fatal(err)
	}
	processFixture(t, root, "101/cgroup", "0::/system.slice/child.scope\n")
	processFixture(t, root, "101/status", "Name:\tllama-server\nPPid:\t100\n")
	processFixture(t, root, "101/cmdline", "llama-server\x00-m\x00/models/a.gguf\x00")
	processFixture(t, root, "100/cgroup", "0::/system.slice/llama-router.service/nested\n")
	processFixture(t, root, "100/cmdline", "llama-server\x00--models-dir\x00/models\x00")
	processFixture(t, root, "102/cgroup", "1:name=systemd:/system.slice/vram-governor-speech.service\n")
	processFixture(t, root, "102/cmdline", "python\x00speech.py\x00")
	processFixture(t, root, "103/cgroup", "0::/system.slice/comfy-managed.service\n")
	processFixture(t, root, "104/cgroup", "0::/system.slice/comfy.service\n")
	processFixture(t, root, "105/cgroup", "0::/unconfigured.service\n")
	processFixture(t, root, "106/cgroup", "0::/system.slice/vram-gpu-filler@night.service/miner.scope\n")
	c := processVRAMCollector{cfg: &cfg, procRoot: root, command: func(ctx context.Context, args ...string) ([]byte, error) {
		switch args[0] {
		case "--query-gpu=uuid,pci.bus_id":
			return []byte("GPU-A,00000000:07:00.0\n"), nil
		case "--query-compute-apps=gpu_uuid,pid,used_memory":
			return []byte("GPU-A,101,2048\nGPU-A,102,500\nGPU-A,103,128\nGPU-A,104,64\nGPU-A,105,32\nGPU-A,106,1026\n"), nil
		default:
			t.Errorf("unexpected command %v", args)
			return nil, errors.New("unexpected")
		}
	}}
	rows, err := c.collect(context.Background(), []wsproto.AcceleratorTelemetry{{Index: 0, Vendor: "nvidia", PCIBusID: "0000:07:00.0"}})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"cmp170-router", "cmp170-speech", "cmp170-video-managed", "cmp170-comfy", "", ""}
	if len(rows) != len(want) {
		t.Fatalf("%+v", rows)
	}
	for i, r := range rows {
		if r.TargetID != want[i] || r.SampledAt.IsZero() || r.Yielding != (r.PID == 106) {
			t.Fatalf("%+v", rows)
		}
	}
	if rows[0].Model != "model-a" || rows[1].Model != "" {
		t.Fatalf("%+v", rows)
	}
}

func TestProcessVRAMYieldingUnitCgroups(t *testing.T) {
	root := t.TempDir()
	processFixture(t, root, "200/cgroup", "0::/system.slice/vram-gpu-filler@night.service\n")
	processFixture(t, root, "200/status", "PPid:\t1\n")
	processFixture(t, root, "201/cgroup", "0::/system.slice/vram-gpu-filler@night.service/miner.scope\n")
	processFixture(t, root, "201/status", "PPid:\t200\n")
	processFixture(t, root, "202/cgroup", "0::/system.slice/vram-gpu-filler.service\n")
	processFixture(t, root, "203/cgroup", "0::/system.slice/gpu-miner@reserved.service\n")
	processFixture(t, root, "204/cgroup", "0::/system.slice/other.service\n")
	c := processVRAMCollector{cfg: &Config{YieldingGPUUnits: []string{"vram-gpu-filler.service", "vram-gpu-filler@*.service"}}, procRoot: root}
	for _, pid := range []int{200, 201, 202} {
		if !c.yielding(pid) {
			t.Fatalf("filler process %d was not classified as yielding", pid)
		}
	}
	for _, pid := range []int{203, 204, 999} {
		if c.yielding(pid) {
			t.Fatalf("non-filler process %d was classified as yielding", pid)
		}
	}
}

func TestProcessVRAMInstanceAncestorAndAlias(t *testing.T) {
	root := t.TempDir()
	processFixture(t, root, "12/status", "PPid: 11\n")
	processFixture(t, root, "12/cmdline", "llama-server\x00--alias=child-model\x00-m\x00/path/model.gguf\x00")
	c := processVRAMCollector{cfg: &Config{NodeID: "node"}, procRoot: root}
	got := c.owner(12, "", nil, map[int]processOwner{11: {target: "node-inst-abc", model: "configured-model"}})
	if got.target != "node-inst-abc" || got.model != "configured-model" {
		t.Fatal(got)
	}
	got = c.owner(12, "", nil, nil)
	if got.target != "" || got.model != "child-model" {
		t.Fatal(got)
	}
	// A corrupt/cyclic ancestry must terminate.
	processFixture(t, root, "11/status", "PPid: 12\n")
	if got = c.owner(12, "", nil, nil); got.target != "" {
		t.Fatal(got)
	}
}

func TestProcessVRAMSlowToolDoesNotDelayTelemetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	at := time.Now().UTC()
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	var calls atomic.Int32
	var deadline time.Time
	s := &processVRAMSampler{last: []wsproto.RuntimeVRAMObservation{{PID: 42, SampledAt: at, VRAMUsedMB: 12}}, query: func(ctx context.Context, _ []wsproto.AcceleratorTelemetry) ([]wsproto.RuntimeVRAMObservation, error) {
		calls.Add(1)
		deadline, _ = ctx.Deadline()
		close(entered)
		<-release // Deliberately ignore cancellation, like a wedged driver.
		return nil, ctx.Err()
	}}
	out := make(chan wsproto.TelemetryPayload, 1)
	go telemetrySamplingLoop(ctx, &Config{NodeID: "node", HeartbeatIntervalSeconds: 1}, slog.New(slog.NewTextHandler(io.Discard, nil)), &SystemSampler{}, nil, func(context.Context) ([]wsproto.AcceleratorTelemetry, error) { return nil, nil }, out, s)
	select {
	case p := <-out:
		if len(p.Processes) != 1 || !p.Processes[0].SampledAt.Equal(at) {
			t.Fatal(p.Processes)
		}
	case <-time.After(time.Second):
		t.Fatal("initial telemetry blocked on process collection")
	}
	<-entered
	if deadline.IsZero() || deadline.After(time.Now().Add(time.Second)) {
		t.Fatalf("unbounded process deadline: %v", deadline)
	}
	select {
	case p := <-out:
		if len(p.Processes) != 1 || !p.Processes[0].SampledAt.Equal(at) {
			t.Fatal("stale timestamp refreshed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("slow tool delayed telemetry cadence")
	}
	if calls.Load() != 1 {
		t.Fatal("overlapping scans", calls.Load())
	}
}

func TestProcessVRAMFailedScanRetainsTimestamp(t *testing.T) {
	at := time.Now().UTC().Add(-time.Minute)
	s := &processVRAMSampler{last: []wsproto.RuntimeVRAMObservation{{PID: 42, SampledAt: at}}, query: func(context.Context, []wsproto.AcceleratorTelemetry) ([]wsproto.RuntimeVRAMObservation, error) {
		return nil, errors.New("driver failed")
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.sample(ctx, time.Second, nil)
	// The mutex protects completion; no sleep-based synchronization.
	deadline := time.After(time.Second)
	for {
		s.mu.Lock()
		busy := s.busy
		s.mu.Unlock()
		if !busy {
			break
		}
		select {
		case <-deadline:
			t.Fatal("scan did not finish")
		default:
		}
	}
	cancel()
	rows := s.sample(ctx, time.Second, nil)
	if len(rows) != 1 || !rows[0].SampledAt.Equal(at) {
		t.Fatal(rows)
	}
	rows[0].PID = 0
	if s.last[0].PID != 42 {
		t.Fatal("cache shared with telemetry writer")
	}
}

func TestProcessVRAMRuntimeTargetValidation(t *testing.T) {
	c := Config{NodeID: "node", RuntimeTargets: []RuntimeTargetConfig{{TargetID: "node-speech", Unit: "speech.service"}}}
	if err := c.validateRuntimeTargets(); err != nil {
		t.Fatal(err)
	}
	// Runtime-named controller targets (cmp170-speech on node cmp170-node) are valid,
	// and one unit may serve a different target on each card.
	c.RuntimeTargets = []RuntimeTargetConfig{
		{TargetID: "speech", Unit: "speech.service", AcceleratorID: "node-gpu0"},
		{TargetID: "speech-gpu1", Unit: "speech.service", AcceleratorID: "node-gpu1"},
	}
	if err := c.validateRuntimeTargets(); err != nil {
		t.Fatal(err)
	}
	for _, target := range []RuntimeTargetConfig{
		{TargetID: "", Unit: "speech.service"},
		{TargetID: "speech", Unit: "speech.service", AcceleratorID: "other-gpu0"},
		{TargetID: "node-speech", Unit: ""},
		{TargetID: "node-speech", Unit: "/system.slice/speech.service"},
		{TargetID: "node-speech", Unit: " speech.service"},
	} {
		c.RuntimeTargets = []RuntimeTargetConfig{target}
		if err := c.validateRuntimeTargets(); err == nil {
			t.Fatalf("accepted %+v", target)
		}
	}
	c.LlamaCPP.Servers = []LlamaCPPServerConfig{{ID: "router", JournalUnit: "router.service"}}
	c.RuntimeTargets = []RuntimeTargetConfig{{TargetID: "node-speech", Unit: "router.service"}}
	if err := c.validateRuntimeTargets(); err == nil {
		t.Fatal("accepted conflicting unit ownership")
	}
}

func TestProcessVRAMSuccessfulSampleReachesTelemetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	at := time.Now().UTC()
	s := &processVRAMSampler{query: func(context.Context, []wsproto.AcceleratorTelemetry) ([]wsproto.RuntimeVRAMObservation, error) {
		return []wsproto.RuntimeVRAMObservation{{PID: 17, TargetID: "node-router", AcceleratorID: "node-gpu2", Model: "a", VRAMUsedMB: 2048, SampledAt: at}}, nil
	}}
	out := make(chan wsproto.TelemetryPayload, 1)
	go telemetrySamplingLoop(ctx, &Config{NodeID: "node", HeartbeatIntervalSeconds: 1}, slog.New(slog.NewTextHandler(io.Discard, nil)), &SystemSampler{}, nil, func(context.Context) ([]wsproto.AcceleratorTelemetry, error) { return nil, nil }, out, s)
	deadline := time.After(3 * time.Second)
	for {
		select {
		case p := <-out:
			if len(p.Processes) == 0 {
				continue
			}
			if p.Processes[0].PID != 17 || p.Processes[0].TargetID != "node-router" || !p.Processes[0].SampledAt.Equal(at) {
				t.Fatal(p.Processes)
			}
			return
		case <-deadline:
			t.Fatal("completed process scan never reached telemetry")
		}
	}
}

func TestProcessVRAMExpiredScanDoesNotRefreshCache(t *testing.T) {
	at := time.Now().UTC().Add(-time.Minute)
	completed := make(chan struct{})
	s := &processVRAMSampler{last: []wsproto.RuntimeVRAMObservation{{PID: 42, SampledAt: at}}, query: func(ctx context.Context, _ []wsproto.AcceleratorTelemetry) ([]wsproto.RuntimeVRAMObservation, error) {
		<-ctx.Done()
		defer close(completed)
		return []wsproto.RuntimeVRAMObservation{{PID: 99, SampledAt: time.Now()}}, nil
	}}
	ctx, cancel := context.WithCancel(context.Background())
	s.sample(ctx, time.Second, nil)
	cancel()
	<-completed
	// Query completion precedes the cache lock. Taking the lock may happen on
	// either side; neither path is permitted to replace a cached row after cancel.
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.last) != 1 || s.last[0].PID != 42 || !s.last[0].SampledAt.Equal(at) {
		t.Fatal(s.last)
	}
}

// One speech unit serves a different target on each card.
func TestProcessVRAMUnitScopedPerCard(t *testing.T) {
	root := t.TempDir()
	processFixture(t, root, "40/cgroup", "0::/system.slice/vram-governor-speech.service\n")
	processFixture(t, root, "40/cmdline", "python3\x00server.py\x00")
	c := processVRAMCollector{cfg: &Config{NodeID: "node"}, procRoot: root}
	units := map[string]string{
		"vram-governor-speech.service@node-gpu0": "speech-gpu0",
		"vram-governor-speech.service@node-gpu2": "speech-gpu2",
		"vram-governor-speech.service":           "speech-any",
	}
	if got := c.owner(40, "node-gpu2", units, nil); got.target != "speech-gpu2" {
		t.Fatal(got)
	}
	if got := c.owner(40, "node-gpu0", units, nil); got.target != "speech-gpu0" {
		t.Fatal(got)
	}
	if got := c.owner(40, "node-gpu1", units, nil); got.target != "speech-any" {
		t.Fatal(got)
	}
}

func TestProcessVRAMTranslatesHostPIDs(t *testing.T) {
	root := t.TempDir()
	processFixture(t, root, "77/cmdline", "llama-server\x00")
	mapPath := filepath.Join(t.TempDir(), "gpu-pids.json")
	if err := os.WriteFile(mapPath, []byte(`{"updated":"2026-10-22T08:00:00Z","pids":[{"host_pid":1884954,"ns_pid":77},{"host_pid":5,"ns_pid":6}]}`), 0o644); err != nil {
		t.Fatal(err)
	}
	c := processVRAMCollector{cfg: &Config{NodeID: "node", HostPIDMapPath: mapPath}, procRoot: root}
	rows := []wsproto.RuntimeVRAMObservation{{PID: 1884954}, {PID: 77}, {PID: 999}}
	c.translateHostPIDs(rows)
	if rows[0].PID != 77 || rows[1].PID != 77 || rows[2].PID != 999 {
		t.Fatalf("%+v", rows)
	}
}

// An unreadable process (another user's, as seen by the unprivileged agent)
// is skipped; it must not fail the whole AMD scan.
func TestProcessVRAMSkipsUnreadableProcesses(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("permission checks do not apply to root")
	}
	root := t.TempDir()
	processFixture(t, root, "10/fdinfo/3", "drm-pdev:\t0000:05:00.0\ndrm-memory-vram:\t1024 KiB\n")
	locked := filepath.Join(root, "11", "fdinfo")
	if err := os.MkdirAll(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(locked, 0o755)
	c := processVRAMCollector{cfg: &Config{NodeID: "node"}, procRoot: root, drmRoot: t.TempDir()}
	rows, err := c.amdProcesses(context.Background(), map[string]string{"0000:05:00.0": "node-gpu1"}, time.Now())
	if err != nil {
		t.Fatalf("unreadable process failed the scan: %v", err)
	}
	if len(rows) != 1 || rows[0].PID != 10 {
		t.Fatalf("%+v", rows)
	}
}
