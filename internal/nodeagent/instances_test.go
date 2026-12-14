package nodeagent

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/wsproto"
)

func writeInstanceTestGGUF(t *testing.T) string {
	t.Helper()
	var b bytes.Buffer
	b.WriteString("GGUF")
	_ = binary.Write(&b, binary.LittleEndian, uint32(3))
	_ = binary.Write(&b, binary.LittleEndian, uint64(0))
	_ = binary.Write(&b, binary.LittleEndian, uint64(1))
	key := "test.context_length"
	_ = binary.Write(&b, binary.LittleEndian, uint64(len(key)))
	b.WriteString(key)
	_ = binary.Write(&b, binary.LittleEndian, uint32(4))
	_ = binary.Write(&b, binary.LittleEndian, uint32(131072))
	path := filepath.Join(t.TempDir(), "m.gguf")
	if err := os.WriteFile(path, b.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func instanceTestManager(t *testing.T, count int) (*instanceManager, domain.InstanceSpec) {
	t.Helper()
	path := writeInstanceTestGGUF(t)
	cfg := &Config{NodeID: "n", LlamaServerPath: os.Args[0], InstanceStatePath: filepath.Join(t.TempDir(), "instances.json"), InstanceGatewayListen: "127.0.0.1:0", InstanceGatewayPublicEndpoint: "http://controller:9478"}
	mapping := map[string]int{}
	o := newCapabilityObserver("n")
	o.telemetryAt = time.Now()
	spec := domain.InstanceSpec{NodeID: "n", ModelID: "m", Context: 4096, Slots: 2}
	for i := 0; i < count; i++ {
		mapping[fmt.Sprintf("CUDA%d", i)] = i
		o.telemetry = append(o.telemetry, wsproto.AcceleratorTelemetry{Index: i, VRAMFreeMB: int64((i + 1) * 1000)})
		spec.Cards = append(spec.Cards, fmt.Sprintf("n-gpu%d", i))
	}
	cfg.LlamaCPP.Servers = []LlamaCPPServerConfig{{ID: "router", ModelPaths: map[string]string{"m": path}, DeviceAcceleratorIndexes: mapping}}
	m := newInstanceManager(cfg, o)
	if m.initError != nil {
		t.Fatal(m.initError)
	}
	// Preserve the actual listener port across restart/adoption.
	cfg.InstanceGatewayListen = m.gateway.Addr
	t.Cleanup(m.closeGateway)
	resolved, err := m.resolve(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	return m, resolved.Spec
}
func TestInstanceResolvesDevicesAndProportionalSplit(t *testing.T) {
	for _, count := range []int{1, 5} {
		m, s := instanceTestManager(t, count)
		if len(s.Devices) != count || len(s.TensorSplit) != count {
			t.Fatal(s)
		}
		for i, v := range s.TensorSplit {
			if v != float64((i+1)*1000) {
				t.Fatal(s.TensorSplit)
			}
		}
		r, err := m.resolve(context.Background(), s)
		if err != nil || r.TrainedContext != 131072 {
			t.Fatalf("%+v %v", r, err)
		}
		args := strings.Join(instanceArgs(s, 12345), " ")
		if !strings.Contains(args, "-lv 4 --metrics") || !strings.Contains(args, "--host 127.0.0.1") {
			t.Fatal(args)
		}
	}
}
func TestInstanceRefusesResidentAndLoadingRouters(t *testing.T) {
	for _, state := range []string{"loaded", "loading"} {
		m, s := instanceTestManager(t, 5)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprintf(w, "{\"data\":[{\"id\":\"m\",\"status\":\"%s\"}]}", state)
		}))
		m.cfg.LlamaCPP.Servers[0].Endpoint = server.URL
		m.cfg.LlamaCPP.Servers[0].RouterManaged = true
		m.cfg.LlamaCPP.Servers[0].AcceleratorIndex = 4
		if err := m.routersFree(context.Background(), s); err == nil {
			t.Fatalf("router state %s accepted", state)
		}
		server.Close()
	}
}
func TestInstanceLedgerChecksumAndCancelBeforeStart(t *testing.T) {
	m, s := instanceTestManager(t, 1)
	id := s.InstanceID(1)
	if err := m.cancelBeforeStart(s, id, 1); err != nil {
		t.Fatal(err)
	}
	report, err := m.start(context.Background(), s, id, 1)
	if err != nil || report.State != "stopped" || report.PID != 0 {
		t.Fatalf("cancelled start resurrected: %+v %v", report, err)
	}
	b, err := os.ReadFile(m.path())
	if err != nil {
		t.Fatal(err)
	}
	b = bytes.Replace(b, []byte("stopped"), []byte("ready"), 1)
	if err = os.WriteFile(m.path(), b, 0600); err != nil {
		t.Fatal(err)
	}
	restarted := newInstanceManager(m.cfg, m.observer)
	if restarted.initError == nil {
		t.Fatal("corrupt instance ledger accepted")
	}
}

func TestInstanceSnapshotCannotBlockHeartbeatWriter(t *testing.T) {
	m, _ := instanceTestManager(t, 1)
	m.mu.Lock()
	defer m.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- sendInstanceSnapshot(context.Background(), nil, m) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("instance ledger blocked heartbeat writer")
	}
}

func TestInstanceAdvertisementAlwaysUsesFullTargetID(t *testing.T) {
	m, s := instanceTestManager(t, 1)
	m.cfg.NodeID = "inst"
	s.NodeID = "inst"
	s.Cards = []string{"inst-gpu0"}
	id := s.InstanceID(1)
	m.entries[id] = &instanceEntry{InstanceReport: domain.InstanceReport{ID: id, Generation: 1, Spec: s, State: "ready", Endpoint: "http://127.0.0.1:1234"}}
	ads := m.advertisements()
	if len(ads) != 1 || ads[0].ID != "inst-inst-"+id {
		t.Fatalf("ambiguous target ID: %+v", ads)
	}
}

// A multi-card instance must look like a multi-card router to the
// controller: one accelerator, the rest as companions, and no per-workload
// accelerator count above the node ceiling (the controller rejected the
// whole node refresh for a 3-card instance).
func TestInstanceAdvertisementUsesCompanionCards(t *testing.T) {
	m, s := instanceTestManager(t, 3)
	id := s.InstanceID(1)
	m.entries[id] = &instanceEntry{InstanceReport: domain.InstanceReport{ID: id, Generation: 1, Spec: s, State: "ready", Endpoint: "http://127.0.0.1:1234"}}
	ads := m.advertisements()
	if len(ads) != 1 {
		t.Fatalf("advertisements: %+v", ads)
	}
	if ads[0].MaxAcceleratorsPerWorkload != 0 || len(ads[0].CompanionAcceleratorIndexes) != len(s.Cards)-1 {
		t.Fatalf("multi-card instance advertised as max=%d companions=%v for cards %v", ads[0].MaxAcceleratorsPerWorkload, ads[0].CompanionAcceleratorIndexes, s.Cards)
	}
}
