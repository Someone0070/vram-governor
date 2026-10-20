//go:build linux

package nodeagent

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/wsproto"
)

// The helper is a real child with llama's argv and monitoring contract.
func init() {
	if os.Getenv("VRAM_INSTANCE_TEST_HELPER") != "1" {
		return
	}
	values := capabilityArgs(os.Args[1:])
	if os.Getenv("VRAM_INSTANCE_TEST_MODE") == "oom" {
		time.Sleep(100 * time.Millisecond)
		fmt.Fprintln(os.Stderr, "CUDA0 failed to allocate: out of memory")
		os.Exit(42)
	}
	for _, d := range strings.Split(values["device"], ",") {
		fmt.Fprintf(os.Stderr, "%s model buffer size = 1000.00 MiB\n%s KV buffer size = 100.00 MiB\n", d, d)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, "{\"status\":\"ok\"}") })
	mux.HandleFunc("/v1/models", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{map[string]any{"id": values["alias"]}}})
	})
	mux.HandleFunc("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "{\"id\":\"fake-result\",\"choices\":[{\"message\":{\"content\":\"ok\"}}]}")
	})
	l, err := net.Listen("tcp", "127.0.0.1:"+values["port"])
	if err != nil {
		os.Exit(43)
	}
	if os.Getenv("VRAM_INSTANCE_TEST_MODE") == "crash" {
		go func() {
			time.Sleep(500 * time.Millisecond)
			fmt.Fprintln(os.Stderr, "fake instance crashed")
			os.Exit(44)
		}()
	}
	_ = http.Serve(l, mux)
	os.Exit(0)
}
func waitInstanceState(t *testing.T, m *instanceManager, id, state string) domain.InstanceReport {
	t.Helper()
	until := time.Now().Add(5 * time.Second)
	for time.Now().Before(until) {
		m.poll(context.Background())
		for _, r := range m.snapshot().Instances {
			if r.ID == id && r.State == state {
				return r
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("instance did not become %s: %+v", state, m.snapshot())
	return domain.InstanceReport{}
}
func TestInstanceChildStartStopAndRestartAdoption(t *testing.T) {
	t.Setenv("VRAM_INSTANCE_TEST_HELPER", "1")
	for _, count := range []int{1, 5} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			m, s := instanceTestManager(t, count)
			m.cfg.InstanceGatewayPublicEndpoint = "http://" + m.gateway.Addr
			id := s.InstanceID(1)
			if _, err := m.start(context.Background(), s, id, 1); err != nil {
				t.Fatal(err)
			}
			defer m.stop(id)
			ready := waitInstanceState(t, m, id, "ready")
			ads := m.advertisements()
			if len(ads) != 1 || len(ads[0].CompanionAcceleratorIndexes) != count-1 || ads[0].ModelPools["m"].PoolTokens != s.Context {
				t.Fatal(ads)
			}
			response, err := http.Get(ready.Endpoint + "/v1/chat/completions")
			if err != nil {
				t.Fatal(err)
			}
			body, _ := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if !strings.Contains(string(body), "fake-result") {
				t.Fatal(string(body))
			}
			m.closeGateway()
			adopted := newInstanceManager(m.cfg, m.observer)
			defer adopted.closeGateway()
			if adopted.initError != nil {
				t.Fatal(adopted.initError)
			}
			again := waitInstanceState(t, adopted, id, "ready")
			if again.PID != ready.PID || again.StartTime != ready.StartTime || again.Port != ready.Port {
				t.Fatal("live child was replaced")
			}
			if _, err := adopted.stop(id); err != nil {
				t.Fatal(err)
			}
			waitInstanceState(t, adopted, id, "stopped")
			if len(adopted.advertisements()) != 0 {
				t.Fatal("stopped child advertised")
			}
			observations := adopted.snapshot().Observations
			if len(observations) != 1 || observations[0].Outcome != "loaded" || len(observations[0].Buffers) != count {
				t.Fatalf("%+v", observations)
			}
		})
	}
}
func TestInstanceChildCrashAndDeadRestart(t *testing.T) {
	t.Setenv("VRAM_INSTANCE_TEST_HELPER", "1")
	t.Setenv("VRAM_INSTANCE_TEST_MODE", "crash")
	m, s := instanceTestManager(t, 1)
	id := s.InstanceID(1)
	if _, err := m.start(context.Background(), s, id, 1); err != nil {
		t.Fatal(err)
	}
	defer m.stop(id)
	waitInstanceState(t, m, id, "ready")
	failed := waitInstanceState(t, m, id, "failed")
	if !strings.Contains(failed.LastError, "fake instance crashed") {
		t.Fatal(failed.LastError)
	}
	// A process that dies while the agent is down is reported stopped on adoption.
	m2, s2 := instanceTestManager(t, 1)
	id2 := s2.InstanceID(2)
	if _, err := m2.start(context.Background(), s2, id2, 2); err != nil {
		t.Fatal(err)
	}
	until := time.Now().Add(5 * time.Second)
	for m2.live(m2.entries[id2]) && time.Now().Before(until) {
		time.Sleep(10 * time.Millisecond)
	}
	if m2.live(m2.entries[id2]) {
		t.Fatal("crash helper did not exit")
	}
	m2.closeGateway()
	restarted := newInstanceManager(m2.cfg, m2.observer)
	defer restarted.closeGateway()
	if restarted.initError != nil {
		t.Fatal(restarted.initError)
	}
	report := restarted.snapshot().Instances[0]
	if report.State != "stopped" {
		t.Fatalf("%+v", report)
	}
}
func TestInstanceOOMDoesNotBlockNodeOrAnotherInstance(t *testing.T) {
	t.Setenv("VRAM_INSTANCE_TEST_HELPER", "1")
	t.Setenv("VRAM_INSTANCE_TEST_MODE", "oom")
	m, s := instanceTestManager(t, 1)
	m.cfg.CommandSigningSecret = strings.Repeat("s", 32)
	p := newCommandProcessor(m.cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	p.instancesOnce.Do(func() { p.instances = m })
	command := wsproto.CommandPayload{ID: "instance-oom", IdempotencyKey: "instance-oom", NodeID: "n", Command: "start_instance", Args: map[string]any{"spec": s, "instance_id": s.InstanceID(1), "generation": uint64(1)}, IssuedAt: time.Now(), ExpiresAt: time.Now().Add(time.Minute)}
	command.Signature, _ = wsproto.SignCommand(command, []byte(m.cfg.CommandSigningSecret))
	result := p.Handle(context.Background(), command)
	if !result.OK {
		t.Fatal(result)
	}
	waitInstanceState(t, m, s.InstanceID(1), "failed")
	observations := m.snapshot().Observations
	if len(observations) != 1 || !observations[0].OOM || observations[0].Outcome != "failed" {
		t.Fatalf("%+v", observations)
	}
	if !p.Ready() || p.availability().Warm || len(p.availability().Accelerators) > 0 {
		t.Fatal("failed child blocked node")
	}
	t.Setenv("VRAM_INSTANCE_TEST_MODE", "")
	if _, err := m.start(context.Background(), s, s.InstanceID(2), 2); err != nil {
		t.Fatal(err)
	}
	defer m.stop(s.InstanceID(2))
	waitInstanceState(t, m, s.InstanceID(2), "ready")
}
func TestProbeChildIsNeverAdvertised(t *testing.T) {
	t.Setenv("VRAM_INSTANCE_TEST_HELPER", "1")
	m, s := instanceTestManager(t, 5)
	s.Probe = true
	id := s.InstanceID(1)
	if _, err := m.start(context.Background(), s, id, 1); err != nil {
		t.Fatal(err)
	}
	defer m.stop(id)
	waitInstanceState(t, m, id, "ready")
	if len(m.advertisements()) != 0 {
		t.Fatal("probe advertised to admission")
	}
	if _, err := m.stop(id); err != nil {
		t.Fatal(err)
	}
	if m.snapshot().Instances[0].State != "stopped" {
		t.Fatal("probe kill did not observe exit")
	}
}

func TestInstanceChildRunsWithGatewayOff(t *testing.T) {
	t.Setenv("VRAM_INSTANCE_TEST_HELPER", "1")
	m, spec := instanceTestManager(t, 1)
	m.closeGateway()
	m.cfg.InstanceGatewayListen = ""
	id := spec.InstanceID(1)
	if _, err := m.start(context.Background(), spec, id, 1); err != nil {
		t.Fatal(err)
	}
	defer m.stop(id)
	ready := waitInstanceState(t, m, id, "ready")
	if ready.PID == 0 || ready.Endpoint != "" || m.gateway != nil || len(m.advertisements()) != 0 {
		t.Fatalf("gateway-off child: %+v, ads=%+v", ready, m.advertisements())
	}
}
