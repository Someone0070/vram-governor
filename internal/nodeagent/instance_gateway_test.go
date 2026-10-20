package nodeagent

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestInstanceGatewayRoutingAndStates(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.RawQuery != "model=m" || r.Header.Get("Authorization") != "Bearer test" {
			t.Errorf("lost query/header: %s %v", r.URL, r.Header)
		}
		fmt.Fprint(w, r.Method+" "+r.URL.Path)
	}))
	defer upstream.Close()
	_, rawPort, _ := net.SplitHostPort(strings.TrimPrefix(upstream.URL, "http://"))
	port, _ := strconv.Atoi(rawPort)
	m, spec := instanceTestManager(t, 1)
	id := spec.InstanceID(1)
	m.entries[id] = &instanceEntry{InstanceReport: domain.InstanceReport{ID: id, Spec: spec, State: "ready", Port: port}}
	base := "http://" + m.gateway.Addr
	for _, path := range []string{"/v1/chat/completions", "/v1/completions", "/v1/embeddings", "/slots", "/props", "/v1/models", "/health", "/metrics"} {
		req, _ := http.NewRequest(http.MethodPost, base+"/i/"+id+path+"?model=m", strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer test")
		response, err := upstream.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != 200 || string(body) != "POST "+path {
			t.Fatalf("%s: %d %s", path, response.StatusCode, body)
		}
	}
	if calls.Load() != 8 {
		t.Fatalf("forwarded %d routes", calls.Load())
	}
	for _, tc := range []struct {
		state, suffix string
		code          int
	}{
		{"ready", "/i/unknown/health", 404},
		{"starting", "/i/" + id + "/health", 503},
		{"stopped", "/i/" + id + "/health", 404},
		{"stopping", "/i/" + id + "/health", 404},
		{"failed", "/i/" + id + "/health", 404},
		{"ready", "/i/" + id + "/models/load", 404},
		{"ready", "/i/" + id + "/slots/0?action=save", 404},
		{"ready", "/i/" + id + "extra/health", 404},
		{"ready", "/i/" + id, 404},
	} {
		m.mu.Lock()
		m.entries[id].State = tc.state
		m.mu.Unlock()
		response, err := http.Get(base + tc.suffix)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		err = json.NewDecoder(response.Body).Decode(&body)
		response.Body.Close()
		if err != nil || response.StatusCode != tc.code || body["error"] == nil {
			t.Fatalf("%+v: %d %+v %v", tc, response.StatusCode, body, err)
		}
	}
	if calls.Load() != 8 {
		t.Fatalf("forbidden route reached runtime: %d calls", calls.Load())
	}
}

func TestInstanceGatewayFlushesBeforeUpstreamFinishes(t *testing.T) {
	release := make(chan struct{})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Deliberately not SSE: FlushInterval must flush every response write.
		w.Header().Set("Content-Type", "application/octet-stream")
		fmt.Fprint(w, "first\n")
		w.(http.Flusher).Flush()
		select {
		case <-release:
			fmt.Fprint(w, "last\n")
		case <-r.Context().Done():
		}
	}))
	defer upstream.Close()
	defer close(release)
	_, rawPort, _ := net.SplitHostPort(strings.TrimPrefix(upstream.URL, "http://"))
	port, _ := strconv.Atoi(rawPort)
	m, spec := instanceTestManager(t, 1)
	id := spec.InstanceID(1)
	m.entries[id] = &instanceEntry{InstanceReport: domain.InstanceReport{ID: id, Spec: spec, State: "ready", Port: port}}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+m.gateway.Addr+"/i/"+id+"/v1/chat/completions", nil)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	first, err := bufio.NewReader(response.Body).ReadString('\n')
	if err != nil || first != "first\n" {
		t.Fatalf("first write was buffered: %q %v", first, err)
	}
	if m.gateway.ReadTimeout != 0 || m.gateway.WriteTimeout != 0 || m.gateway.ReadHeaderTimeout != 0 || m.gateway.IdleTimeout != 0 || m.gatewayTransport.ResponseHeaderTimeout != 0 || m.gatewayTransport.TLSHandshakeTimeout != 0 {
		t.Fatal("gateway imposes a timeout")
	}
}

func TestInstanceGatewayAdvertisementAndOff(t *testing.T) {
	m, spec := instanceTestManager(t, 1)
	id := spec.InstanceID(1)
	m.entries[id] = &instanceEntry{InstanceReport: domain.InstanceReport{ID: id, Spec: spec, State: "ready", Endpoint: "http://old-relay:1234/old"}}
	m.cfg.InstanceGatewayPublicEndpoint = "http://controller:9478/prefix/"
	expected := "http://controller:9478/prefix/i/" + id
	ads := m.advertisements()
	if len(ads) != 1 || ads[0].Endpoint != expected || m.snapshot().Instances[0].Endpoint != expected {
		t.Fatalf("wrong gateway advertisement: %+v", ads)
	}
	m.cfg.InstanceGatewayPublicEndpoint = ""
	if len(m.advertisements()) != 0 {
		t.Fatal("advertised without controller endpoint")
	}
	m.closeGateway()
	m.cfg.InstanceGatewayListen = ""
	m.cfg.InstanceGatewayPublicEndpoint = "http://controller:9478"
	if err := m.startGateway(); err != nil {
		t.Fatal(err)
	}
	if m.gateway != nil || len(m.advertisements()) != 0 || m.snapshot().Instances[0].Endpoint != "" {
		t.Fatal("disabled gateway advertised an instance")
	}
}

func TestInstanceLedgerIgnoresOldRelayFields(t *testing.T) {
	m, spec := instanceTestManager(t, 1)
	id := spec.InstanceID(1)
	if err := m.cancelBeforeStart(spec, id, 1); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(m.path())
	if err != nil {
		t.Fatal(err)
	}
	var ledger map[string]json.RawMessage
	if err := json.Unmarshal(b, &ledger); err != nil {
		t.Fatal(err)
	}
	var entries map[string]json.RawMessage
	if err := json.Unmarshal(ledger["entries"], &entries); err != nil {
		t.Fatal(err)
	}
	entries[id] = json.RawMessage(strings.Replace(string(entries[id]), "{", "{\"relay_port\":41234,\"future_field\":true,", 1))
	data, _ := json.Marshal(entries)
	hash := sha256.Sum256(data)
	ledger["entries"] = data
	ledger["checksum"], _ = json.Marshal(hex.EncodeToString(hash[:]))
	b, _ = json.Marshal(ledger)
	if err := os.WriteFile(m.path(), b, 0600); err != nil {
		t.Fatal(err)
	}
	m.closeGateway()
	restarted := newInstanceManager(m.cfg, m.observer)
	defer restarted.closeGateway()
	if restarted.initError != nil {
		t.Fatal(restarted.initError)
	}
	if len(restarted.entries) != 1 || restarted.entries[id].State != "stopped" {
		t.Fatal("old ledger lost instance")
	}
	b, _ = os.ReadFile(m.path())
	if strings.Contains(string(b), "relay_port") || strings.Contains(string(b), "future_field") {
		t.Fatal("retired ledger fields were saved again")
	}
}

func TestInstanceGatewaySharesListenerAcrossInstances(t *testing.T) {
	m, spec := instanceTestManager(t, 1)
	listener := m.gateway
	base := "http://" + listener.Addr
	for generation := uint64(1); generation <= 2; generation++ {
		name := fmt.Sprint(generation)
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, name)
		}))
		defer upstream.Close()
		_, rawPort, _ := net.SplitHostPort(strings.TrimPrefix(upstream.URL, "http://"))
		port, _ := strconv.Atoi(rawPort)
		id := spec.InstanceID(generation)
		m.mu.Lock()
		m.entries[id] = &instanceEntry{InstanceReport: domain.InstanceReport{ID: id, Generation: generation, Spec: spec, State: "ready", Port: port}}
		m.mu.Unlock()
	}
	for generation := uint64(1); generation <= 2; generation++ {
		response, err := http.Get(base + "/i/" + spec.InstanceID(generation) + "/health")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != 200 || string(body) != fmt.Sprint(generation) {
			t.Fatalf("instance %d routed incorrectly: %d %q", generation, response.StatusCode, body)
		}
	}
	if m.gateway != listener || len(m.advertisements()) != 2 {
		t.Fatal("instances did not share the gateway")
	}
}
