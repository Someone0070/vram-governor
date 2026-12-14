package main

import (
	"bufio"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"vram-governor/internal/api"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func TestCoreSocketPermissionsAndActiveListener(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	listener, err := listenCoreSocket(socket)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	info, err := os.Stat(socket)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0660 {
		t.Fatalf("mode=%o", info.Mode().Perm())
	}
	if next, err := listenCoreSocket(socket); err == nil {
		next.Close()
		t.Fatal("replaced active listener")
	}
	conn, err := net.Dial("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
}

func TestCoreSocketDoesNotReplaceRegularFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "core.sock")
	if err := os.WriteFile(p, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if listener, err := listenCoreSocket(p); err == nil {
		listener.Close()
		t.Fatal("replaced regular file")
	}
	b, _ := os.ReadFile(p)
	if string(b) != "keep" {
		t.Fatal("regular file changed")
	}
}

func TestCoreGracefulStopFinishesInflightStream(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	defer once.Do(func() { close(release) })
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"first \"}}]}\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"last\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer backend.Close()
	cfg := &api.Config{ListenAddr: "127.0.0.1:0", CoreSocketPath: filepath.Join(t.TempDir(), "core.sock")}
	cfg.Auth.Credentials = []api.CredentialConfig{{ID: "test-client", Token: "test-only-token", OwnerID: "test-owner", Plane: "api", Scopes: []string{"inference:submit"}, Adapters: []string{"llamacpp"}}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	backing := store.NewMemoryStore()
	manager := workloads.NewManager(logger, backing, time.Second)
	manager.RegisterAdapter(workloads.NewHTTPAdapter("llamacpp", "llama", nil))
	manager.RegisterTarget(workloads.Target{ID: "test-target", Adapter: "llamacpp", Endpoint: backend.URL, Models: []string{"m"}, ContextLimit: 4096, Slots: 1, CapacityVerified: true, Enabled: true})
	manager.Start(context.Background())
	defer manager.Close()
	srv := api.NewServer(cfg, logger, backing, nil, nil)
	srv.SetWorkloadManager(manager)
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- serveCore(ctx, cfg, srv) }()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(cfg.CoreSocketPath); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("private listener did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", cfg.CoreSocketPath)
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
	req, _ := http.NewRequest("POST", "http://core/v1/chat/completions", strings.NewReader(`{"model":"m","stream":true,"messages":[{"role":"user","content":"test"}],"governor":{"context_tokens":256}}`))
	req.Header.Set("Authorization", "Bearer test-only-token")
	req.Header.Set("X-VRAM-Edge-Request", "test-edge")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	reader := bufio.NewReader(resp.Body)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(line, "first ") {
			break
		}
	}
	started := time.Now()
	cancel()
	once.Do(func() { close(release) })
	rest, err := io.ReadAll(reader)
	if err != nil || !strings.Contains(string(rest), "last") || !strings.Contains(string(rest), "[DONE]") {
		t.Fatalf("drain truncated stream: %s %v", rest, err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("graceful stop exceeded systemd budget")
	}
	if time.Since(started) >= 15*time.Second {
		t.Fatal("shutdown exceeded 15s")
	}
	rows, _ := backing.ListWorkloads(context.Background())
	if len(rows) != 1 || rows[0].Status != domain.WorkloadSucceeded {
		t.Fatalf("inflight stream did not persist success: %+v", rows)
	}
}
