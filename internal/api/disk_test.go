package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/wsproto"
)

func TestDiskConfigShadowByDefault(t *testing.T) {
	for _, mode := range []string{"", "off", "shadow", "live", "invalid"} {
		path := filepath.Join(t.TempDir(), "controller.yaml")
		data := "listen_addr: ':8080'\n"
		if mode != "" {
			data += "workloads:\n  planner:\n    disk_mode: " + mode + "\n"
		}
		if e := os.WriteFile(path, []byte(data), 0600); e != nil {
			t.Fatal(e)
		}
		cfg, e := LoadConfig(path)
		if mode == "invalid" {
			if e == nil {
				t.Fatal("invalid disk mode accepted")
			}
			continue
		}
		if e != nil {
			t.Fatal(e)
		}
		want := mode
		if want == "" {
			want = "shadow"
		}
		if cfg.Workloads.Planner.DiskMode != want {
			t.Fatal(cfg.Workloads.Planner.DiskMode)
		}
	}
}
func TestAdminDiskAuthInventoryProgressAndReasons(t *testing.T) {
	s, _, cancel := testServer(t)
	defer cancel()
	if _, e := s.nodes.UpsertNode(context.Background(), &domain.Node{ID: "disk-node"}); e != nil {
		t.Fatal(e)
	}
	s.observeDisk(wsproto.DiskInventoryPayload{NodeID: "disk-node", Directories: []planner.DiskDirectory{{Path: "/models", FreeBytes: 900, ReserveBytes: 100}}, Files: []planner.DiskFile{{Model: "local", Path: "/models/local.gguf", Identity: planner.DiskIdentity{Size: 100}}}, Copies: []planner.DiskCopy{{Fetch: planner.DiskFetch{Model: "incoming"}, Bytes: 20, State: "copying"}}})
	s.telemetryMu.Lock()
	s.diskPlan = planner.Plan{Actions: []planner.Action{{NodeID: "disk-node", Kind: "fetch", Model: "incoming", Reason: "finishes queue sooner including copy"}}}
	s.telemetryMu.Unlock()
	for _, tc := range []struct {
		token string
		code  int
	}{{"", 401}, {"alice-token", 403}, {"admin-token", 200}} {
		w := instanceAPIRequest(t, s, http.MethodGet, "/v1/admin/disk", tc.token, nil)
		if w.Code != tc.code {
			t.Fatalf("%s: %d %s", tc.token, w.Code, w.Body.String())
		}
		if tc.code == 200 {
			for _, want := range []string{"incoming", "copying", "free_bytes", "finishes queue sooner", "no instance gateway"} {
				if !strings.Contains(w.Body.String(), want) {
					t.Fatal(w.Body.String())
				}
			}
		}
	}
}
func TestDiskWebsocketInventoryBindsToNode(t *testing.T) {
	s, m, cancel := testServer(t)
	defer cancel()
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	c, _, e := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/ws/node", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer node-a-token"}}})
	if e != nil {
		t.Fatal(e)
	}
	defer c.CloseNow()
	ready := true
	if e = wsjson.Write(ctx, c, wsproto.Envelope{Type: wsproto.MsgRegister, Payload: mustJSON(wsproto.RegisterPayload{NodeID: "node-a", Ready: &ready})}); e != nil {
		t.Fatal(e)
	}
	var ack wsproto.Envelope
	if e = wsjson.Read(ctx, c, &ack); e != nil {
		t.Fatal(e)
	}
	for _, node := range []string{"spoofed", "node-a"} {
		if e = wsjson.Write(ctx, c, wsproto.Envelope{Type: wsproto.MsgDiskInventory, Payload: mustJSON(wsproto.DiskInventoryPayload{NodeID: node, BytesPerSecond: 123})}); e != nil {
			t.Fatal(e)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		s.telemetryMu.RLock()
		inv, ok := s.diskReports["node-a"]
		_, spoof := s.diskReports["spoofed"]
		s.telemetryMu.RUnlock()
		if spoof {
			t.Fatal("accepted spoofed node inventory")
		}
		if ok && inv.BytesPerSecond == 123 {
			if len(m.DiskInventories()) != 1 {
				t.Fatal("manager missed inventory")
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("inventory did not reach controller")
}
func TestDiskModeAdminUpdate(t *testing.T) {
	s, m, cancel := testServer(t)
	defer cancel()
	for _, mode := range []string{"live", "off", "shadow"} {
		w := instanceAPIRequest(t, s, http.MethodPost, "/v1/admin/planner", "admin-token", map[string]any{"disk_mode": mode})
		if w.Code != 200 {
			t.Fatalf("%d %s", w.Code, w.Body.String())
		}
		var result map[string]any
		if e := json.Unmarshal(w.Body.Bytes(), &result); e != nil {
			t.Fatal(e)
		}
		if m.DiskMode() != mode || result["disk_mode"] != mode {
			t.Fatal(result, m.DiskMode())
		}
	}
}
