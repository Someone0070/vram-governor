package nodeagent

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"testing"
	"time"

	"vram-governor/internal/wsproto"
)

func TestDiscoveryPublishesEmptyRuntimeRefresh(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	defer backend.Close()
	cfg := &Config{NodeID: "node", CapabilityRefreshSeconds: 1}
	cfg.LlamaCPP.Servers = []LlamaCPPServerConfig{{ID: "router", Endpoint: backend.URL}}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	out := make(chan []wsproto.AdapterAdvertisement, 1)
	go capabilityDiscoveryLoop(ctx, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), out, nil)
	select {
	case advertisements := <-out:
		if len(advertisements) != 0 {
			t.Fatalf("failed discovery advertised %+v", advertisements)
		}
	case <-ctx.Done():
		t.Fatal("all-runtime discovery failure was not reported")
	}
}

func TestCalibrationAcknowledgementRequiresCurrentToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "maintenance")
	t.Setenv("VRAM_LLAMA_MAINTENANCE_FILE", path)
	if err := os.WriteFile(path, []byte(`{"token":"current","idle_seconds":3600}`), 0600); err != nil {
		t.Fatal(err)
	}
	ack := func(token string) []byte {
		data, _ := json.Marshal(wsproto.AckPayload{OK: true, Message: "calibration:" + token})
		return data
	}
	recordCalibrationAck(ack("stale"))
	if _, err := os.Stat(path + ".ack"); !os.IsNotExist(err) {
		t.Fatalf("stale ack accepted: %v", err)
	}
	recordCalibrationAck(ack("current"))
	if data, err := os.ReadFile(path + ".ack"); err != nil || string(data) != "current" {
		t.Fatalf("current ack missing: %q %v", data, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path + ".ack"); err != nil {
		t.Fatal(err)
	}
	recordCalibrationAck(ack("current"))
	if _, err := os.Stat(path + ".ack"); !os.IsNotExist(err) {
		t.Fatalf("removed marker accepted ack: %v", err)
	}
}

func TestCalibrationHeartbeatReportsHoldAndRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "maintenance")
	t.Setenv("VRAM_LLAMA_MAINTENANCE_FILE", path)
	progressPath := filepath.Join(t.TempDir(), "calibration.json")
	t.Setenv("VRAM_CALIBRATION_PROGRESS_FILE", progressPath)
	if err := os.WriteFile(progressPath, []byte(`{"run_id":"run-a","outcome":"running","cards":["gpu0"]}`), 0600); err != nil {
		t.Fatal(err)
	}
	messages := make(chan calibrationHeartbeat, 3)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for i := 0; i < 3; i++ {
			var env wsproto.Envelope
			if wsjson.Read(r.Context(), conn, &env) != nil {
				return
			}
			var hb calibrationHeartbeat
			if json.Unmarshal(env.Payload, &hb) != nil {
				return
			}
			messages <- hb
		}
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if err := os.WriteFile(path, []byte(`{"token":"current","idle_seconds":120}`), 0600); err != nil {
		t.Fatal(err)
	}
	send := func() calibrationHeartbeat {
		t.Helper()
		if err := sendCalibrationHeartbeat(ctx, conn, "node", true); err != nil {
			t.Fatal(err)
		}
		select {
		case hb := <-messages:
			return hb
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return calibrationHeartbeat{}
		}
	}
	hb := send()
	if string(hb.Calibration) != `{"run_id":"run-a","outcome":"running","cards":["gpu0"]}` {
		t.Fatalf("progress not forwarded: %s", hb.Calibration)
	}
	if hb.CalibrationToken == nil || *hb.CalibrationToken != "current" || hb.CalibrationIdleSeconds != 120 || hb.CalibrationGranted || !hb.Ready {
		t.Fatalf("marker missing: %+v", hb)
	}
	data, _ := json.Marshal(wsproto.AckPayload{OK: true, Message: "calibration:current"})
	recordCalibrationAck(data)
	if hb := send(); !hb.CalibrationGranted {
		t.Fatal("acknowledged hold not retained across reconnect")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if hb := send(); hb.CalibrationToken == nil || *hb.CalibrationToken != "" || hb.CalibrationGranted {
		t.Fatalf("marker removal not reported: %+v", hb)
	}
}
