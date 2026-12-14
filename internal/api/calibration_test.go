package api

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"vram-governor/internal/domain"
	"vram-governor/internal/workloads"
	"vram-governor/internal/wsproto"
)

func TestCalibrationHeartbeatFencesAndResumesAdmission(t *testing.T) {
	srv, manager, stop := testServer(t)
	defer stop()
	gateway := httptest.NewServer(srv.Handler())
	defer gateway.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(gateway.URL, "http")+"/ws/node", &websocket.DialOptions{HTTPHeader: http.Header{"Authorization": []string{"Bearer node-a-token"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	readAck := func() wsproto.AckPayload {
		t.Helper()
		for {
			var env wsproto.Envelope
			if err := wsjson.Read(ctx, conn, &env); err != nil {
				t.Fatal(err)
			}
			if env.Type != wsproto.MsgAck {
				continue
			}
			var ack wsproto.AckPayload
			if err := json.Unmarshal(env.Payload, &ack); err != nil {
				t.Fatal(err)
			}
			return ack
		}
	}
	if err := wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgRegister, Payload: mustJSON(wsproto.RegisterPayload{NodeID: "node-a"})}); err != nil {
		t.Fatal(err)
	}
	if ack := readAck(); !ack.OK {
		t.Fatalf("register: %+v", ack)
	}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backend.Close()
	manager.RegisterAdapter(workloads.NewHTTPAdapter("llamacpp", "llama", backend.Client()))
	target := workloads.Target{ID: "node-a-router", NodeID: "node-a", Adapter: "llamacpp", Endpoint: backend.URL, Models: []string{"m"}, Slots: 1, Enabled: true}
	manager.RegisterTarget(target)
	heartbeat := func(token string, granted ...bool) wsproto.AckPayload {
		t.Helper()
		payload := map[string]any{"node_id": "node-a", "ready": true, "calibration_token": token, "calibration_idle_seconds": 3600}
		if len(granted) > 0 {
			payload["calibration_granted"] = granted[0]
		}
		if err := wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgHeartbeat, Payload: mustJSON(payload)}); err != nil {
			t.Fatal(err)
		}
		return readAck()
	}
	if ack := heartbeat("hold"); ack.Message != "calibration:hold" || !manager.CalibrationHeld("node-a", "hold") {
		t.Fatalf("hold not acknowledged: %+v", ack)
	}
	row, _, err := manager.Submit(ctx, domain.WorkloadRequest{ID: "held-stream", OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: []byte(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)})
	if err != nil || row.Status == domain.WorkloadRunning || row.Status == domain.WorkloadFailed {
		t.Fatalf("maintenance dispatched work: %+v %v", row, err)
	}
	if ack := heartbeat("hold"); ack.Message != "calibration:hold" || !manager.CalibrationHeld("node-a", "hold") {
		t.Fatalf("queued arrival revoked granted hold: %+v", ack)
	}
	// A reconnected agent retains the acknowledged marker even when the
	// controller no longer remembers its token and new requests are waiting.
	manager.SetCalibrationHold("node-a", "replacement-session")
	if ack := heartbeat("hold", true); ack.Message != "calibration:hold" {
		t.Fatalf("reconnect lost maintenance: %+v", ack)
	}
	done := make(chan error, 1)
	go func() {
		_, err := manager.RunStream(ctx, row.Request.ID, func([]byte) error { return nil })
		done <- err
	}()
	recovered := time.Now()
	if ack := heartbeat(""); !ack.OK || manager.CalibrationHeld("node-a", "hold") {
		t.Fatalf("hold not cleared: %+v", ack)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if time.Since(recovered) > time.Second {
		t.Fatal("hold removal did not wake admission")
	}
	// A fresh token must be refused while the just-served request is recent.
	if ack := heartbeat("too-soon"); ack.Message != "" || manager.CalibrationHeld("node-a", "too-soon") {
		t.Fatalf("recent LB work allowed calibration: %+v", ack)
	}
}
