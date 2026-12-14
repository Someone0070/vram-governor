package nodeagent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"vram-governor/internal/wsproto"
)

func TestCommandResultPublishesReadinessBeforeCompletion(t *testing.T) {
	for _, ready := range []bool{false, true} {
		t.Run(map[bool]string{false: "unresolved", true: "settled"}[ready], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			sent := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := websocket.Accept(w, r, nil)
				if err != nil {
					sent <- err
					return
				}
				defer conn.CloseNow()
				sent <- sendCommandResult(ctx, conn, "node", ready, wsproto.CommandResultPayload{ID: "finished", NodeID: "node", OK: ready})
			}))
			defer server.Close()
			conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.CloseNow()
			var env wsproto.Envelope
			if err := wsjson.Read(ctx, conn, &env); err != nil {
				t.Fatal(err)
			}
			if env.Type != wsproto.MsgHeartbeat {
				t.Fatalf("completion preceded readiness: %s", env.Type)
			}
			var heartbeat wsproto.HeartbeatPayload
			if err := json.Unmarshal(env.Payload, &heartbeat); err != nil || heartbeat.Ready != ready {
				t.Fatalf("readiness was not preserved: %+v err=%v", heartbeat, err)
			}
			if err := wsjson.Read(ctx, conn, &env); err != nil {
				t.Fatal(err)
			}
			if env.Type != wsproto.MsgCommandResult {
				t.Fatalf("missing command result: %s", env.Type)
			}
			if err := <-sent; err != nil {
				t.Fatal(err)
			}
		})
	}
}
