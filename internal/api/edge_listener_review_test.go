package api

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"vram-governor/internal/edge"
)

func TestCoreWebsocketOriginThroughHTTPAndTLSListeners(t *testing.T) {
	api, _, stop := testServer(t)
	defer stop()
	api.cfg.Auth.OpenLANAPI = true
	coreCtx, cancelCore := context.WithCancel(context.Background())
	socket := filepath.Join(os.TempDir(), fmt.Sprintf("vg-origin-%x.sock", time.Now().UnixNano()))
	defer os.Remove(socket)
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	core := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Cancel upgraded handlers explicitly during cleanup: /ws subscribes
		// to controller events rather than reading from the client connection.
		api.SocketHandler().ServeHTTP(w, r.WithContext(coreCtx))
	}))
	core.Listener.Close()
	core.Listener = listener
	core.Start()
	defer func() { cancelCore(); core.Close() }()
	proxy := edge.New(edge.Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer proxy.Close()
	for _, secure := range []bool{false, true} {
		t.Run(fmt.Sprintf("TLS=%t", secure), func(t *testing.T) {
			public := httptest.NewServer(proxy.HTTPHandler())
			if secure {
				public.Close()
				public = httptest.NewTLSServer(proxy.TLSHandler())
			}
			defer public.Close()
			wsURL := "ws" + strings.TrimPrefix(public.URL, "http") + "/ws"
			for _, matching := range []bool{true, false} {
				t.Run(fmt.Sprintf("matching=%t", matching), func(t *testing.T) {
					origin := public.URL
					if !matching {
						origin = "https://other.example"
					}
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					conn, response, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPClient: public.Client(), HTTPHeader: http.Header{"Origin": {origin}}})
					if !matching {
						if conn != nil {
							conn.CloseNow()
						}
						if err == nil || response == nil || response.StatusCode != http.StatusForbidden {
							t.Fatalf("mismatched Origin: response=%v err=%v", response, err)
						}
						return
					}
					if err != nil {
						t.Fatalf("matching Origin: response=%v err=%v", response, err)
					}
					defer conn.CloseNow()
					if response.StatusCode != http.StatusSwitchingProtocols {
						t.Fatalf("status=%d", response.StatusCode)
					}
					var message struct {
						Type string `json:"type"`
					}
					if err := wsjson.Read(ctx, conn, &message); err != nil || message.Type != "status" {
						t.Fatalf("real core status message=%+v err=%v", message, err)
					}
				})
			}
		})
	}
}
