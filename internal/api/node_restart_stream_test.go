package api

import (
	"context"
	"encoding/json"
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

type agentRestartStreamAdapter struct {
	*workloads.MockAdapter
	finish <-chan struct{}
}

func (a *agentRestartStreamAdapter) StartStream(ctx context.Context, _ domain.WorkloadRequest, _ *domain.ExecutionPlan, _ workloads.Target, emit func([]byte) error) (*domain.ExecutionHandle, error) {
	if err := emit([]byte("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\n")); err != nil {
		return nil, err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-a.finish:
	}
	if err := emit([]byte("data: [DONE]\n\n")); err != nil {
		return nil, err
	}
	return &domain.ExecutionHandle{ExternalID: "serving-runtime"}, nil
}

func TestAgentDisconnectReconnectWithinSuspectWindowKeepsStream(t *testing.T) {
	srv, mgr, shutdown := testServer(t)
	defer shutdown()
	mgr.SetNodeStore(srv.nodes)
	finish := make(chan struct{})
	mgr.RegisterAdapter(&agentRestartStreamAdapter{MockAdapter: workloads.NewMockAdapter(), finish: finish})
	server := httptest.NewServer(srv.Handler())
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	register := func() *websocket.Conn {
		t.Helper()
		conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/ws/node", &websocket.DialOptions{HTTPHeader: map[string][]string{"Authorization": {"Bearer node-a-token"}}})
		if err != nil {
			t.Fatal(err)
		}
		payload := wsproto.RegisterPayload{NodeID: "node-a", NodeName: "serving-node", Adapters: []wsproto.AdapterAdvertisement{{ID: "runtime", Adapter: "mock", AcceleratorIndex: 0, Endpoint: "in-process", Slots: 1}}}
		if err := wsjson.Write(ctx, conn, wsproto.Envelope{Type: wsproto.MsgRegister, Payload: mustJSON(payload)}); err != nil {
			t.Fatal(err)
		}
		var ack wsproto.Envelope
		if err := wsjson.Read(ctx, conn, &ack); err != nil || ack.Type != wsproto.MsgAck {
			t.Fatalf("register: %v %v", ack.Type, err)
		}
		return conn
	}
	conn := register()
	defer conn.CloseNow()
	if err := srv.nodes.UpdateObserved(ctx, "node-a", func(_ *domain.Observed, accelerators *[]domain.Accelerator) {
		*accelerators = []domain.Accelerator{{ID: "node-a-gpu0", NodeID: "node-a", VRAMTotalMB: 24000, VRAMFreeMB: 24000}}
	}); err != nil {
		t.Fatal(err)
	}
	row, _, err := mgr.Submit(ctx, domain.WorkloadRequest{OwnerID: "owner", Adapter: "mock", PinnedTargetID: "node-a-runtime", InteractiveStream: true, Payload: json.RawMessage(`{}`)})
	if err != nil || row.Status != domain.WorkloadRunning {
		t.Fatalf("admission: %+v %v", row, err)
	}
	prefix := make(chan struct{}, 1)
	var output strings.Builder
	type result struct {
		row *domain.Workload
		err error
	}
	done := make(chan result, 1)
	go func() {
		final, err := mgr.RunStream(ctx, row.Request.ID, func(b []byte) error {
			output.Write(b)
			select {
			case prefix <- struct{}{}:
			default:
			}
			return nil
		})
		done <- result{final, err}
	}()
	select {
	case <-prefix:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	conn.CloseNow()
	for {
		srv.nodeConnMu.RLock()
		disconnected := srv.nodeConnections["node-a"] == nil
		srv.nodeConnMu.RUnlock()
		if disconnected {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if err := srv.nodes.UpdateObserved(ctx, "node-a", func(o *domain.Observed, _ *[]domain.Accelerator) { o.LastHeartbeat = time.Now().Add(-3 * time.Second) }); err != nil {
		t.Fatal(err)
	}
	srv.sweepLiveness(ctx, 2*time.Second, 45*time.Second)
	node, err := srv.nodes.GetNode(ctx, "node-a")
	if err != nil || node.Observed.Connectivity != domain.ConnectivitySuspect {
		t.Fatalf("disconnect skipped suspect state: %+v %v", node, err)
	}
	// Let the regular workload reconciliation observe the disconnected agent.
	select {
	case got := <-done:
		t.Fatalf("agent disconnect ended stream: %+v %v", got.row, got.err)
	case <-time.After(250 * time.Millisecond):
	}
	saved, err := mgr.Get(ctx, row.Request.ID)
	if err != nil || saved.Status != domain.WorkloadRunning {
		t.Fatalf("suspect node terminalized stream: %+v %v", saved, err)
	}
	reconnected := register()
	defer reconnected.CloseNow()
	close(finish)
	select {
	case got := <-done:
		if got.err != nil || got.row == nil || got.row.Status != domain.WorkloadSucceeded || got.row.ExecutionAttempts != 1 {
			t.Fatalf("stream after agent restart: %+v %v", got.row, got.err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if strings.Count(output.String(), "answer") != 1 || strings.Count(output.String(), "[DONE]") != 1 {
		t.Fatalf("stream changed across agent restart: %q", output.String())
	}
}
