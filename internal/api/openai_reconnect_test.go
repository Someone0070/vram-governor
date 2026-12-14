package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func TestOpenAIModelReconnectWait(t *testing.T) {
	for _, action := range []string{"advertise", "without model", "offline timeout", "disconnect", "wait bound"} {
		t.Run(action, func(t *testing.T) {
			backing := store.NewMemoryStore()
			_, err := backing.UpsertNode(context.Background(), &domain.Node{ID: "returning", Observed: domain.Observed{LastHeartbeat: time.Now()}})
			if err != nil {
				t.Fatal(err)
			}
			cfg := &Config{}
			cfg.Liveness.LostAfterSeconds = 30
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			srv := NewServer(cfg, logger, backing, nil, nil)
			t.Cleanup(srv.Close)
			srv.SetWorkloadManager(workloads.NewManager(logger, backing, time.Second))
			if !srv.openAIModelReconnectPending(context.Background(), Principal{}, "typo") {
				t.Fatal("stored node did not allow reconnect wait")
			}
			previous := openAIQueueKeepalive
			openAIQueueKeepalive = time.Millisecond
			defer func() { openAIQueueKeepalive = previous }()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			waiting := make(chan struct{}, 1)
			done := make(chan error, 1)
			finished := make(chan struct{})
			bound := time.Duration(0)
			if action == "wait bound" {
				bound = time.Millisecond
			}
			go func() {
				defer close(finished)
				done <- srv.waitForOpenAIModel(ctx, Principal{Adapters: map[string]struct{}{"llamacpp": {}}}, "returning-model", bound, func(*domain.Workload) {
					select {
					case waiting <- struct{}{}:
					default:
					}
				})
			}()
			defer func() { cancel(); <-finished }()
			if action == "wait bound" {
				select {
				case err := <-done:
					if err == nil || errors.Is(err, errOpenAIModelNotFound) {
						t.Fatalf("want queue timeout: %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("wait bound did not finish")
				}
				return
			}
			select {
			case <-waiting:
			case err := <-done:
				t.Fatalf("wait ended before keepalive: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("no keepalive")
			}
			switch action {
			case "advertise":
				srv.workloads.RegisterTarget(workloads.Target{ID: "route", NodeID: "returning", Adapter: "llamacpp", Models: []string{"returning-model"}, Enabled: true})
			case "without model":
				if err := srv.applyAdapterPlans("returning", nil, &domain.Node{ID: "returning"}); err != nil {
					t.Fatal(err)
				}
			case "offline timeout":
				srv.nodeConnMu.Lock()
				srv.modelReconnectDeadlines["returning"] = time.Now().Add(-time.Second)
				srv.nodeConnMu.Unlock()
			case "disconnect":
				cancel()
			}
			select {
			case err := <-done:
				switch action {
				case "advertise":
					if err != nil {
						t.Fatal(err)
					}
				case "without model", "offline timeout":
					if !errors.Is(err, errOpenAIModelNotFound) {
						t.Fatalf("want model_not_found: %v", err)
					}
				case "disconnect":
					if !errors.Is(err, context.Canceled) {
						t.Fatalf("want cancellation: %v", err)
					}
				}
			case <-time.After(5 * time.Second):
				t.Fatal("wait did not finish")
			}
		})
	}
}

type reconnectRecorder struct {
	*httptest.ResponseRecorder
	flushed chan struct{}
}

func (w *reconnectRecorder) Flush() {
	w.ResponseRecorder.Flush()
	select {
	case w.flushed <- struct{}{}:
	default:
	}
}

func TestOpenAIReconnectHTTP(t *testing.T) {
	for _, action := range []string{"advertise", "disconnect", "without model"} {
		t.Run(action, func(t *testing.T) {
			backing := store.NewMemoryStore()
			if _, err := backing.UpsertNode(context.Background(), &domain.Node{ID: "node", Observed: domain.Observed{LastHeartbeat: time.Now()}}); err != nil {
				t.Fatal(err)
			}
			cfg := &Config{}
			cfg.Liveness.LostAfterSeconds = 30
			cfg.Auth.Credentials = []CredentialConfig{{ID: "client", Token: "token", OwnerID: "owner", Plane: "api", Scopes: []string{"inference:submit"}, Adapters: []string{"llamacpp"}, DefaultQueuePolicy: "wait"}}
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			srv := NewServer(cfg, logger, backing, nil, nil)
			defer srv.Close()
			manager := workloads.NewManager(logger, backing, time.Second)
			manager.RegisterAdapter(workloads.NewHTTPAdapter("llamacpp", "llama", nil))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			manager.Start(ctx)
			defer func() { cancel(); manager.Close() }()
			srv.SetWorkloadManager(manager)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: [DONE]\n\n")
			}))
			defer upstream.Close()
			previous := openAIQueueKeepalive
			openAIQueueKeepalive = time.Millisecond
			defer func() { openAIQueueKeepalive = previous }()
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"returning-model","messages":[{"role":"user","content":"hi"}],"stream":true,"governor":{"context_tokens":256}}`)).WithContext(ctx)
			req.Header.Set("Authorization", "Bearer token")
			writer := &reconnectRecorder{httptest.NewRecorder(), make(chan struct{}, 1)}
			done := make(chan struct{})
			go func() { defer close(done); srv.Handler().ServeHTTP(writer, req) }()
			defer func() { cancel(); <-done }()
			select {
			case <-writer.flushed:
			case <-done:
				t.Fatalf("request ended before reconnect: %s", writer.Body)
			case <-time.After(5 * time.Second):
				t.Fatal("missing queue keepalive")
			}
			switch action {
			case "advertise":
				manager.RegisterTarget(workloads.Target{ID: "node-route", NodeID: "node", Adapter: "llamacpp", Endpoint: upstream.URL, Models: []string{"returning-model"}, ContextLimit: 4096, Slots: 1, Enabled: true, CapacityVerified: true})
			case "disconnect":
				cancel()
			case "without model":
				if err := srv.applyAdapterPlans("node", nil, &domain.Node{ID: "node"}); err != nil {
					t.Fatal(err)
				}
			}
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				cancel()
				<-done
				t.Fatal("request did not finish")
			}
			if writer.Code != http.StatusOK || !strings.Contains(writer.Body.String(), ": queued") {
				t.Fatalf("missing SSE keepalive: %d %s", writer.Code, writer.Body)
			}
			if action == "advertise" && !strings.Contains(writer.Body.String(), "[DONE]") {
				t.Fatalf("request did not reach returning model: %s", writer.Body)
			}
			if action == "without model" && !strings.Contains(writer.Body.String(), "model_not_found") {
				t.Fatalf("missing model error: %s", writer.Body)
			}
			rows, err := manager.List(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if action != "advertise" && len(rows) != 0 {
				t.Fatalf("discovery wait left workloads: %d", len(rows))
			}
		})
	}
}

func TestOpenAIReconnectUsesHeartbeatDeadline(t *testing.T) {
	backing := store.NewMemoryStore()
	cfg := &Config{}
	cfg.Liveness.LostAfterSeconds = 15
	for _, id := range []string{"expired", "pending", "restarting"} {
		heartbeat := time.Now()
		connectivity := domain.ConnectivityConnected
		if id != "pending" {
			heartbeat = heartbeat.Add(-time.Minute)
		}
		if id == "expired" {
			connectivity = domain.ConnectivityLost
		}
		if _, err := backing.UpsertNode(context.Background(), &domain.Node{ID: id, Observed: domain.Observed{Connectivity: connectivity, LastHeartbeat: heartbeat}}); err != nil {
			t.Fatal(err)
		}
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := NewServer(cfg, logger, backing, nil, nil)
	defer srv.Close()
	srv.SetWorkloadManager(workloads.NewManager(logger, backing, time.Second))
	if !srv.openAIModelReconnectPending(context.Background(), Principal{}, "typo") {
		t.Fatal("fresh heartbeat did not allow reconnection")
	}
	if err := srv.applyAdapterPlans("pending", nil, &domain.Node{ID: "pending"}); err != nil {
		t.Fatal(err)
	}
	if !srv.openAIModelReconnectPending(context.Background(), Principal{}, "typo") {
		t.Fatal("previously connected node did not get a startup window")
	}
	if err := srv.applyAdapterPlans("restarting", nil, &domain.Node{ID: "restarting"}); err != nil {
		t.Fatal(err)
	}
	if srv.openAIModelReconnectPending(context.Background(), Principal{}, "typo") {
		t.Fatal("expired heartbeat kept discovery open")
	}
	err := srv.waitForOpenAIModel(context.Background(), Principal{}, "typo", time.Second, nil)
	if !errors.Is(err, errOpenAIModelNotFound) {
		t.Fatalf("want model_not_found: %v", err)
	}
}

func TestOpenAIRecentlyAdvertisedModelMayReconnect(t *testing.T) {
	backing := store.NewMemoryStore()
	cfg := &Config{}
	cfg.Liveness.LostAfterSeconds = 15
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := NewServer(cfg, logger, backing, nil, nil)
	defer srv.Close()
	manager := workloads.NewManager(logger, backing, time.Second)
	srv.SetWorkloadManager(manager)
	if _, err := backing.UpsertNode(context.Background(), &domain.Node{ID: "node", Observed: domain.Observed{LastHeartbeat: time.Now()}}); err != nil {
		t.Fatal(err)
	}
	manager.RegisterTarget(workloads.Target{ID: "node-route", NodeID: "node", Adapter: "llamacpp", Models: []string{"returning-model"}, Enabled: true, Quarantined: true})
	principal := Principal{Adapters: map[string]struct{}{"llamacpp": {}}}
	pending := func(p Principal, model string) bool {
		return srv.openAIModelReconnectPending(context.Background(), p, model)
	}
	if srv.openAIModelExists(principal, "returning-model") {
		t.Fatal("quarantined route counted as available")
	}
	if !pending(principal, "returning-model") {
		t.Fatal("recent disconnected route was forgotten")
	}
	if pending(principal, "typo") || pending(Principal{}, "returning-model") {
		t.Fatal("model history crossed model or adapter boundaries")
	}
	connection := &nodeConnection{}
	connection.registered.Store(true)
	srv.nodeConnMu.Lock()
	srv.nodeConnections["node"] = connection
	srv.nodeConnMu.Unlock()
	if pending(principal, "returning-model") {
		t.Fatal("connected node remained pending")
	}
	srv.nodeConnMu.Lock()
	delete(srv.nodeConnections, "node")
	srv.nodeConnMu.Unlock()
	if err := backing.UpdateObserved(context.Background(), "node", func(o *domain.Observed, _ *[]domain.Accelerator) { o.LastHeartbeat = time.Now().Add(-time.Minute) }); err != nil {
		t.Fatal(err)
	}
	if pending(principal, "returning-model") {
		t.Fatal("expired disconnected route remained pending")
	}
	if err := backing.UpdateObserved(context.Background(), "node", func(o *domain.Observed, _ *[]domain.Accelerator) { o.LastHeartbeat = time.Now() }); err != nil {
		t.Fatal(err)
	}
	if err := srv.applyAdapterPlans("node", nil, &domain.Node{ID: "node"}); err != nil {
		t.Fatal(err)
	}
	if pending(principal, "returning-model") {
		t.Fatal("authoritative omission kept the model pending")
	}
}
