package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

type admissionReadOutageStore struct {
	*store.MemoryStore
	failID atomic.Pointer[string]
}

func (s *admissionReadOutageStore) GetWorkload(ctx context.Context, id string) (*domain.Workload, error) {
	fail := s.failID.Load()
	if fail != nil && *fail == id {
		var pcs [32]uintptr
		n := runtime.Callers(2, pcs[:])
		frames := runtime.CallersFrames(pcs[:n])
		for {
			frame, more := frames.Next()
			if strings.Contains(frame.Function, "waitForOpenAIAdmission") && s.failID.CompareAndSwap(fail, nil) {
				return nil, errors.New("injected pool exhaustion")
			}
			if !more {
				break
			}
		}
	}

	return s.MemoryStore.GetWorkload(ctx, id)
}

func TestOpenAIAdmissionStoreFailureDoesNotCancel(t *testing.T) {
	for _, edge := range []bool{false, true} {
		name := "HTTP"
		if edge {
			name = "edge"
		}
		t.Run(name, func(t *testing.T) {
			backing := &admissionReadOutageStore{MemoryStore: store.NewMemoryStore()}
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			manager := workloads.NewManager(logger, backing, time.Hour)
			defer manager.Close()
			manager.RegisterAdapter(workloads.NewHTTPAdapter("llamacpp", "llama", nil))
			manager.RegisterTarget(workloads.Target{ID: "one-slot", Adapter: "llamacpp", Models: []string{"m"}, ContextLimit: 4096, Slots: 1, Active: 1, CapacityVerified: true, Enabled: true})
			cfg := &Config{}
			cfg.Auth.Credentials = []CredentialConfig{{ID: "client", Token: "client-token", OwnerID: "owner", Plane: "api", Scopes: []string{"inference:submit", "workloads:read"}, Adapters: []string{"llamacpp"}, DefaultQueuePolicy: "wait"}}
			srv := NewServer(cfg, logger, backing, nil, nil)
			srv.SetWorkloadManager(manager)
			defer srv.Close()
			handler := srv.Handler()
			if edge {
				handler = srv.SocketHandler()
			}
			gateway := httptest.NewServer(handler)
			defer gateway.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			done := make(chan int, 1)
			go func() {
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader("{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"waiter\"}],\"governor\":{\"context_tokens\":256}}"))
				req.Header.Set("Authorization", "Bearer client-token")
				req.Header.Set("Content-Type", "application/json")
				if edge {
					req.Header.Set("X-VRAM-Edge-Request", "edge-waiter")
				}
				resp, err := gateway.Client().Do(req)
				if err != nil {
					done <- 0
					return
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				done <- resp.StatusCode
			}()
			var row *domain.Workload
			for row == nil {
				rows, _ := backing.ListWorkloads(ctx)
				for _, candidate := range rows {
					if candidate.Status == domain.WorkloadWaiting || candidate.Status == domain.WorkloadQueued {
						row = candidate
						break
					}
				}
				select {
				case <-ctx.Done():
					t.Fatal("request never queued")
				default:
				}
				if row == nil {
					time.Sleep(time.Millisecond)
				}
			}
			id := row.Request.ID
			backing.failID.Store(&id)
			select {
			case status := <-done:
				if status != http.StatusServiceUnavailable {
					t.Fatalf("status=%d", status)
				}
			case <-ctx.Done():
				t.Fatal("store error did not reach HTTP handler")
			}
			row, err := backing.GetWorkload(ctx, id)
			if err != nil || row.CancellationOwner != "" || row.FinishedAt != nil || (row.Status != domain.WorkloadQueued && row.Status != domain.WorkloadWaiting) {
				t.Fatalf("store failure cancelled queued work: %+v %v", row, err)
			}
		})
	}
}

func TestWorkloadListExcludesCancellationClaims(t *testing.T) {
	backing := store.NewMemoryStore()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := workloads.NewManager(logger, backing, time.Hour)
	defer manager.Close()
	cfg := &Config{}
	cfg.Auth.Credentials = []CredentialConfig{{ID: "reader", Token: "reader-token", OwnerID: "home", Plane: "ui", Scopes: []string{"workloads:read"}}}
	srv := NewServer(cfg, logger, backing, nil, nil)
	srv.SetWorkloadManager(manager)
	defer srv.Close()
	for _, id := range []string{"visible", "claimed"} {
		owner := ""
		if id == "claimed" {
			owner = "home"
		}
		if _, _, err := backing.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: id, OwnerID: "home"}, Status: domain.WorkloadWaiting, CancellationOwner: owner}); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/workloads", nil)
	req.Header.Set("Authorization", "Bearer reader-token")
	response := httptest.NewRecorder()
	srv.Handler().ServeHTTP(response, req)
	if response.Code != http.StatusOK || strings.Contains(response.Body.String(), "claimed") || !strings.Contains(response.Body.String(), "visible") {
		t.Fatalf("queue list=%d %s", response.Code, response.Body.String())
	}
}
