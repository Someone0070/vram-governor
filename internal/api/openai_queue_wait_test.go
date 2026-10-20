package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func TestOpenAIAdmissionUnlimitedWait(t *testing.T) {
	previous := openAIQueueKeepalive
	openAIQueueKeepalive = time.Millisecond
	t.Cleanup(func() { openAIQueueKeepalive = previous })
	for _, maxWait := range []time.Duration{0, -time.Second} {
		t.Run(maxWait.String(), func(t *testing.T) {
			backing := store.NewMemoryStore()
			logger := slog.New(slog.NewTextHandler(io.Discard, nil))
			srv := &Server{workloads: workloads.NewManager(logger, backing, time.Second)}
			row, _, err := backing.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: "waiter"}, Status: domain.WorkloadWaiting})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			keepalive := make(chan struct{}, 1)
			done := make(chan error, 1)
			go func() {
				admitted, err := srv.waitForOpenAIAdmission(ctx, row.Request.ID, maxWait, func(*domain.Workload) {
					select {
					case keepalive <- struct{}{}:
					default:
					}
				})
				if err == nil && admitted.Status != domain.WorkloadRunning {
					err = errors.New("unexpected admission status")
				}
				done <- err
			}()
			select {
			case err := <-done:
				t.Fatalf("unlimited wait ended before admission: %v", err)
			case <-keepalive:
			case <-ctx.Done():
				t.Fatal("queued request did not receive a keepalive")
			}
			select {
			case err := <-done:
				t.Fatalf("unlimited wait ended while queued: %v", err)
			default:
			}
			row.Status = domain.WorkloadRunning
			if _, err := backing.UpdateWorkload(ctx, row); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("wait did not end after admission")
			}
		})
	}
}

func TestOpenAIQueuedRequestLifetime(t *testing.T) {
	for _, tc := range []struct{ name, path, body, queue, wait, action string }{
		{"chat admission", "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"waiter"}],"governor":{"context_tokens":256,"max_wait_seconds":0}}`, "wait", "", "admit"},
		{"completion admission", "/v1/completions", `{"model":"m","prompt":"waiter","governor":{"context_tokens":256}}`, "wait", "", "admit"},
		{"embedding admission", "/v1/embeddings", `{"model":"m","input":"waiter","governor":{"context_tokens":256}}`, "wait", "", "admit"},
		{"disconnect", "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"waiter"}],"governor":{"context_tokens":256}}`, "wait", "", "disconnect"},
		{"positive timeout", "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"waiter"}],"governor":{"context_tokens":256}}`, "wait", "1", "timeout"},
		{"credential fail fast", "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"waiter"}],"governor":{"context_tokens":256}}`, "fail_fast", "", "reject"},
		{"request fail fast", "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"waiter"}],"governor":{"context_tokens":256,"queue_policy":"fail_fast"}}`, "wait", "", "reject"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			started := make(chan struct{}, 2)
			credential := CredentialConfig{ID: "client", Token: "client-token", OwnerID: "owner", Plane: "api", Scopes: []string{"inference:submit"}, Adapters: []string{"llamacpp"}, EgressPolicy: "local_only", DefaultQueuePolicy: tc.queue}
			manager, gateway := newOpenAIBlockerGateway(t, credential, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				started <- struct{}{}
				<-release
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"x","choices":[],"data":[]}`)
			}))
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			type result struct {
				response *http.Response
				err      error
			}
			post := func(ctx context.Context, path, body, wait string) <-chan result {
				done := make(chan result, 1)
				go func() {
					req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gateway.URL+path, strings.NewReader(body))
					req.Header.Set("Authorization", "Bearer client-token")
					req.Header.Set("Content-Type", "application/json")
					if wait != "" {
						req.Header.Set("X-VRAM-Max-Wait-Seconds", wait)
					}
					response, err := gateway.Client().Do(req)
					done <- result{response, err}
				}()
				return done
			}
			holder := post(ctx, "/v1/chat/completions", `{"model":"m","messages":[{"role":"user","content":"holder"}],"governor":{"context_tokens":256}}`, "")
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("holder did not reach backend")
			}
			waiterCtx, disconnect := context.WithCancel(ctx)
			defer disconnect()
			waiter := post(waiterCtx, tc.path, tc.body, tc.wait)
			var queued *domain.Workload
			for queued == nil {
				rows, err := manager.List(ctx)
				if err != nil {
					t.Fatal(err)
				}
				for _, row := range rows {
					if strings.Contains(string(row.Request.Payload), "waiter") {
						queued = row
						break
					}
				}
				if queued == nil {
					select {
					case <-ctx.Done():
						t.Fatal("waiter was not submitted")
					case <-time.After(10 * time.Millisecond):
					}
				}
			}
			if tc.action != "reject" {
				if queued.Status != domain.WorkloadWaiting && queued.Status != domain.WorkloadQueued {
					t.Fatalf("request was not queued: %s", queued.Status)
				}
				select {
				case got := <-waiter:
					if got.response != nil {
						got.response.Body.Close()
					}
					t.Fatalf("request ended while queued: %+v", got)
				case <-time.After(250 * time.Millisecond):
				}
			}
			switch tc.action {
			case "admit":
				unblock()
			case "disconnect":
				disconnect()
			}
			var got result
			select {
			case got = <-waiter:
			case <-ctx.Done():
				t.Fatal("waiter did not finish")
			}
			if tc.action == "disconnect" {
				if got.response != nil {
					got.response.Body.Close()
				}
				if !errors.Is(got.err, context.Canceled) {
					t.Fatalf("disconnect error: %v", got.err)
				}
			} else {
				if got.err != nil {
					t.Fatal(got.err)
				}
				defer got.response.Body.Close()
				expected := http.StatusOK
				if tc.action != "admit" {
					expected = http.StatusTooManyRequests
				}
				if got.response.StatusCode != expected {
					raw, _ := io.ReadAll(got.response.Body)
					t.Fatalf("status=%d want %d: %s", got.response.StatusCode, expected, raw)
				}
				if tc.action != "admit" && got.response.Header.Get("Retry-After") == "" {
					t.Fatal("busy response missing Retry-After")
				}
			}
			if tc.action == "disconnect" || tc.action == "timeout" {
				for {
					row, err := manager.Get(ctx, queued.Request.ID)
					if err != nil {
						t.Fatal(err)
					}
					if tc.action == "disconnect" && row.HeldUntil != nil && row.Status != domain.WorkloadCancelled {
						break
					}
					if tc.action == "timeout" && row.Status == domain.WorkloadCancelled {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatalf("queued workload did not reach expected held/cancelled state: %s", row.Status)
					case <-time.After(10 * time.Millisecond):
					}
				}
			}
			unblock()
			select {
			case got := <-holder:
				if got.response != nil {
					got.response.Body.Close()
				}
			case <-ctx.Done():
				t.Fatal("holder did not finish")
			}
		})
	}
}
