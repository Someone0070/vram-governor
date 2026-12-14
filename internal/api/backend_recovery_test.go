package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/workloads"
)

// A real closed TCP connection exercises both synchronous stream startup and
// asynchronous non-stream transport errors through the attached HTTP client.
func TestOpenAIBackendFailureBeforeDeliveryKeepsClient(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		for _, failure := range []string{"reset", "empty-stream", "502", "503", "504"} {
			t.Run(fmt.Sprintf("stream=%t/%s", streaming, failure), func(t *testing.T) {
				var healthy atomic.Bool
				var posts atomic.Int32
				attempted := make(chan struct{}, 1)
				const answer = "full recovered answer"
				backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet {
						if !healthy.Load() {
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
						_, _ = io.WriteString(w, `{"data":[{"id":"m"}]}`)
						return
					}
					posts.Add(1)
					if !healthy.Load() {
						select {
						case attempted <- struct{}{}:
						default:
						}
						switch failure {
						case "reset":
							conn, _, err := w.(http.Hijacker).Hijack()
							if err == nil {
								if tcp, ok := conn.(*net.TCPConn); ok {
									_ = tcp.SetLinger(0)
								}
								_ = conn.Close()
							}
						case "empty-stream":
							w.Header().Set("Content-Type", "text/event-stream")
							w.WriteHeader(http.StatusOK)
						default:
							var status int
							_, _ = fmt.Sscan(failure, &status)
							w.WriteHeader(status)
						}
						return
					}
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\ndata: [DONE]\n\n", answer)
				}))
				defer backend.Close()
				srv, manager, stop := testServer(t)
				defer stop()
				manager.RegisterAdapter(workloads.NewHTTPAdapter("llamacpp", "llama", backend.Client()))
				target := workloads.Target{ID: "router", Adapter: "llamacpp", Endpoint: backend.URL, Models: []string{"m"}, ResidentModels: []string{"m"}, Slots: 1, Enabled: true}
				manager.RegisterTarget(target)
				gateway := httptest.NewServer(srv.Handler())
				defer gateway.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				done := make(chan error, 1)
				keepalive := make(chan struct{}, 1)
				go func() {
					req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader(fmt.Sprintf(`{"model":"m","messages":[{"role":"user","content":"hi"}],"stream":%t,"governor":{"queue_policy":"wait"}}`, streaming)))
					req.Header.Set("Authorization", "Bearer alice-token")
					req.Header.Set("Content-Type", "application/json")
					response, err := gateway.Client().Do(req)
					if err != nil {
						done <- err
						return
					}
					defer response.Body.Close()
					var body []byte
					if streaming {
						reader := bufio.NewReader(response.Body)
						for {
							line, readErr := reader.ReadBytes('\n')
							body = append(body, line...)
							if strings.HasPrefix(string(line), ": waiting for context") {
								select {
								case keepalive <- struct{}{}:
								default:
								}
							}
							if readErr == io.EOF {
								break
							}
							if readErr != nil {
								err = readErr
								break
							}
						}
					} else {
						body, err = io.ReadAll(response.Body)
					}
					if err == nil && (response.StatusCode != http.StatusOK || !strings.Contains(string(body), answer) || strings.Contains(string(body), "\"error\"")) {
						err = fmt.Errorf("response %d: %s", response.StatusCode, body)
					}
					if err == nil && !streaming && !json.Valid(body) {
						err = fmt.Errorf("invalid JSON: %s", body)
					}
					done <- err
				}()
				select {
				case <-attempted:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				// Wait for the durable requeue and ensure the attached HTTP request did
				// not receive the backend error while recovery probes are failing.
				if streaming {
					select {
					case <-keepalive:
					case err := <-done:
						t.Fatalf("client returned before recovery: %v", err)
					case <-ctx.Done():
						t.Fatal("no waiting SSE keepalive")
					}
				} else {
					select {
					case err := <-done:
						t.Fatalf("client returned before recovery: %v", err)
					case <-time.After(1100 * time.Millisecond):
					}
				}
				if posts.Load() != 1 {
					t.Fatalf("unhealthy target kept receiving work: %d requests", posts.Load())
				}
				healthy.Store(true)
				// Successful discovery wakes admission; the periodic cheap probe is also
				// exercised by recovery without an advertisement in the reset case.
				if failure != "reset" {
					manager.RegisterTarget(target)
				}
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if posts.Load() != 2 {
					t.Fatalf("requests=%d, want failed attempt and full retry", posts.Load())
				}
			})
		}
	}
}
