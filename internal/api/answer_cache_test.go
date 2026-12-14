package api

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestAnswerCacheTTLByteLRUAndIsolation(t *testing.T) {
	now := time.Now()
	c := answerCache{now: func() time.Time { return now }}
	c.put("a", []byte("123"), time.Hour, 8)
	c.put("b", []byte("456"), time.Hour, 8)
	if _, ok := c.get("a"); !ok {
		t.Fatal("cache miss")
	}
	c.put("c", []byte("789"), time.Hour, 8)
	if _, ok := c.get("b"); ok {
		t.Fatal("LRU not evicted")
	}
	now = now.Add(time.Hour)
	if _, ok := c.get("a"); ok {
		t.Fatal("TTL boundary served stale answer")
	}
	c.put("large", []byte("123456789"), time.Hour, 8)
	if _, ok := c.get("large"); ok {
		t.Fatal("oversize entry stored")
	}
	if c.bytes > 8 {
		t.Fatal("byte limit exceeded")
	}
}
func TestAnswerKeyDeterminismOptOutAndPrincipal(t *testing.T) {
	for _, body := range []string{
		`{"model":"m","temperature":0.5}`, `{"model":"m"}`,
		`{"model":"m","seed":-1}`, `{"model":"m","seed":4294967295}`,
		`{"model":"m","temperature":0,"governor":{"cache":false}}`,
	} {
		if answerKey("p", "path", []byte(body)) != "" {
			t.Fatalf("ineligible: %s", body)
		}
	}
	raw := []byte(`{"model":"m","temperature":0,"prompt":"é"}`)
	key := answerKey("p", "path", raw)
	if key == "" || key == answerKey("other", "path", raw) || key == answerKey("p", "other", raw) {
		t.Fatal("cache key scope")
	}
	if answerKey("p", "path", []byte(`{"seed":42,"model":"m","temperature":0.8}`)) == "" {
		t.Fatal("seed not eligible")
	}
}
func TestDuplicateAnswerCacheAvoidsBackend(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			var calls atomic.Int64
			credential := CredentialConfig{ID: "client", Token: "client-token", OwnerID: "owner", Plane: "api", Scopes: []string{"inference:submit"}, Adapters: []string{"llamacpp"}, EgressPolicy: "local_only"}
			manager, gateway := newOpenAIBlockerGateway(t, credential, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				fmt.Fprint(w, "data: {\"id\":\"answer\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n")
				fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":1,\"prompt_tokens_details\":{\"cached_tokens\":60}}}\n\ndata: [DONE]\n\n")
			}))
			post := func(extra string) string {
				body := fmt.Sprintf(`{"model":"m","messages":[{"role":"system","content":"instructions"},{"role":"user","content":"data"}],"temperature":0,"stream":%t%s}`, stream, extra)
				req, _ := http.NewRequest(http.MethodPost, gateway.URL+"/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("Authorization", "Bearer client-token")
				response, err := gateway.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				raw, _ := io.ReadAll(response.Body)
				if response.StatusCode != 200 {
					t.Fatalf("status %d: %s", response.StatusCode, raw)
				}
				return string(raw)
			}
			first := post("")
			second := post("")
			if first != second || calls.Load() != 1 {
				t.Fatalf("duplicate used GPU: calls=%d first=%s second=%s", calls.Load(), first, second)
			}
			if manager.CacheMetrics(time.Now(), time.Hour)["m"].DuplicateHits != 1 {
				t.Fatal("duplicate hit not counted")
			}
			post(`,"governor":{"cache":false}`)
			if calls.Load() != 2 {
				t.Fatal("opt-out did not execute")
			}
		})
	}
}

func TestFleetExposesDuplicateCacheMetrics(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	srv.workloads.RecordDuplicateCacheHit("m")
	request := httptest.NewRequest(http.MethodGet, "/v1/admin/fleet?window=6h", nil)
	request.RemoteAddr = "127.0.0.1:1234"
	request.Header.Set("Authorization", "Bearer admin-token")
	response := httptest.NewRecorder()
	srv.Handler().ServeHTTP(response, request)
	if response.Code != 200 || !strings.Contains(response.Body.String(), "\"duplicate_cache_hits\":1") {
		t.Fatalf("fleet metrics: %d %s", response.Code, response.Body.String())
	}
}
