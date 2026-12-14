package edge

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func unixCore(t *testing.T, socket string, handler http.Handler) *httptest.Server {
	t.Helper()
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewUnstartedServer(handler)
	s.Listener.Close()
	s.Listener = listener
	s.Start()
	return s
}

func TestCoreDownFiveSecondsHoldsNewRequest(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	public.Client().Timeout = 20 * time.Second
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	result := make(chan string, 1)
	started := time.Now()
	go func() {
		req, _ := http.NewRequestWithContext(ctx, "POST", public.URL+"/v1/chat/completions", strings.NewReader(`{"stream":false,"model":"test"}`))
		req.Header.Set("Authorization", "Bearer test-only-placeholder")
		req.Header.Set(RequestHeader, "untrusted-id")
		resp, err := public.Client().Do(req)
		if err != nil {
			result <- err.Error()
			return
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		result <- fmt.Sprint(resp.StatusCode, ":", string(raw))
	}()
	select {
	case got := <-result:
		t.Fatalf("answered during downtime: %s", got)
	case <-time.After(5 * time.Second):
	}
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-only-placeholder" {
			t.Error("Authorization changed")
		}
		if id := r.Header.Get(RequestHeader); len(id) != 32 || id == "untrusted-id" {
			t.Errorf("edge identity=%q", id)
		}
		io.WriteString(w, "held and served")
	}))
	defer core.Close()
	select {
	case got := <-result:
		if got != "200:held and served" {
			t.Fatal(got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if time.Since(started) < 5*time.Second {
		t.Fatal("did not hold for downtime")
	}
}

func TestHTTPAndTLSListenersShareProxyAndScheme(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	entered := make(chan struct{})
	release := make(chan struct{})
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/chat/completions" {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("X-Core-Edge-Scheme", r.Header.Get(SchemeHeader))
		io.WriteString(w, "served")
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, MaxHeldRequests: 1, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	plain := httptest.NewServer(p.HTTPHandler())
	plain.Client().Timeout = 20 * time.Second
	defer plain.Close()
	tls := httptest.NewTLSServer(p.TLSHandler())
	tls.Client().Timeout = 20 * time.Second
	defer tls.Close()

	done := make(chan error, 1)
	go func() {
		resp, err := tls.Client().Post(tls.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":false}`))
		if err != nil {
			done <- err
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 200 || string(body) != "served" || resp.Header.Get("X-Core-Edge-Scheme") != "https" {
			done <- fmt.Errorf("TLS response status=%d body=%q scheme=%q", resp.StatusCode, body, resp.Header.Get("X-Core-Edge-Scheme"))
			return
		}
		done <- nil
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("TLS request did not reach shared core")
	}
	resp, err := plain.Client().Post(plain.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":false}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("HTTP listener did not share held-request limit: status=%d", resp.StatusCode)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	resp, err = plain.Client().Get(plain.URL + "/plain")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || string(body) != "served" || resp.Header.Get("X-Core-Edge-Scheme") != "http" {
		t.Fatalf("HTTP response status=%d body=%q scheme=%q", resp.StatusCode, body, resp.Header.Get("X-Core-Edge-Scheme"))
	}
}

func TestHTTPListenerRejectsOutsideCIDRAndCrossOrigin(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	called := false
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		io.WriteString(w, "ok")
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"192.168.1.0/24"}})
	defer p.Close()

	request := func(remote, origin, host string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8083/api", strings.NewReader("body"))
		r.RemoteAddr = remote
		r.Host = host
		if origin != "" {
			r.Header.Set("Origin", origin)
		}
		w := httptest.NewRecorder()
		p.HTTPHandler().ServeHTTP(w, r)
		return w
	}
	if got := request("203.0.113.8:4000", "", "127.0.0.1:8083").Code; got != http.StatusForbidden {
		t.Fatalf("outside CIDR status=%d", got)
	}
	if got := request("192.168.1.20:4000", "http://attacker.example", "127.0.0.1:8083").Code; got != http.StatusForbidden {
		t.Fatalf("cross-origin status=%d", got)
	}
	if got := request("192.168.1.20:4000", "", "attacker.example").Code; got != http.StatusForbidden {
		t.Fatalf("rebinding Host status=%d", got)
	}
	rebindingGet := httptest.NewRequest(http.MethodGet, "http://attacker.example/admin/api/node-join-codes", nil)
	rebindingGet.RemoteAddr = "192.168.1.20:4000"
	rebindingGet.Host = "attacker.example"
	rebindingGetResponse := httptest.NewRecorder()
	p.HTTPHandler().ServeHTTP(rebindingGetResponse, rebindingGet)
	if rebindingGetResponse.Code != http.StatusForbidden {
		t.Fatalf("rebinding Host GET status=%d", rebindingGetResponse.Code)
	}
	upgrade := httptest.NewRequest(http.MethodGet, "http://attacker.example/ws", nil)
	upgrade.RemoteAddr = "192.168.1.20:4000"
	upgrade.Host = "attacker.example"
	upgrade.Header.Set("Connection", "Upgrade")
	upgrade.Header.Set("Upgrade", "websocket")
	upgrade.Header.Set("Sec-WebSocket-Version", "13")
	upgrade.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	upgradeResponse := httptest.NewRecorder()
	p.HTTPHandler().ServeHTTP(upgradeResponse, upgrade)
	if upgradeResponse.Code != http.StatusForbidden {
		t.Fatalf("rebinding Host websocket upgrade status=%d", upgradeResponse.Code)
	}
	get := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8083/api", nil)
	get.RemoteAddr = "192.168.1.20:4000"
	get.Host = "127.0.0.1:8083"
	getResponse := httptest.NewRecorder()
	p.HTTPHandler().ServeHTTP(getResponse, get)
	if getResponse.Code != http.StatusOK {
		t.Fatalf("same-IP Host GET status=%d", getResponse.Code)
	}
	w := request("192.168.1.20:4000", "", "127.0.0.1:8083")
	if w.Code != http.StatusOK {
		t.Fatalf("request without Origin status=%d", w.Code)
	}
	if !called {
		t.Fatal("request without Origin was rejected before proxy")
	}
}

func TestHTTPListenerAllowsEncodedWorkflowAndModelPaths(t *testing.T) {
	socket := filepath.Join(os.TempDir(), fmt.Sprintf("vg-encoded-%x.sock", time.Now().UnixNano()))
	t.Cleanup(func() { _ = os.Remove(socket) })
	forwarded := make(chan string, 8)
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded <- r.Method + " " + r.URL.RequestURI()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	public := httptest.NewServer(p.HTTPHandler())
	defer public.Close()
	public.Client().Timeout = 3 * time.Second

	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/comfy/api/userdata/workflows%2Fmy.json"},
		{http.MethodPost, "/comfy/api/userdata/workflows%2Fmy.json?overwrite=true"},
		{http.MethodGet, "/v1/models/Qwen%2FQwen2.5-7B"},
		{http.MethodGet, "/api/v1/workflows/comfy%2Fflux"},
		{http.MethodGet, "/v1/models/Qwen2%2E5-7B-Instruct"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, public.URL+tc.path, nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := public.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				t.Fatalf("status=%d; wanted forwarded request", resp.StatusCode)
			}
			select {
			case got := <-forwarded:
				if got != tc.method+" "+tc.path {
					t.Fatalf("core received %q; wanted %q", got, tc.method+" "+tc.path)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("request did not reach core")
			}
		})
	}
}

func TestHTTPListenerRejectsEncodedProtectedPathVariants(t *testing.T) {
	socket := filepath.Join(os.TempDir(), fmt.Sprintf("vg-protected-%x.sock", time.Now().UnixNano()))
	t.Cleanup(func() { _ = os.Remove(socket) })
	coreCalls := make(chan struct{}, 1)
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		coreCalls <- struct{}{}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	public := httptest.NewServer(p.HTTPHandler())
	defer public.Close()
	public.Client().Timeout = 3 * time.Second

	for _, path := range []string{
		"/api/v1/admin/cloud-providers/a%2Fb/test",
		"/api/v1/admin/cloud-providers/a%2Eb/test",
		"/admin/api/node-join-codes/a%2Fb/revoke",
	} {
		t.Run(path, func(t *testing.T) {
			resp, err := public.Client().Get(public.URL + path)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusUpgradeRequired {
				t.Fatalf("status=%d; wanted 426", resp.StatusCode)
			}
			select {
			case <-coreCalls:
				t.Fatal("protected path reached core")
			default:
			}
		})
	}
}

func TestHTTPListenerRejectsCredentials(t *testing.T) {
	p := New(Config{HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	for _, tc := range []struct {
		name            string
		method          string
		path            string
		auth            string
		csrf            string
		emptyAuthHeader bool
	}{
		{name: "authorization", method: http.MethodGet, path: "/api/v1/health", auth: "Bearer secret"},
		{name: "empty authorization header", method: http.MethodGet, path: "/api/v1/health", emptyAuthHeader: true},
		{name: "CSRF token", method: http.MethodPost, path: "/admin/api/clients", csrf: "csrf-secret"},
		{name: "session exchange", method: http.MethodPost, path: "/auth/session"},
		{name: "session endpoint all methods", method: http.MethodGet, path: "/auth/session"},
		{name: "node join", method: http.MethodPost, path: "/api/v1/nodes/join"},
		{name: "node enrollment", method: http.MethodPost, path: "/api/v1/nodes/enroll"},
		{name: "join code creation", method: http.MethodPost, path: "/admin/api/node-join-codes"},
		{name: "join code listing", method: http.MethodGet, path: "/admin/api/node-join-codes/"},
		{name: "join code revocation", method: http.MethodPost, path: "/admin/api/node-join-codes/hash/revoke"},
		{name: "provider update", method: http.MethodPut, path: "/api/v1/admin/cloud-providers/provider"},
		{name: "provider test", method: http.MethodPost, path: "/api/v1/admin/cloud-providers/provider/test"},
		{name: "provider catalog", method: http.MethodPost, path: "/api/v1/admin/cloud-providers/provider/catalog"},
		{name: "provider namespace POST", method: http.MethodPost, path: "/api/v1/admin/cloud-providers"},
		{name: "provider namespace DELETE", method: http.MethodDelete, path: "/api/v1/admin/cloud-providers/provider"},
		{name: "normalized node join", method: http.MethodPost, path: "//API//v1/./nodes/../nodes/join/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, "http://127.0.0.1:8083"+tc.path, nil)
			r.RemoteAddr = "127.0.0.1:4000"
			r.Host = "127.0.0.1:8083"
			if tc.auth != "" {
				r.Header.Set("Authorization", tc.auth)
			}
			if tc.csrf != "" {
				r.Header.Set("X-CSRF-Token", tc.csrf)
			}
			if tc.emptyAuthHeader {
				r.Header[http.CanonicalHeaderKey("Authorization")] = []string{""}
			}
			w := httptest.NewRecorder()
			p.HTTPHandler().ServeHTTP(w, r)
			if w.Code != http.StatusUpgradeRequired || !strings.Contains(w.Body.String(), "use HTTPS") {
				t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
			}
		})
	}
	for _, name := range []string{"vg_ui_session", "vg_admin_session"} {
		t.Run("session cookie "+name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:8083/api/v1/health", nil)
			r.RemoteAddr = "127.0.0.1:4000"
			r.Host = "127.0.0.1:8083"
			r.AddCookie(&http.Cookie{Name: name, Value: "session-secret"})
			w := httptest.NewRecorder()
			p.HTTPHandler().ServeHTTP(w, r)
			if w.Code != http.StatusUpgradeRequired {
				t.Fatalf("status=%d body=%q", w.Code, w.Body.String())
			}
		})
	}
}

func TestHTTPListenerAllowsJobAndOpenAIRequests(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	public := httptest.NewServer(p.HTTPHandler())
	public.Client().Timeout = 20 * time.Second
	defer public.Close()
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/api/v1/workloads", `{}`},
		{http.MethodPost, "/api/v1/workloads/batch", `{}`},
		{http.MethodPost, "/api/v1/workloads/preview", `{}`},
		{http.MethodGet, "/api/v1/workloads/job-1", ""},
		{http.MethodGet, "/api/v1/workloads", ""},
		{http.MethodGet, "/api/v1/workloads/job-1/artifacts", ""},
		{http.MethodGet, "/api/v1/artifacts/job-1", ""},
		{http.MethodGet, "/api/v1/artifacts/job-1/content", ""},
		{http.MethodGet, "/api/v1/batches/batch-1", ""},
		{http.MethodGet, "/v1/models", ""},
		{http.MethodPost, "/v1/chat/completions", `{"stream":false}`},
		{http.MethodPost, "/v1/completions", `{"stream":false}`},
		{http.MethodPost, "/v1/responses", `{"stream":false}`},
		{http.MethodPost, "/v1/embeddings", `{}`},
		{http.MethodPost, "/v1/images/generations", `{}`},
		{http.MethodPost, "/v1/audio/speech", `{}`},
		{http.MethodPost, "/v1/audio/transcriptions", `{}`},
		{http.MethodPost, "/v1/audio/translations", `{}`},
		{http.MethodPost, "/v1/ocr", `{}`},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			req, err := http.NewRequest(tc.method, public.URL+tc.path, strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := public.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusNoContent {
				t.Fatalf("status=%d", resp.StatusCode)
			}
		})
	}
}

func TestReverseProxyPreservesClientHostForAllForwardingPaths(t *testing.T) {
	dir, err := os.MkdirTemp("", "edge-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Host; got != "images.example:8083" {
			t.Errorf("%s core Host=%q", r.URL.Path, got)
		}
		if r.URL.Path == "/v1/images/generations" {
			fmt.Fprintf(w, "%s://%s/api/v1/artifacts/image/content", r.Header.Get(SchemeHeader), r.Host)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}, HTTPAllowedHosts: []string{"images.example"}})
	defer p.Close()
	public := httptest.NewServer(p.HTTPHandler())
	public.Client().Timeout = 20 * time.Second
	defer public.Close()
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodGet, "/plain", ""},
		{http.MethodPost, "/v1/chat/completions", `{"stream":false}`},
		{http.MethodPost, "/v1/audio/speech", `{"input":"hello"}`},
	} {
		req, err := http.NewRequest(tc.method, public.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Host = "images.example:8083"
		resp, err := public.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("%s status=%d", tc.path, resp.StatusCode)
		}
	}
	req, _ := http.NewRequest(http.MethodPost, public.URL+"/v1/images/generations", strings.NewReader(`{"response_format":"url"}`))
	req.Host = "images.example:8083"
	resp, err := public.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if got, want := string(body), "http://images.example:8083/api/v1/artifacts/image/content"; got != want {
		t.Fatalf("image URL=%q want %q", got, want)
	}
}

func TestSameOriginWebsocketPassesThroughWithoutOriginBypass(t *testing.T) {
	dir, err := os.MkdirTemp("", "edge-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("accept same-origin websocket: %v", err)
			return
		}
		defer c.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		kind, data, err := c.Read(ctx)
		if err == nil {
			_ = c.Write(ctx, kind, data)
		}
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	public := httptest.NewServer(p.HTTPHandler())
	public.Client().Timeout = 20 * time.Second
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(public.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if err := c.Write(ctx, websocket.MessageText, []byte("same origin")); err != nil {
		t.Fatal(err)
	}
	_, got, err := c.Read(ctx)
	if err != nil || string(got) != "same origin" {
		t.Fatalf("echo=%q err=%v", got, err)
	}
}

func TestWebsocketOriginChecksOnBothListeners(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		<-r.Context().Done()
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	for _, tc := range []struct {
		name    string
		handler http.Handler
	}{
		{name: "plain HTTP", handler: p.HTTPHandler()},
		{name: "TLS", handler: p.TLSHandler()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			public := httptest.NewServer(tc.handler)
			public.Client().Timeout = 20 * time.Second
			defer public.Close()
			wsURL := "ws" + strings.TrimPrefix(public.URL, "http") + "/ws"
			host := strings.TrimPrefix(public.URL, "http://")
			for _, originCase := range []struct {
				name       string
				origin     string
				wantStatus int
			}{
				{name: "matching origin", origin: "http://" + host, wantStatus: http.StatusSwitchingProtocols},
				{name: "mismatched origin", origin: "http://attacker.example", wantStatus: http.StatusForbidden},
			} {
				t.Run(originCase.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
					defer cancel()
					headers := http.Header{"Origin": []string{originCase.origin}}
					c, response, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{HTTPHeader: headers})
					if err != nil {
						if response == nil || response.StatusCode != originCase.wantStatus {
							t.Fatalf("dial error=%v response=%v", err, response)
						}
						return
					}
					defer c.CloseNow()
					if originCase.wantStatus != http.StatusSwitchingProtocols {
						t.Fatalf("mismatched origin upgraded with status=%d", response.StatusCode)
					}
					if response.StatusCode != http.StatusSwitchingProtocols {
						t.Fatalf("status=%d", response.StatusCode)
					}
				})
			}
		})
	}
}

func TestHTTPTrustedHeadersSurviveConnectionTokensOnAllForwardingPaths(t *testing.T) {
	dir, err := os.MkdirTemp("", "edge-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	socket := filepath.Join(dir, "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get(SchemeHeader); got != "http" {
			t.Errorf("%s scheme=%q", r.URL.Path, got)
		}
		if got := r.Header.Get("X-VRAM-Edge-Remote"); got == "" || got == "198.51.100.9:4444" {
			t.Errorf("%s remote=%q", r.URL.Path, got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	server := httptest.NewServer(p.HTTPHandler())
	server.Client().Timeout = 20 * time.Second
	defer server.Close()
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodGet, "/plain", ""},
		{http.MethodPost, "/v1/chat/completions", `{"stream":false}`},
		{http.MethodPost, "/v1/audio/speech", `{"input":"hello"}`},
	} {
		req, err := http.NewRequest(tc.method, server.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Connection", "X-VRAM-Edge-Scheme, X-VRAM-Edge-Remote")
		req.Header.Set(SchemeHeader, "spoofed")
		req.Header.Set("X-VRAM-Edge-Remote", "198.51.100.9:4444")
		resp, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("%s status=%d", tc.path, resp.StatusCode)
		}
	}
}

func TestHTTPListenerStreamsSSE(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"lan\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	plain := httptest.NewServer(p.HTTPHandler())
	plain.Client().Timeout = 20 * time.Second
	defer plain.Close()
	resp, err := plain.Client().Post(plain.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"stream":true}`))
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "lan") || !strings.Contains(string(body), "[DONE]") {
		t.Fatalf("stream status=%d body=%q", resp.StatusCode, body)
	}
}

func TestDrainingCoreReplaysIdenticalBody(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	calls := 0
	id := ""
	const body = `{"stream":true,"model":"test","messages":[{"role":"user","content":"hello"}]}`
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		raw, _ := io.ReadAll(r.Body)
		if string(raw) != body {
			t.Error("body changed")
		}
		if calls == 1 {
			id = r.Header.Get(RequestHeader)
			w.Header().Set(DrainingHeader, "1")
			w.WriteHeader(503)
			return
		}
		if r.Header.Get(RequestHeader) != id {
			t.Error("edge ID changed")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	public.Client().Timeout = 20 * time.Second
	defer public.Close()
	resp, err := public.Client().Post(public.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(raw), "ok") || calls != 2 {
		t.Fatalf("response=%s calls=%d", raw, calls)
	}
}

func TestGenericWebsocketPassesThrough(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-only-placeholder" {
			t.Error("Authorization changed")
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer c.CloseNow()
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		kind, b, err := c.Read(ctx)
		if err == nil {
			_ = c.Write(ctx, kind, b)
		}
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	public.Client().Timeout = 20 * time.Second
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h := http.Header{}
	h.Set("Authorization", "Bearer test-only-placeholder")
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(public.URL, "http")+"/ws", &websocket.DialOptions{HTTPHeader: h})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if err = c.Write(ctx, websocket.MessageText, []byte("node heartbeat")); err != nil {
		t.Fatal(err)
	}
	_, b, err := c.Read(ctx)
	if err != nil || string(b) != "node heartbeat" {
		t.Fatalf("echo=%s err=%v", b, err)
	}
}

func TestCopySSETracksOnlyCompleteWrittenEvents(t *testing.T) {
	var events []json.RawMessage
	w := httptest.NewRecorder()
	done, err := copySSE(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"a\"}}]}\n\ndata: {\"partial\":"), w, &events)
	if err != nil || done || len(events) != 1 || strings.Contains(w.Body.String(), "partial") {
		t.Fatalf("done=%t err=%v events=%d raw=%q", done, err, len(events), w.Body.String())
	}
}

func TestStreamingHoldSendsKeepalive(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "missing.sock")
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	public := httptest.NewServer(p)
	public.Client().Timeout = 20 * time.Second
	defer public.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 13*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", public.URL+"/v1/chat/completions", strings.NewReader(`{"stream":true,"model":"test"}`))
	started := time.Now()
	resp, err := public.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || line != ": core restarting\n" || time.Since(started) < 9*time.Second {
		t.Fatalf("keepalive=%q elapsed=%s error=%v", line, time.Since(started), err)
	}
}

func TestNonInferencePostIsNotReplayedAfterCoreAcceptedIt(t *testing.T) {
	if neverSent(&net.OpError{Op: "read", Err: io.ErrUnexpectedEOF}) || !neverSent(&net.OpError{Op: "dial", Err: io.EOF}) {
		t.Fatal("dial classification")
	}
	if replayable(http.MethodPost) || !replayable(http.MethodGet) {
		t.Fatal("method classification")
	}
}

func TestTokenlessForwarding(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	wantScheme := ""
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Errorf("edge invented Authorization: %q", r.Header.Get("Authorization"))
		}
		remote := r.Header.Get("X-VRAM-Edge-Remote")
		if remote == "198.51.100.9:4444" {
			t.Fatal("edge forwarded caller-spoofed remote identity")
		}
		host, _, err := net.SplitHostPort(remote)
		if err != nil || !net.ParseIP(host).IsLoopback() {
			t.Errorf("edge remote=%q err=%v", remote, err)
		}
		if got := r.Header.Get(SchemeHeader); got != wantScheme {
			t.Errorf("edge scheme=%q want %q", got, wantScheme)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	listeners := []struct {
		name    string
		handler http.Handler
		server  *httptest.Server
		scheme  string
	}{
		{name: "http", handler: p.HTTPHandler(), scheme: "http"},
		{name: "https", handler: p.TLSHandler(), scheme: "https"},
	}
	for i := range listeners {
		listeners[i].server = httptest.NewServer(listeners[i].handler)
		listeners[i].server.Client().Timeout = 10 * time.Second
		defer listeners[i].server.Close()
	}
	for _, listener := range listeners {
		t.Run(listener.name, func(t *testing.T) {
			wantScheme = listener.scheme
			request, err := http.NewRequest(http.MethodGet, listener.server.URL+"/auth/whoami", nil)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("X-VRAM-Edge-Remote", "198.51.100.9:4444")
			request.Header.Set(SchemeHeader, "https-spoofed")
			request.Header.Set("X-Forwarded-For", "198.51.100.9")
			response, err := listener.server.Client().Do(request)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if response.StatusCode != http.StatusNoContent {
				t.Fatalf("status=%d", response.StatusCode)
			}
		})
	}
}

func TestMultipartJobReattachesWithSameIdentity(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	var mu sync.Mutex
	calls := 0
	var id string
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls++
		call := calls
		mu.Unlock()
		got, _ := io.ReadAll(r.Body)
		if !strings.Contains(r.Header.Get("Content-Type"), "multipart/form-data; boundary=") || !strings.Contains(string(got), `name="file"`) || !strings.Contains(string(got), `filename="clip.wav"`) {
			t.Error("multipart body missing")
		}
		if call == 1 {
			mu.Lock()
			id = r.Header.Get(RequestHeader)
			mu.Unlock()
			w.Header().Set(DrainingHeader, "true")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		mu.Lock()
		firstID := id
		mu.Unlock()
		if r.Header.Get(RequestHeader) != firstID || firstID == "" {
			t.Errorf("edge id changed: first=%q second=%q", firstID, r.Header.Get(RequestHeader))
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"text":"ok"}`)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket})
	defer p.Close()
	pub := httptest.NewServer(p)
	pub.Client().Timeout = 20 * time.Second
	defer pub.Close()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, _ := mw.CreateFormFile("file", "clip.wav")
	_, _ = part.Write([]byte("audio bytes"))
	_ = mw.Close()
	req, _ := http.NewRequest(http.MethodPost, pub.URL+"/v1/audio/transcriptions", bytes.NewReader(body.Bytes()))
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("Authorization", "Bearer test")
	resp, err := pub.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	got, _ := io.ReadAll(resp.Body)
	mu.Lock()
	gotCalls := calls
	mu.Unlock()
	if resp.StatusCode != 200 || !strings.Contains(string(got), "ok") || gotCalls != 2 {
		t.Fatalf("status=%d body=%s calls=%d", resp.StatusCode, got, gotCalls)
	}
}

func TestSynchronousJobRejectsOversizedBody(t *testing.T) {
	p := New(Config{CoreSocketPath: filepath.Join(t.TempDir(), "missing.sock")})
	defer p.Close()
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/v1/audio/transcriptions", nil)
	r.ContentLength = (256 << 20) + 1
	p.ServeHTTP(w, r)
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestSynchronousJobPreservesListenerScheme(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get(SchemeHeader); got != "http" {
			t.Errorf("scheme=%q want http", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	server := httptest.NewServer(p.HTTPHandler())
	server.Client().Timeout = 20 * time.Second
	defer server.Close()
	resp, err := server.Client().Post(server.URL+"/v1/audio/speech", "application/json", strings.NewReader(`{"input":"hello"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status=%d", resp.StatusCode)
	}
}
