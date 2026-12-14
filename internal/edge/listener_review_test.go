package edge

import (
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBothListenersPreserveForwardingMetadata(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != "review.example:8083" {
			t.Errorf("%s Host=%q", r.URL.Path, r.Host)
		}
		host, _, err := net.SplitHostPort(r.Header.Get("X-VRAM-Edge-Remote"))
		if err != nil || !net.ParseIP(host).IsLoopback() {
			t.Errorf("remote=%q err=%v", r.Header.Get("X-VRAM-Edge-Remote"), err)
		}
		if r.Header.Get("X-VRAM-Edge-Untrusted") != "" {
			t.Error("client edge header reached core")
		}
		w.Header().Set("X-Observed-Scheme", r.Header.Get(SchemeHeader))
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}, HTTPAllowedHosts: []string{"review.example"}})
	defer p.Close()
	for _, secure := range []bool{false, true} {
		t.Run(fmt.Sprintf("TLS=%t", secure), func(t *testing.T) {
			public := httptest.NewServer(p.HTTPHandler())
			public.Client().Timeout = 20 * time.Second
			scheme := "http"
			if secure {
				public.Close()
				public = httptest.NewTLSServer(p.TLSHandler())
				scheme = "https"
			}
			public.Client().Timeout = 20 * time.Second
			defer public.Close()
			for _, route := range []struct{ method, path, body string }{
				{http.MethodGet, "/ordinary", ""},
				{http.MethodPost, "/v1/chat/completions", `{"stream":false}`},
				{http.MethodPost, "/v1/audio/speech", `{"input":"hello"}`},
			} {
				t.Run(route.path, func(t *testing.T) {
					req, err := http.NewRequest(route.method, public.URL+route.path, strings.NewReader(route.body))
					if err != nil {
						t.Fatal(err)
					}
					req.Host = "review.example:8083"
					req.Header.Set("Connection", "X-VRAM-Edge-Scheme, x-vram-edge-remote")
					req.Header.Set(SchemeHeader, "untrusted")
					req.Header.Set("X-VRAM-Edge-Remote", "203.0.113.1:9999")
					req.Header.Set("X-VRAM-Edge-Untrusted", "untrusted")
					resp, err := public.Client().Do(req)
					if err != nil {
						t.Fatal(err)
					}
					resp.Body.Close()
					if resp.StatusCode != http.StatusNoContent || resp.Header.Get("X-Observed-Scheme") != scheme {
						t.Fatalf("status=%d scheme=%q", resp.StatusCode, resp.Header.Get("X-Observed-Scheme"))
					}
				})
			}
		})
	}
}

func TestHTTPListenerMethodAndHeaderPolicy(t *testing.T) {
	socket := filepath.Join(t.TempDir(), "core.sock")
	core := unixCore(t, socket, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer core.Close()
	p := New(Config{CoreSocketPath: socket, HTTPListenAddr: "127.0.0.1:8083", HTTPAllowedCIDRs: []string{"127.0.0.0/8"}})
	defer p.Close()
	handler := p.HTTPHandler()
	methods := []struct {
		method string
		safe   bool
	}{{http.MethodGet, true}, {http.MethodHead, true}, {http.MethodOptions, true}, {http.MethodPost, false}, {http.MethodPut, false}, {http.MethodPatch, false}, {http.MethodDelete, false}, {http.MethodTrace, false}, {"CUSTOM", false}}
	for _, methodCase := range methods {
		method := methodCase.method
		t.Run(method, func(t *testing.T) {
			for _, policy := range []struct {
				name, path, host, origin, header string
				status                           int
			}{
				{name: "Host always checked", path: "/ordinary", host: "other.example", status: http.StatusForbidden},
				{name: "Origin only on writes", path: "/ordinary", origin: "http://other.example", status: map[bool]int{true: http.StatusNoContent, false: http.StatusForbidden}[methodCase.safe]},
				{name: "session all methods", path: "/auth/session", status: http.StatusUpgradeRequired},
				{name: "empty CSRF header", path: "/ordinary", header: "X-CSRF-Token", status: http.StatusUpgradeRequired},
				{name: "empty Authorization", path: "/ordinary", header: "Authorization", status: http.StatusUpgradeRequired},
				{name: "cloud namespace", path: "/api/v1/admin/cloud-providers/provider/grant", status: map[bool]int{true: http.StatusNoContent, false: http.StatusUpgradeRequired}[methodCase.safe]},
			} {
				t.Run(policy.name, func(t *testing.T) {
					r := httptest.NewRequest(method, "http://127.0.0.1:8083"+policy.path, nil)
					r.RemoteAddr = "127.0.0.1:4000"
					if policy.host != "" {
						r.Host = policy.host
					}
					if policy.origin != "" {
						r.Header.Set("Origin", policy.origin)
					}
					if policy.header != "" {
						r.Header.Set(policy.header, "")
					}
					response := httptest.NewRecorder()
					handler.ServeHTTP(response, r)
					if response.Code != policy.status {
						t.Fatalf("status=%d want=%d body=%s", response.Code, policy.status, response.Body.String())
					}
				})
			}
		})
	}
}
