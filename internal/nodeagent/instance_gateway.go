package nodeagent

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
)

func (m *instanceManager) instanceEndpoint(id string) string {
	if m.cfg.InstanceGatewayListen == "" || m.cfg.InstanceGatewayPublicEndpoint == "" {
		return ""
	}
	return strings.TrimRight(m.cfg.InstanceGatewayPublicEndpoint, "/") + "/i/" + id
}

// One listener serves every instance through a single fixed reverse SSH tunnel.
func (m *instanceManager) startGateway() error {
	if m.cfg.InstanceGatewayListen == "" {
		return nil
	}
	listener, err := net.Listen("tcp", m.cfg.InstanceGatewayListen)
	if err != nil {
		return fmt.Errorf("instance gateway: %w", err)
	}
	// Do not inherit DefaultTransport's dial, TLS, or response-header timeouts.
	// Client cancellation is the only request deadline; do not compress or buffer SSE.
	transport := &http.Transport{DialContext: (&net.Dialer{}).DialContext, DisableCompression: true}
	m.gatewayTransport = transport
	server := &http.Server{Addr: listener.Addr().String(), Handler: m.gatewayHandler(transport)}
	m.gateway = server
	go func() { _ = server.Serve(listener) }()
	return nil
}

func (m *instanceManager) closeGateway() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gateway != nil {
		_ = m.gateway.Close()
		m.gateway = nil
	}
	if m.gatewayTransport != nil {
		m.gatewayTransport.CloseIdleConnections()
	}
}

func instanceGatewayError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"message": message}})
}

func (m *instanceManager) gatewayHandler(transport http.RoundTripper) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rest, ok := strings.CutPrefix(r.URL.Path, "/i/")
		id, path, found := strings.Cut(rest, "/")
		if !ok || !found || id == "" {
			instanceGatewayError(w, http.StatusNotFound, "instance route not found")
			return
		}
		path = "/" + path
		switch path {
		case "/v1/chat/completions", "/v1/completions", "/v1/embeddings", "/health", "/v1/models", "/slots", "/props", "/metrics":
		default:
			instanceGatewayError(w, http.StatusNotFound, "instance route not found")
			return
		}
		m.mu.Lock()
		entry := m.entries[id]
		state, port := "", 0
		if entry != nil && !entry.Spec.Probe {
			state, port = entry.State, entry.Port
		}
		m.mu.Unlock()
		switch state {
		case "starting":
			instanceGatewayError(w, http.StatusServiceUnavailable, "instance is starting")
			return
		case "ready":
		default:
			instanceGatewayError(w, http.StatusNotFound, "instance not found or stopped")
			return
		}
		target := &url.URL{Scheme: "http", Host: net.JoinHostPort("127.0.0.1", strconv.Itoa(port))}
		proxy := httputil.NewSingleHostReverseProxy(target)
		proxy.Transport = transport
		proxy.FlushInterval = -1 // Flush every write, including non-SSE inference responses.
		proxy.ErrorHandler = func(w http.ResponseWriter, _ *http.Request, _ error) {
			instanceGatewayError(w, http.StatusBadGateway, "instance runtime unavailable")
		}
		request := r.Clone(r.Context())
		request.URL.Path, request.URL.RawPath = path, ""
		request.Host = target.Host
		proxy.ServeHTTP(w, request)
	})
}
