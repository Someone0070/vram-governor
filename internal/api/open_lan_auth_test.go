package api

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func openLANRequest(method, path, remote string, body *bytes.Reader) *http.Request {
	var request *http.Request
	if body == nil {
		request = httptest.NewRequest(method, path, nil)
	} else {
		request = httptest.NewRequest(method, path, body)
	}
	request.RemoteAddr = remote
	return request
}

func TestOpenLANAPIPrincipalAndExplicitTokenPrecedence(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	srv.cfg.Auth.OpenLANAPI = true
	handler := srv.Handler()

	local := openLANRequest(http.MethodGet, "/auth/whoami", "127.0.0.1:4321", nil)
	principal, ok := srv.authenticate(local)
	if !ok || principal.ID != "lan" || principal.OwnerID != "lan" || principal.Plane != "admin" {
		t.Fatalf("unexpected LAN principal: ok=%t principal=%+v", ok, principal)
	}
	if principal.ConcurrencyLimit != 0 || principal.BudgetCents != 0 || principal.MaxPriority != 100 || principal.DefaultPriority != 0 || principal.EgressPolicy != "cloud_allowed" || principal.MaxIncidentSeverity != "S4" {
		t.Fatalf("LAN principal limits are not unrestricted interactive defaults: %+v", principal)
	}
	for _, scope := range []string{"workloads:submit", "artifacts:write", "inference:submit", "comfy:read", "admin"} {
		if !hasScope(principal, scope) || !planeAllowsScope(principal, scope) {
			t.Fatalf("LAN principal lacks scope %q", scope)
		}
	}
	for _, adapter := range []string{"llamacpp", "comfy", "speech", "openrouter", "future-adapter"} {
		if !allowsAdapter(principal, adapter) {
			t.Fatalf("LAN principal lacks adapter %q", adapter)
		}
	}

	who := httptest.NewRecorder()
	handler.ServeHTTP(who, local)
	if who.Code != http.StatusOK || !strings.Contains(who.Body.String(), `"id":"lan"`) || !strings.Contains(who.Body.String(), `"owner_id":"lan"`) {
		t.Fatalf("LAN identity response=%d %s", who.Code, who.Body.String())
	}

	for _, path := range []string{"/auth/whoami", "/v1/models", "/admin/api/overview"} {
		request := openLANRequest(http.MethodGet, path, "203.0.113.9:4321", nil)
		request.Header.Set("X-Forwarded-For", "127.0.0.1")
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusUnauthorized {
			t.Fatalf("non-private tokenless request %s status=%d body=%s", path, response.Code, response.Body.String())
		}
	}

	invalid := openLANRequest(http.MethodGet, "/v1/models", "127.0.0.1:4321", nil)
	invalid.Header.Set("Authorization", "Bearer definitely-invalid")
	invalidResponse := httptest.NewRecorder()
	handler.ServeHTTP(invalidResponse, invalid)
	if invalidResponse.Code != http.StatusUnauthorized {
		t.Fatalf("invalid explicit token fell through to LAN auth: %d %s", invalidResponse.Code, invalidResponse.Body.String())
	}

	explicit := openLANRequest(http.MethodGet, "/auth/whoami", "127.0.0.1:4321", nil)
	explicit.Header.Set("Authorization", "Bearer alice-token")
	explicitPrincipal, ok := srv.authenticate(explicit)
	if !ok || explicitPrincipal.ID != "alice" || explicitPrincipal.ConcurrencyLimit != 2 || explicitPrincipal.MaxPriority != 10 || explicitPrincipal.EgressPolicy != "local_only" {
		t.Fatalf("explicit credential was replaced or widened: ok=%t principal=%+v", ok, explicitPrincipal)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, explicit)
	if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"id":"alice"`) {
		t.Fatalf("explicit credential identity changed: %d %s", response.Code, response.Body.String())
	}

	nonAdmin := openLANRequest(http.MethodGet, "/admin/api/overview", "127.0.0.1:4321", nil)
	nonAdmin.Header.Set("Authorization", "Bearer alice-token")
	nonAdminResponse := httptest.NewRecorder()
	handler.ServeHTTP(nonAdminResponse, nonAdmin)
	if nonAdminResponse.Code != http.StatusForbidden {
		t.Fatalf("explicit scoped token gained LAN admin access: %d %s", nonAdminResponse.Code, nonAdminResponse.Body.String())
	}

	for _, path := range []string{"/api/v1/nodes/enroll", "/nodes/node-a/engines"} {
		request := openLANRequest(http.MethodPost, path, "127.0.0.1:4321", bytes.NewReader([]byte(`{}`)))
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusUnauthorized {
			t.Fatalf("LAN principal entered node-agent endpoint %s: %d %s", path, response.Code, response.Body.String())
		}
	}
}

func TestOpenLANAPICoversPublicAdminMultipartAndUIWebSocket(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	srv.cfg.Auth.OpenLANAPI = true
	handler := srv.Handler()

	for _, path := range []string{"/v1/models", "/api/v1/capabilities", "/api/v1/workloads", "/admin/api/overview"} {
		request := openLANRequest(http.MethodGet, path, "127.0.0.1:4321", nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("tokenless LAN route %s status=%d body=%s", path, response.Code, response.Body.String())
		}
	}

	for _, check := range []struct {
		path        string
		contentType string
		body        string
	}{
		{path: "/v1/chat/completions", contentType: "application/json", body: `{}`},
		{path: "/v1/audio/speech", contentType: "application/json", body: `{}`},
		{path: "/v1/audio/transcriptions", contentType: "multipart/form-data; boundary=missing", body: ""},
	} {
		request := openLANRequest(http.MethodPost, check.path, "127.0.0.1:4321", bytes.NewReader([]byte(check.body)))
		request.Header.Set("Content-Type", check.contentType)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code == http.StatusUnauthorized || response.Code == http.StatusForbidden {
			t.Fatalf("tokenless LAN route %s failed authentication: %d %s", check.path, response.Code, response.Body.String())
		}
	}

	var upload bytes.Buffer
	writer := multipart.NewWriter(&upload)
	part, err := writer.CreateFormFile("file", "lan.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = part.Write([]byte("tokenless LAN artifact")); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	uploadRequest := openLANRequest(http.MethodPost, "/api/v1/artifacts", "127.0.0.1:4321", bytes.NewReader(upload.Bytes()))
	uploadRequest.Header.Set("Content-Type", writer.FormDataContentType())
	uploadResponse := httptest.NewRecorder()
	handler.ServeHTTP(uploadResponse, uploadRequest)
	if uploadResponse.Code != http.StatusCreated {
		t.Fatalf("tokenless multipart upload status=%d body=%s", uploadResponse.Code, uploadResponse.Body.String())
	}
	var artifact struct {
		ID      string `json:"artifact_id"`
		OwnerID string `json:"owner_id"`
	}
	if err := json.Unmarshal(uploadResponse.Body.Bytes(), &artifact); err != nil || artifact.ID == "" || artifact.OwnerID != "lan" {
		t.Fatalf("unexpected LAN artifact response: err=%v body=%s", err, uploadResponse.Body.String())
	}
	download := openLANRequest(http.MethodGet, "/api/v1/artifacts/"+artifact.ID+"/content", "127.0.0.1:4321", nil)
	downloadResponse := httptest.NewRecorder()
	handler.ServeHTTP(downloadResponse, download)
	if downloadResponse.Code != http.StatusOK || downloadResponse.Body.String() != "tokenless LAN artifact" {
		t.Fatalf("tokenless artifact download status=%d body=%q", downloadResponse.Code, downloadResponse.Body.String())
	}

	httpServer := httptest.NewServer(handler)
	defer httpServer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	connection, response, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/ws", nil)
	if err != nil {
		if response != nil {
			t.Fatalf("tokenless UI websocket status=%d err=%v", response.StatusCode, err)
		}
		t.Fatal(err)
	}
	defer connection.CloseNow()
	var message map[string]any
	if err := wsjson.Read(ctx, connection, &message); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(message)
	if !strings.Contains(string(encoded), "queue_remaining") {
		t.Fatalf("unexpected tokenless UI websocket message: %s", encoded)
	}
}

func TestOpenLANAPIBlankBrowserSessionUsesLANPrincipal(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	srv.cfg.Auth.OpenLANAPI = true

	var adminCookie *http.Cookie
	for _, kind := range []string{"ui", "admin"} {
		request := openLANRequest(http.MethodPost, "/auth/session", "127.0.0.1:4321", bytes.NewReader([]byte(`{"kind":"`+kind+`"}`)))
		request.Header.Set("Content-Type", "application/json")
		response := httptest.NewRecorder()
		srv.Handler().ServeHTTP(response, request)
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), `"id":"lan"`) || len(response.Result().Cookies()) != 1 {
			t.Fatalf("blank %s session status=%d body=%s cookies=%v", kind, response.Code, response.Body.String(), response.Result().Cookies())
		}
		if kind == "admin" {
			adminCookie = response.Result().Cookies()[0]
		}
	}

	public := openLANRequest(http.MethodGet, "/admin/api/overview", "203.0.113.9:4321", nil)
	public.AddCookie(adminCookie)
	publicResponse := httptest.NewRecorder()
	srv.Handler().ServeHTTP(publicResponse, public)
	if publicResponse.Code != http.StatusUnauthorized {
		t.Fatalf("LAN browser session escaped its admitted network: %d %s", publicResponse.Code, publicResponse.Body.String())
	}

	localSession := openLANRequest(http.MethodPost, "/auth/session", "127.0.0.1:4321", bytes.NewReader([]byte(`{"kind":"admin"}`)))
	localSession.Header.Set("Content-Type", "application/json")
	localSessionResponse := httptest.NewRecorder()
	srv.Handler().ServeHTTP(localSessionResponse, localSession)
	srv.cfg.Auth.OpenLANAPI = false
	disabled := openLANRequest(http.MethodGet, "/admin/api/overview", "127.0.0.1:4321", nil)
	disabled.AddCookie(localSessionResponse.Result().Cookies()[0])
	disabledResponse := httptest.NewRecorder()
	srv.Handler().ServeHTTP(disabledResponse, disabled)
	if disabledResponse.Code != http.StatusUnauthorized {
		t.Fatalf("LAN browser session survived feature disable: %d %s", disabledResponse.Code, disabledResponse.Body.String())
	}
	srv.cfg.Auth.OpenLANAPI = true

	invalid := openLANRequest(http.MethodPost, "/auth/session", "127.0.0.1:4321", bytes.NewReader([]byte(`{"kind":"admin","token":"bad"}`)))
	invalid.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	srv.Handler().ServeHTTP(response, invalid)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("invalid session token fell through to LAN auth: %d %s", response.Code, response.Body.String())
	}
}

func TestOpenLANAPITrustsOnlyEdgePrivateSocketRemote(t *testing.T) {
	srv, _, stop := testServer(t)
	defer stop()
	srv.cfg.Auth.OpenLANAPI = true
	srv.cfg.Auth.AdminPrivateCIDRs = []string{"10.0.0.0/8"}
	srv.adminNets = srv.adminNets[:0]
	_, block, err := net.ParseCIDR("10.0.0.0/8")
	if err != nil {
		t.Fatal(err)
	}
	srv.adminNets = append(srv.adminNets, block)

	trusted := httptest.NewRequest(http.MethodGet, "/auth/whoami", nil)
	trusted.Header.Set("X-VRAM-Edge-Remote", "10.20.30.40:5000")
	trusted.Header.Set("X-Forwarded-For", "203.0.113.7")
	trustedResponse := httptest.NewRecorder()
	srv.SocketHandler().ServeHTTP(trustedResponse, trusted)
	if trustedResponse.Code != http.StatusOK || !strings.Contains(trustedResponse.Body.String(), `"id":"lan"`) {
		t.Fatalf("trusted edge remote was not admitted: %d %s", trustedResponse.Code, trustedResponse.Body.String())
	}

	spoofed := httptest.NewRequest(http.MethodGet, "/auth/whoami", nil)
	spoofed.RemoteAddr = "203.0.113.8:5000"
	spoofed.Header.Set("X-VRAM-Edge-Remote", "10.20.30.40:5000")
	spoofed.Header.Set("X-Forwarded-For", "10.20.30.40")
	spoofedResponse := httptest.NewRecorder()
	srv.Handler().ServeHTTP(spoofedResponse, spoofed)
	if spoofedResponse.Code != http.StatusUnauthorized {
		t.Fatalf("public handler trusted spoofed proxy headers: %d %s", spoofedResponse.Code, spoofedResponse.Body.String())
	}

	forwardedOnly := httptest.NewRequest(http.MethodGet, "/auth/whoami", nil)
	forwardedOnly.Header.Set("X-VRAM-Edge-Remote", "203.0.113.8:5000")
	forwardedOnly.Header.Set("X-Forwarded-For", "10.20.30.40")
	forwardedResponse := httptest.NewRecorder()
	srv.SocketHandler().ServeHTTP(forwardedResponse, forwardedOnly)
	if forwardedResponse.Code != http.StatusUnauthorized {
		t.Fatalf("trusted socket used X-Forwarded-For: %d %s", forwardedResponse.Code, forwardedResponse.Body.String())
	}
}
