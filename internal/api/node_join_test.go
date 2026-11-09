package api

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func setupJoinServer(t *testing.T) (*Server, func()) {
	t.Helper()
	srv, _, cancel := testServer(t)
	tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsServer.TLS.Certificates[0].Certificate[0]})
	tlsServer.Close()
	cert := filepath.Join(t.TempDir(), "controller.pem")
	if err := os.WriteFile(cert, certPEM, 0600); err != nil {
		t.Fatal(err)
	}
	srv.cfg.TLSCertFile = cert
	srv.cfg.NodeJoin.PublicBaseURL = "https://nodes.example.net/controller"
	srv.cfg.NodeAssetsDir = t.TempDir()
	srv.cfg.RuntimeTunnelAuthorizedKeysFile = filepath.Join(t.TempDir(), "authorized_keys")
	srv.cfg.RuntimeTunnelSSHHost = "controller.invalid"
	srv.cfg.RuntimeTunnelSSHHostKey = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	srv.commandSecret = []byte(strings.Repeat("s", 32))
	return srv, cancel
}

func joinRequest(t *testing.T, h http.Handler, remote, code, name string) *httptest.ResponseRecorder {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"code": code, "node_name": name, "runtime_tunnel_public_key": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/nodes/join", strings.NewReader(string(body)))
	req.RemoteAddr = remote + ":3210"
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func createJoinCode(t *testing.T, h http.Handler) (string, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/admin/api/node-join-codes", strings.NewReader(`{"expires_in_seconds":60}`))
	req.RemoteAddr = "127.0.0.1:1234"
	req.Header.Set("Authorization", "Bearer admin-token")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusCreated {
		t.Fatalf("create join code: %d %s", rr.Code, rr.Body.String())
	}
	var result struct {
		Code         string `json:"code"`
		InstallerURL string `json:"installer_url"`
		CAPin        string `json:"ca_pin"`
		JoinCommand  string `json:"join_command"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	return result.Code, rr.Body.String()
}

func TestNodeJoinCreateAdminOnlyAndRedeemSingleUse(t *testing.T) {
	srv, cancel := setupJoinServer(t)
	defer cancel()
	for _, token := range []string{"", "alice-token", "node-a-token"} {
		req := httptest.NewRequest(http.MethodPost, "/admin/api/node-join-codes", nil)
		req.RemoteAddr = "127.0.0.1:1234"
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, req)
		if rr.Code != http.StatusUnauthorized && rr.Code != http.StatusForbidden {
			t.Fatalf("non-admin created a join code: token %q returned %d", token, rr.Code)
		}
	}
	code, createResponse := createJoinCode(t, srv.Handler())
	var created map[string]any
	if err := json.Unmarshal([]byte(createResponse), &created); err != nil {
		t.Fatal(err)
	}
	certBytes, _, _ := srv.controllerCertificate()
	block, _ := pem.Decode(certBytes)
	cert, parseErr := x509.ParseCertificate(block.Bytes)
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	spki := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	pin := "sha256//" + base64.StdEncoding.EncodeToString(spki[:])
	command := created["join_command"].(string)
	if created["installer_url"] != "https://nodes.example.net/controller/node/join.sh" || created["ca_pin"] != pin || !strings.Contains(command, "--pinnedpubkey '") || !strings.Contains(command, " -k '") || !strings.Contains(command, "'"+code+"'") {
		t.Fatalf("incomplete or unsafe join command fields: %#v", created)
	}
	joined := joinRequest(t, srv.Handler(), "127.0.0.1", code, "gpu-node-b18")
	if joined.Code != http.StatusCreated {
		t.Fatalf("redeem: %d %s", joined.Code, joined.Body.String())
	}
	var result struct {
		NodeID         string `json:"node_id"`
		NodeToken      string `json:"node_token"`
		ControllerCert string `json:"controller_cert"`
		CertSHA256     string `json:"cert_sha256"`
	}
	if err := json.Unmarshal(joined.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.NodeID != "gpu-node-b18" || len(result.NodeToken) != 64 || result.ControllerCert == "" || result.CertSHA256 == "" {
		t.Fatalf("incomplete join response: %+v", result)
	}
	listReq := httptest.NewRequest(http.MethodGet, "/admin/api/node-join-codes", nil)
	listReq.RemoteAddr = "127.0.0.1:1234"
	listReq.Header.Set("Authorization", "Bearer admin-token")
	listRR := httptest.NewRecorder()
	srv.Handler().ServeHTTP(listRR, listReq)
	var list struct {
		Codes []map[string]any `json:"codes"`
	}
	if err := json.Unmarshal(listRR.Body.Bytes(), &list); err != nil || len(list.Codes) != 1 {
		t.Fatalf("list join codes: %d %s err=%v", listRR.Code, listRR.Body.String(), err)
	}
	row := list.Codes[0]
	if row["created_at"] == nil || row["code_prefix"] == nil || len(row["code_prefix"].(string)) != 3 || row["installer_url"] == nil || row["ca_pin"] == nil || row["join_command"] == nil || row["used_at"] == nil || row["node_id"] != "gpu-node-b18" || row["used"] != true {
		t.Fatalf("join code list omitted required fields: %#v", row)
	}
	var response map[string]any
	if err := json.Unmarshal(joined.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	tunnel := response["runtime_tunnel"].(map[string]any)
	start, end := int(tunnel["port_range_start"].(float64)), int(tunnel["port_range_end"].(float64))
	if start < 9500 || end < start {
		t.Fatalf("invalid allocated tunnel range: %d..%d", start, end)
	}
	keys, err := os.ReadFile(srv.cfg.RuntimeTunnelAuthorizedKeysFile)
	if err != nil || !strings.Contains(string(keys), fmt.Sprintf(`permitlisten="127.0.0.1:%d"`, start)) || !strings.Contains(string(keys), fmt.Sprintf(`permitlisten="127.0.0.1:%d"`, end)) {
		t.Fatalf("authorized key did not bind exact tunnel range: %s err=%v", keys, err)
	}
	if retry := joinRequest(t, srv.Handler(), "127.0.0.1", code, "gpu-node-b19"); retry.Code != http.StatusUnauthorized {
		t.Fatalf("replay accepted: %d %s", retry.Code, retry.Body.String())
	}
}

func TestNodeJoinWithFleetEnrollmentCredential(t *testing.T) {
	srv, cancel := setupJoinServer(t)
	defer cancel()
	srv.cfg.Auth.Credentials = append(srv.cfg.Auth.Credentials, CredentialConfig{ID: "fleet", Token: "fleet-secret", OwnerID: "system", Plane: "enrollment", Scopes: []string{"node:enroll"}})
	srv.buildCredentials()
	fleetJoin := func(token, name string) *httptest.ResponseRecorder {
		body, _ := json.Marshal(map[string]string{"node_name": name, "runtime_tunnel_public_key": "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/nodes/join", strings.NewReader(string(body)))
		req.RemoteAddr = "127.0.0.1:3210"
		req.Header.Set("Authorization", "Bearer "+token)
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, req)
		return rr
	}
	for _, token := range []string{"wrong-secret", "alice-token", "node-a-token"} {
		if rr := fleetJoin(token, "usb-worker-x"); rr.Code != http.StatusUnauthorized && rr.Code != http.StatusForbidden {
			t.Fatalf("non-enrollment bearer %q joined: %d %s", token, rr.Code, rr.Body.String())
		}
	}
	joined := fleetJoin("fleet-secret", "usb-worker-1")
	if joined.Code != http.StatusCreated {
		t.Fatalf("fleet join: %d %s", joined.Code, joined.Body.String())
	}
	var result map[string]any
	if err := json.Unmarshal(joined.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	tunnel, _ := result["runtime_tunnel"].(map[string]any)
	if result["node_id"] != "usb-worker-1" || len(result["node_token"].(string)) != 64 || result["node_command_secret"] == "" || tunnel == nil || tunnel["port_range_start"] == nil {
		t.Fatalf("fleet join returned an incomplete package: %#v", result)
	}
	if keys, err := os.ReadFile(srv.cfg.RuntimeTunnelAuthorizedKeysFile); err != nil || !strings.Contains(string(keys), "permitlisten=") {
		t.Fatalf("fleet join did not authorize the tunnel key: %s err=%v", keys, err)
	}
	if again := fleetJoin("fleet-secret", "usb-worker-1"); again.Code != http.StatusConflict {
		t.Fatalf("second join of the same node: %d %s", again.Code, again.Body.String())
	}
}

func TestNodeJoinExpiredCodeAndCertificateBinding(t *testing.T) {
	srv, cancel := setupJoinServer(t)
	defer cancel()
	_, digest, err := srv.controllerCertificate()
	if err != nil {
		t.Fatal(err)
	}
	if !joinCodeMatchesCertificate("ABCDE"+strings.ToUpper(digest[:5]), digest) || joinCodeMatchesCertificate("ABCDEFFFFF", digest) {
		t.Fatal("certificate binding helper accepted or rejected an unexpected suffix")
	}
	expired := "ABCDE-" + strings.ToUpper(digest[:5])
	canonical := strings.ReplaceAll(strings.ToUpper(expired), "-", "")
	hash := sha256.Sum256([]byte(canonical))
	if err := srv.joinStore.CreateNodeJoinCode(context.Background(), &store.NodeJoinCode{Hash: hex.EncodeToString(hash[:]), CertSHA256: digest, ExpiresAt: time.Now().Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}
	if response := joinRequest(t, srv.Handler(), "127.0.0.2", expired, "expired-node"); response.Code != http.StatusUnauthorized {
		t.Fatalf("expired code accepted: %d %s", response.Code, response.Body.String())
	}
}

func TestJoinCodeChecksumAllowsHexDigitsZeroAndOne(t *testing.T) {
	code := formatJoinCode("ABCDE", "10abc123456")
	if !joinCodeMatchesCertificate(strings.ReplaceAll(code, "-", ""), "10abc123456") {
		t.Fatalf("certificate checksum with 0/1 did not round trip: %q", code)
	}
}

func TestJoinCodeFormatKeepsLegacyAndUsesLongRandomPrefix(t *testing.T) {
	digest := "10abc123456"
	if !joinCodeMatchesCertificate("ABCDE"+strings.ToUpper(digest[:5]), digest) {
		t.Fatal("legacy five-character random code no longer matches")
	}
	formatted := formatJoinCode("ABCDEFGHJKLMN", digest)
	canonical := strings.ReplaceAll(formatted, "-", "")
	if len(canonical) != 18 || !joinCodeMatchesCertificate(canonical, digest) {
		t.Fatalf("new join code format did not retain its thirteen-character random prefix: %q", formatted)
	}
}

func TestNodeJoinLockoutPersistsPerIPAndGlobally(t *testing.T) {
	srv, cancel := setupJoinServer(t)
	defer cancel()
	for i := 0; i < 5; i++ {
		response := joinRequest(t, srv.Handler(), "127.0.0.10", "NOT-A-CODE", "lockout-node")
		if response.Code != http.StatusUnauthorized {
			t.Fatalf("failure %d returned %d: %s", i+1, response.Code, response.Body.String())
		}
	}
	if response := joinRequest(t, srv.Handler(), "127.0.0.10", "NOT-A-CODE", "lockout-node"); response.Code != http.StatusTooManyRequests {
		t.Fatalf("IP was not locked after threshold: %d %s", response.Code, response.Body.String())
	}
	srv, cancel = setupJoinServer(t)
	defer cancel()
	for i := 0; i < 25; i++ {
		response := joinRequest(t, srv.Handler(), fmt.Sprintf("10.2.0.%d", i+1), "BAD", "global-node")
		if response.Code != http.StatusUnauthorized {
			t.Fatalf("global failure %d returned %d: %s", i+1, response.Code, response.Body.String())
		}
	}
	if response := joinRequest(t, srv.Handler(), "10.0.1.1", "BAD", "global-node"); response.Code != http.StatusTooManyRequests {
		t.Fatalf("global lockout missing: %d %s", response.Code, response.Body.String())
	}
}

func TestJoinAssetsRequireNodeSecretAndServeSHA256Manifest(t *testing.T) {
	srv, cancel := setupJoinServer(t)
	defer cancel()
	root := srv.cfg.NodeAssetsDir
	content := []byte("#!/bin/sh\necho node\n")
	if err := os.WriteFile(filepath.Join(root, "node-join.sh"), content, 0600); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256(content)
	manifest := fmt.Sprintf("%s  node-join.sh\n", hex.EncodeToString(hash[:]))
	if err := os.WriteFile(filepath.Join(root, "SHA256SUMS"), []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	secret := "node-join-issued-secret"
	tokenHash := sha256.Sum256([]byte(secret))
	if err := srv.enrollments.CreateNodeEnrollment(context.Background(), &domain.NodeEnrollment{NodeID: "asset-node", NodeName: "Asset node", TokenHash: hex.EncodeToString(tokenHash[:]), Status: "active", CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"SHA256SUMS", "node-join.sh"} {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/nodes/join/assets/"+name, nil)
		if name == "node-join.sh" {
			req.Header.Set("Authorization", "Bearer "+secret)
		}
		rr := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rr, req)
		if name == "SHA256SUMS" && rr.Code != http.StatusUnauthorized {
			t.Fatalf("manifest served without secret: %d", rr.Code)
		}
		if name == "node-join.sh" && (rr.Code != http.StatusOK || rr.Body.String() != string(content)) {
			t.Fatalf("asset: %d %s", rr.Code, rr.Body.String())
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/nodes/join/assets/SHA256SUMS", nil)
	req.Header.Set("Authorization", "Bearer "+secret)
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || rr.Body.String() != manifest || !strings.Contains(rr.Body.String(), hex.EncodeToString(hash[:])) {
		t.Fatalf("manifest: %d %s", rr.Code, rr.Body.String())
	}
	missing := httptest.NewRequest(http.MethodGet, "/api/v1/nodes/join/assets/missing", nil)
	missing.Header.Set("Authorization", "Bearer "+secret)
	missingRR := httptest.NewRecorder()
	srv.Handler().ServeHTTP(missingRR, missing)
	if missingRR.Code != http.StatusNotFound {
		t.Fatalf("missing asset status=%d", missingRR.Code)
	}
}
