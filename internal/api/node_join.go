package api

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

const joinAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

func (s *Server) handleJoinAsset(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "" || strings.Contains(name, "..") || filepath.IsAbs(name) || strings.ContainsAny(name, "\\\x00") {
		http.NotFound(w, r)
		return
	}
	_, token, ok := strings.Cut(r.Header.Get("Authorization"), "Bearer ")
	if !ok || token == "" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	h := sha256.Sum256([]byte(token))
	enrollment, err := s.enrollments.GetNodeEnrollmentByHash(r.Context(), hex.EncodeToString(h[:]))
	if err != nil || enrollment.Status != "active" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	root := s.cfg.NodeAssetsDir
	if root == "" {
		root = "/var/lib/vram-governor/node-assets/current"
	}
	path := filepath.Join(root, filepath.FromSlash(name))
	rootAbs, _ := filepath.Abs(root)
	pathAbs, _ := filepath.Abs(path)
	if !strings.HasPrefix(pathAbs, rootAbs+string(os.PathSeparator)) {
		http.NotFound(w, r)
		return
	}
	b, err := os.ReadFile(path)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	if name == "node-agent.yaml" {
		portRange, rangeErr := s.joinStore.AllocateNodeRuntimeTunnelRange(r.Context(), enrollment.NodeID)
		if rangeErr != nil {
			http.Error(w, "runtime tunnel range unavailable", http.StatusServiceUnavailable)
			return
		}
		b = []byte(fmt.Sprintf("controller_url: %q\ncontroller_ca_file: %q\ntoken_env: %q\ncommand_signing_secret_env: %q\nnode_id: %q\nnode_name: %q\nruntime_tunnel:\n  unit: %q\n  port_range_start: %d\n  port_range_end: %d\n", controllerWebSocketURL(s.cfg.NodeJoin.PublicBaseURL), "/etc/vram-governor/controller-ca.pem", "VRAM_NODE_TOKEN", "VRAM_NODE_COMMAND_SECRET", enrollment.NodeID, enrollment.NodeName, "/etc/systemd/system/vram-governor-runtime-tunnel.service", portRange.Start, portRange.End))
	}
	w.Header().Set("Cache-Control", "no-store")
	if strings.HasSuffix(name, ".sh") {
		w.Header().Set("Content-Type", "text/x-shellscript")
	} else if strings.HasSuffix(name, ".service") {
		w.Header().Set("Content-Type", "text/plain")
	}
	_, _ = w.Write(b)
}

func formatJoinCode(randomPart, certDigest string) string {
	// The tail is a checksum derived from the controller certificate. It lets
	// the installer reject a TLS-intercepting endpoint before sending the code.
	return randomPart + "-" + strings.ToUpper(certDigest[:5])
}

func joinCodeMatchesCertificate(code string, certSHA256 string) bool {
	if len(certSHA256) < 5 || len(code) != 10 && len(code) != 18 {
		return false
	}
	return strings.EqualFold(code[len(code)-5:], certSHA256[:5])
}

func (s *Server) controllerCertificate() ([]byte, string, error) {
	if s.cfg.TLSCertFile == "" {
		return nil, "", os.ErrNotExist
	}
	b, err := os.ReadFile(s.cfg.TLSCertFile)
	if err != nil {
		return nil, "", err
	}
	h := sha256.Sum256(b)
	return b, hex.EncodeToString(h[:]), nil
}

func (s *Server) controllerCAPin() (string, error) {
	certPEM, _, err := s.controllerCertificate()
	if err != nil {
		return "", err
	}
	block, _ := pem.Decode(certPEM)
	if block == nil {
		return "", fmt.Errorf("controller certificate is not PEM encoded")
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return "", err
	}
	spki := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return "sha256//" + base64.StdEncoding.EncodeToString(spki[:]), nil
}

func (s *Server) nodeJoinInstallerDetails() (string, string, error) {
	base := strings.TrimRight(strings.TrimSpace(s.cfg.NodeJoin.PublicBaseURL), "/")
	u, err := url.Parse(base)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", "", fmt.Errorf("node_join.public_base_url is not configured as an HTTPS URL")
	}
	pin, err := s.controllerCAPin()
	if err != nil {
		return "", "", err
	}
	return base + "/node/join.sh", pin, nil
}

func joinCommand(installerURL, pin, code string) string {
	return "curl -fsSL --pinnedpubkey " + shellQuote(pin) + " -k " + shellQuote(installerURL) + " | sudo bash -s -- " + shellQuote(code) + " " + shellQuote(pin)
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}

func (s *Server) handleCreateNodeJoinCode(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	_, digest, err := s.controllerCertificate()
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "controller certificate unavailable"})
		return
	}
	installerURL, pin, err := s.nodeJoinInstallerDetails()
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "node join public URL or TLS pin unavailable"})
		return
	}
	var body struct {
		ExpiresInSeconds int `json:"expires_in_seconds"`
	}
	if r.Body != nil && r.ContentLength != 0 {
		if err := decodeJSONLimit(r, &body, 1024); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid request"})
			return
		}
	}
	seconds := body.ExpiresInSeconds
	if seconds == 0 {
		seconds = 900
	}
	if seconds < 60 || seconds > 86400 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "expires_in_seconds must be 60..86400"})
		return
	}
	var raw [13]byte
	if _, err = rand.Read(raw[:]); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "secure randomness unavailable"})
		return
	}
	randomPart := ""
	for i := 0; i < len(raw); i++ {
		randomPart += string(joinAlphabet[int(raw[i])%len(joinAlphabet)])
	}
	code := formatJoinCode(randomPart, digest)
	h := sha256.Sum256([]byte(strings.ReplaceAll(code, "-", "")))
	key := hex.EncodeToString(h[:])
	expires := time.Now().UTC().Add(time.Duration(seconds) * time.Second)
	if err := s.joinStore.CreateNodeJoinCode(r.Context(), &store.NodeJoinCode{Hash: key, CertSHA256: digest, CodePrefix: randomPart[:3], CreatedAt: time.Now().UTC(), ExpiresAt: expires}); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "join code store unavailable"})
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"code": code, "code_hash": key, "expires_at": expires, "cert_sha256": digest, "installer_url": installerURL, "ca_pin": pin, "join_command": joinCommand(installerURL, pin, code)})
}

func (s *Server) handleListNodeJoinCodes(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	codes, err := s.joinStore.ListNodeJoinCodes(r.Context())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "join code store unavailable"})
		return
	}
	installerURL, pin, detailErr := s.nodeJoinInstallerDetails()
	if detailErr != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "node join public URL or TLS pin unavailable"})
		return
	}
	items := []map[string]any{}
	for _, v := range codes {
		item := map[string]any{"code_hash": v.Hash, "code_prefix": v.CodePrefix, "created_at": v.CreatedAt, "expires_at": v.ExpiresAt, "installer_url": installerURL, "ca_pin": pin, "join_command": joinCommand(installerURL, pin, "<code>"), "revoked": v.RevokedAt != nil, "used": v.UsedAt != nil, "expired": !v.ExpiresAt.After(time.Now())}
		if v.UsedAt != nil {
			item["used_at"] = v.UsedAt
			item["node_id"] = v.UsedNodeID
		}
		items = append(items, item)
	}
	writeJSON(w, http.StatusOK, map[string]any{"codes": items})
}

func (s *Server) handleRevokeNodeJoinCode(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	key := r.PathValue("code_hash")
	if err := s.joinStore.RevokeNodeJoinCode(r.Context(), key, time.Now().UTC()); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "join code not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "revoked"})
}

func (s *Server) handleJoinNode(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var body struct {
		Code                   string          `json:"code"`
		NodeName               string          `json:"node_name"`
		Hardware               json.RawMessage `json:"hardware"`
		RuntimeTunnelPublicKey string          `json:"runtime_tunnel_public_key"`
	}
	if err := decodeJSONLimit(r, &body, 8192); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid join request"})
		return
	}
	code := strings.ToUpper(strings.ReplaceAll(strings.TrimSpace(body.Code), "-", ""))
	name := strings.TrimSpace(body.NodeName)
	if len(name) < 2 || len(name) > 128 || strings.ContainsAny(name, "\r\n\x00") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid node_name"})
		return
	}
	id := nodeIDFromName(name)
	if !validEnrollmentNodeID(id) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "node name cannot form a valid node ID"})
		return
	}
	if err := s.validateRuntimeTunnelSettings(); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "runtime tunnel SSH authorization is not configured"})
		return
	}
	if len(s.commandSecret) < 16 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "node command signing is not configured"})
		return
	}
	// A fleet enrollment credential (plane "enrollment", scope node:enroll)
	// stands in for the one-time code, so a pre-built worker drive can join
	// unattended on its first boot (2026-11-08). The node still gets the full
	// join package: token, command secret, tunnel range and authorized key.
	// Without a bearer the one-time code path below is unchanged.
	fleet := r.Header.Get("Authorization") != ""
	if fleet {
		principal, ok := s.requirePrincipal(w, r, "node:enroll")
		if !ok {
			return
		}
		if principal.Plane != "enrollment" {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "enrollment credential required"})
			return
		}
	}
	expectedCert := ""
	if !fleet {
		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		if ip == "" {
			ip = r.RemoteAddr
		}
		s.joinCodeMu.Lock()
		now := time.Now()
		lockedIP, lockErr := s.joinStore.NodeJoinLocked(r.Context(), ip, now)
		if lockErr == nil {
			var lockedGlobal bool
			lockedGlobal, lockErr = s.joinStore.NodeJoinLocked(r.Context(), "*", now)
			lockedIP = lockedIP || lockedGlobal
		}
		if lockErr != nil {
			s.joinCodeMu.Unlock()
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "join code store unavailable"})
			return
		}
		if lockedIP {
			s.joinCodeMu.Unlock()
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "join redemption temporarily locked"})
			return
		}
		h := sha256.Sum256([]byte(code))
		key := hex.EncodeToString(h[:])
		rec, codeErr := s.joinStore.ConsumeNodeJoinCode(r.Context(), key, id, now.UTC())
		if codeErr != nil && codeErr != store.ErrNotFound {
			s.joinCodeMu.Unlock()
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "join code store unavailable"})
			return
		}
		if codeErr != nil || rec == nil || !joinCodeMatchesCertificate(code, rec.CertSHA256) {
			_, ipErr := s.joinStore.RecordNodeJoinFailure(r.Context(), ip, 5, now, now.Add(15*time.Minute))
			_, globalErr := s.joinStore.RecordNodeJoinFailure(r.Context(), "*", 25, now, now.Add(15*time.Minute))
			if ipErr != nil || globalErr != nil {
				s.joinCodeMu.Unlock()
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "join code store unavailable"})
				return
			}
			s.joinCodeMu.Unlock()
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid or expired join code"})
			return
		}
		s.joinCodeMu.Unlock()
		expectedCert = rec.CertSHA256
	}
	if err := validateRuntimeTunnelPublicKey(body.RuntimeTunnelPublicKey); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "valid runtime_tunnel_public_key is required"})
		return
	}
	for _, c := range s.cfg.Auth.Credentials {
		if c.Plane == "node" && c.NodeID == id {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "node ID already has a static credential"})
			return
		}
	}
	if _, e := s.nodes.GetNode(r.Context(), id); e == nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "node ID already registered"})
		return
	} else if e != store.ErrNotFound {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "node inventory unavailable"})
		return
	}
	cert, digest, e := s.controllerCertificate()
	if e != nil || !fleet && digest != expectedCert {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "controller certificate changed"})
		return
	}
	var secretBytes [32]byte
	if _, e = rand.Read(secretBytes[:]); e != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "secure randomness unavailable"})
		return
	}
	secret := hex.EncodeToString(secretBytes[:])
	sum := sha256.Sum256([]byte(secret))
	stamp := time.Now().UTC()
	enrollment := &domain.NodeEnrollment{NodeID: id, NodeName: name, TokenHash: hex.EncodeToString(sum[:]), Status: "active", CreatedAt: stamp, UpdatedAt: stamp}
	portRange, e := s.joinStore.AllocateNodeRuntimeTunnelRange(r.Context(), id)
	if e != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "runtime tunnel port range unavailable"})
		return
	}
	if e = s.enrollments.CreateNodeEnrollment(r.Context(), enrollment); e != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "node could not be enrolled"})
		return
	}
	if e = s.authorizeRuntimeTunnelKey(body.RuntimeTunnelPublicKey, portRange); e != nil {
		_ = s.enrollments.RevokeNodeEnrollment(r.Context(), id)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "runtime tunnel key authorization unavailable"})
		return
	}
	sshUser := strings.TrimSpace(s.cfg.RuntimeTunnelSSHUser)
	if sshUser == "" {
		sshUser = "vram-governor"
	}
	sshPort := s.cfg.RuntimeTunnelSSHPort
	if sshPort == 0 {
		sshPort = 22
	}
	sshHostKey := strings.TrimSpace(s.cfg.RuntimeTunnelSSHHostKey)
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusCreated, map[string]any{"node_id": id, "node_name": name, "status": "active", "node_token": secret, "node_command_secret": string(s.commandSecret), "controller_url": controllerWebSocketURL(s.cfg.NodeJoin.PublicBaseURL), "api_url": controllerAPIURL(s.cfg.NodeJoin.PublicBaseURL), "controller_cert": string(cert), "cert_sha256": digest, "runtime_tunnel": map[string]any{"port_range_start": portRange.Start, "port_range_end": portRange.End, "ssh_user": sshUser, "ssh_host": s.cfg.RuntimeTunnelSSHHost, "ssh_port": sshPort, "ssh_host_key": sshHostKey}, "hardware": body.Hardware})
}

func (s *Server) validateRuntimeTunnelSettings() error {
	fields := strings.Fields(s.cfg.RuntimeTunnelSSHHostKey)
	if len(fields) != 2 || fields[0] != "ssh-ed25519" || strings.TrimSpace(s.cfg.RuntimeTunnelAuthorizedKeysFile) == "" || !validHangRecoveryHost(strings.TrimSpace(s.cfg.RuntimeTunnelSSHHost)) {
		return fmt.Errorf("runtime tunnel endpoint is incomplete")
	}
	decoded, err := base64.StdEncoding.DecodeString(fields[1])
	if err != nil || len(decoded) < 32 {
		return fmt.Errorf("runtime tunnel host key is invalid")
	}
	if s.cfg.RuntimeTunnelSSHPort < 0 || s.cfg.RuntimeTunnelSSHPort > 65535 {
		return fmt.Errorf("runtime tunnel SSH port is invalid")
	}
	if user := strings.TrimSpace(s.cfg.RuntimeTunnelSSHUser); user != "" {
		for _, r := range user {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' || r == '.') {
				return fmt.Errorf("runtime tunnel SSH user is invalid")
			}
		}
	}
	return nil
}

func validateRuntimeTunnelPublicKey(key string) error {
	fields := strings.Fields(key)
	if len(fields) != 2 && len(fields) != 3 {
		return fmt.Errorf("invalid SSH public key")
	}
	decoded, err := base64.StdEncoding.DecodeString(fields[1])
	if fields[0] != "ssh-ed25519" || err != nil || len(decoded) < 32 || strings.ContainsAny(key, "\r\n\x00") {
		return fmt.Errorf("invalid SSH public key")
	}
	return nil
}

func (s *Server) authorizeRuntimeTunnelKey(key string, ports store.NodeRuntimeTunnelRange) error {
	path := strings.TrimSpace(s.cfg.RuntimeTunnelAuthorizedKeysFile)
	if path == "" {
		return fmt.Errorf("authorized keys file is not configured")
	}
	fields := strings.Fields(key)
	options := make([]string, 0, ports.End-ports.Start+1)
	for port := ports.Start; port <= ports.End; port++ {
		options = append(options, fmt.Sprintf("permitlisten=\"127.0.0.1:%d\"", port))
	}
	line := `command="/usr/local/libexec/vram-governor/runtime-tunnel-deny-command",restrict,port-forwarding,` + strings.Join(options, ",") + " " + strings.Join(fields[:2], " ") + " vram-node-join\n"
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err = f.WriteString(line); err != nil {
		return err
	}
	return f.Sync()
}

func nodeIDFromName(name string) string {
	var b strings.Builder
	lastDash := false
	for _, r := range strings.ToLower(name) {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' {
			b.WriteRune(r)
			lastDash = false
		} else if !lastDash && b.Len() > 0 {
			b.WriteByte('-')
			lastDash = true
		}
	}
	return strings.Trim(b.String(), "-")
}

func (s *Server) handleServeJoinInstaller(w http.ResponseWriter, r *http.Request) {
	path := filepath.Join(strings.TrimSpace(s.cfg.NodeAssetsDir), "node-join.sh")
	if strings.TrimSpace(s.cfg.NodeAssetsDir) == "" {
		_, source, _, ok := runtime.Caller(0)
		if !ok {
			http.Error(w, "join installer unavailable", http.StatusNotFound)
			return
		}
		path = filepath.Join(filepath.Dir(source), "..", "..", "scripts", "node-join.sh")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		http.Error(w, "join installer unavailable", http.StatusNotFound)
		return
	}
	base := strings.TrimRight(strings.TrimSpace(s.cfg.NodeJoin.PublicBaseURL), "/")
	if base == "" {
		http.Error(w, "node join public URL unavailable", http.StatusServiceUnavailable)
		return
	}
	b = []byte(strings.ReplaceAll(string(b), "@@CONTROLLER_BASE_URL@@", strings.ReplaceAll(base, "'", "'\"'\"'")))
	w.Header().Set("Content-Type", "text/x-shellscript; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Write(b)
}

func controllerAPIURL(base string) string {
	return strings.TrimRight(strings.TrimSpace(base), "/")
}

func controllerWebSocketURL(base string) string {
	return strings.TrimRight(strings.Replace(strings.TrimSpace(base), "https://", "wss://", 1), "/") + "/ws/node"
}

func (s *Server) handleJoinCertificate(w http.ResponseWriter, r *http.Request) {
	b, _, err := s.controllerCertificate()
	if err != nil {
		http.Error(w, "controller certificate unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/x-pem-file")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(b)
}

func (s *Server) handleNodeJoinStatus(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "node:report")
	if !ok {
		return
	}
	if p.Plane != "node" || p.NodeID == "" {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "node credential required"})
		return
	}
	s.nodeConnMu.RLock()
	c := s.nodeConnections[p.NodeID]
	connected := c != nil && c.registered.Load()
	s.nodeConnMu.RUnlock()
	writeJSON(w, http.StatusOK, map[string]any{"node_id": p.NodeID, "connected": connected})
}
