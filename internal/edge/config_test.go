package edge

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestHTTPListenAddressValidation(t *testing.T) {
	for _, addr := range []string{"0.0.0.0:8083", ":8083"} {
		t.Run(addr, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "edge.yaml")
			contents := "listen_addr: ':8443'\ntls_cert_file: cert.pem\ntls_key_file: key.pem\nhttp_listen_addr: '" + addr + "'\nhttp_allowed_cidrs: ['192.168.1.0/24']\n"
			if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), "specific IP") {
				t.Fatalf("LoadConfig(%q) error = %v", addr, err)
			}
		})
	}
}

func TestHTTPListenerRejectsTLSPortCollision(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge.yaml")
	contents := "listen_addr: ':8443'\ntls_cert_file: cert.pem\ntls_key_file: key.pem\nhttp_listen_addr: '192.168.1.10:8443'\nhttp_allowed_cidrs: ['192.168.1.0/24']\n"
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), "different ports") {
		t.Fatalf("LoadConfig error = %v", err)
	}
}

func TestHTTPListenerRequiresValidNumericPorts(t *testing.T) {
	for _, tc := range []struct{ httpAddr, tlsAddr string }{
		{"192.168.1.10:https", ":443"},
		{"192.168.1.10:https", ":https"},
		{"192.168.1.10:", ":8443"},
		{"192.168.1.10:0", ":8443"},
		{"192.168.1.10:8083", ":"},
		{"192.168.1.10:8083", ":https"},
	} {
		t.Run(tc.httpAddr+" tls "+tc.tlsAddr, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "edge.yaml")
			contents := "listen_addr: '" + tc.tlsAddr + "'\ntls_cert_file: cert.pem\ntls_key_file: key.pem\nhttp_listen_addr: '" + tc.httpAddr + "'\nhttp_allowed_cidrs: ['192.168.1.0/24']\n"
			if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := LoadConfig(path); err == nil {
				t.Fatal("invalid or named port was accepted")
			}
		})
	}
}

func TestHTTPListenerRequiresSourceCIDRs(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge.yaml")
	if err := os.WriteFile(path, []byte("tls_cert_file: cert.pem\ntls_key_file: key.pem\nhttp_listen_addr: '192.168.1.10:8083'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), "http_allowed_cidrs") {
		t.Fatalf("LoadConfig error = %v", err)
	}
}

func TestHTTPListenerRejectsNonPrivateSourceCIDR(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge.yaml")
	contents := "tls_cert_file: cert.pem\ntls_key_file: key.pem\nhttp_listen_addr: '192.168.1.10:8083'\nhttp_allowed_cidrs: ['0.0.0.0/0']\n"
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil || !strings.Contains(err.Error(), "private or loopback") {
		t.Fatalf("LoadConfig error = %v", err)
	}
}
