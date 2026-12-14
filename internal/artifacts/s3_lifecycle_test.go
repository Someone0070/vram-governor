package artifacts

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestS3SetExpirationPutsPrefixedLifecycleRule(t *testing.T) {
	var method, path, query, md5Header, body string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		method, path, query, md5Header = r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Content-MD5")
		raw, _ := io.ReadAll(r.Body)
		body = string(raw)
		if r.Header.Get("Authorization") == "" {
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	defer server.Close()
	store, err := NewS3Store(S3Options{Endpoint: server.URL, Bucket: "vram-artifacts", Region: "garage", AccessKey: "a", SecretKey: "s", Prefix: "vram-governor"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetExpiration(context.Background(), 8); err != nil {
		t.Fatal(err)
	}
	sum := md5.Sum([]byte(body))
	if method != http.MethodPut || path != "/vram-artifacts" || query != "lifecycle=" || md5Header != base64.StdEncoding.EncodeToString(sum[:]) {
		t.Fatalf("request %s %s?%s md5=%q", method, path, query, md5Header)
	}
	if !strings.Contains(body, "<Prefix>vram-governor/</Prefix>") || !strings.Contains(body, "<Days>8</Days>") || !strings.Contains(body, "<Status>Enabled</Status>") {
		t.Fatalf("lifecycle body %s", body)
	}
	if err := store.SetExpiration(context.Background(), 0); err == nil {
		t.Fatal("zero days must be rejected")
	}
}
