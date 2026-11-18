package api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"vram-governor/internal/cloudproviders"
	"vram-governor/internal/store"
)

func cloudRequest(t *testing.T, s *Server, method, path, token, idempotency string, body any) *httptest.ResponseRecorder {
	t.Helper()
	data, _ := json.Marshal(body)
	r := httptest.NewRequest(method, path, bytes.NewReader(data))
	r.RemoteAddr = "127.0.0.1:12345"
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if idempotency != "" {
		r.Header.Set("Idempotency-Key", idempotency)
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w
}
func cloudAPIBody(base string) map[string]any {
	return map[string]any{"label": "CoreWeave", "base_url": base, "enabled": true, "slots": 2, "daily_cap_usd": 1, "api_key": "hidden-provider-api-key-1234", "models": []map[string]any{{"lb_model": "gemma-4-31b-it", "provider_model": "provider/gemma", "input_usd_per_m": 0.34, "cached_usd_per_m": 0.085, "output_usd_per_m": 0.68, "context_limit": 8192}}}
}
func TestCloudProviderAdminLifecycleAndSecrets(t *testing.T) {
	t.Setenv("VRAM_SECRETS_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	var received []string
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.Method != http.MethodGet {
			t.Errorf("unexpected models path %s", r.URL.Path)
		}
		received = append(received, r.Header.Get("Authorization"))
		fmt.Fprint(w, `{"data":[{"id":"provider/gemma"}]}`)
	}))
	defer upstream.Close()
	s, m, stop := testServer(t)
	defer stop()
	s.cloudProviders = cloudproviders.New(s.workloadStore.(store.CloudProviderStore), upstream.Client())
	if err := m.ConfigureCloudProviders(context.Background(), s.cloudProviders); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/admin/cloud-providers/cw"
	body := cloudAPIBody(upstream.URL + "/v1/")
	call := func(method, path string, body any) *httptest.ResponseRecorder {
		return cloudRequest(t, s, method, path, "admin-token", "mutation-1", body)
	}
	created := call(http.MethodPut, path, body)
	if created.Code != 200 {
		t.Fatalf("create %d: %s", created.Code, created.Body)
	}
	if strings.Contains(created.Body.String(), body["api_key"].(string)) || !strings.Contains(created.Body.String(), `"key_last4":"1234"`) || !strings.Contains(created.Body.String(), `"ready":true`) {
		t.Fatalf("unsafe/bad create: %s", created.Body)
	}
	targets := m.Targets()
	found := false
	for _, target := range targets {
		if target.ID == "cloud-cw" {
			found = true
			if target.Adapter != "llamacpp" || !target.Cloud || target.Slots != 2 || target.AcceleratorID != "" || target.NodeID != "" {
				t.Fatalf("wrong runtime target: %+v", target)
			}
		}
	}
	if !found {
		t.Fatal("hot apply did not add cloud target")
	}
	stored, _ := s.cloudProviders.Get(context.Background(), "cw")
	firstCipher := append([]byte(nil), stored.KeyCiphertext...)
	body["api_key"] = ""
	body["slots"] = 4
	body["label"] = "Renamed"
	updated := call(http.MethodPut, path, body)
	if updated.Code != 200 {
		t.Fatalf("update: %s", updated.Body)
	}
	stored, _ = s.cloudProviders.Get(context.Background(), "cw")
	if !bytes.Equal(stored.KeyCiphertext, firstCipher) || stored.Slots != 4 {
		t.Fatal("empty key update replaced key or failed to apply slots")
	}
	for _, p := range []string{"/api/v1/admin/cloud-providers", path, "/admin/api/integrations"} {
		listed := call(http.MethodGet, p, nil)
		if listed.Code != 200 || strings.Contains(listed.Body.String(), "hidden-provider-api-key-1234") || strings.Contains(listed.Body.String(), "key_ciphertext") || strings.Contains(listed.Body.String(), "key_nonce") {
			t.Fatalf("unsafe GET %s: %s", p, listed.Body)
		}
	}
	for _, key := range []string{"", "unsaved-provider-key-9876"} {
		tested := call(http.MethodPost, path+"/test", map[string]any{"api_key": key})
		if tested.Code != 200 || !strings.Contains(tested.Body.String(), `"models":["provider/gemma"]`) || !strings.Contains(tested.Body.String(), `"http_status":200`) {
			t.Fatalf("test: %d %s", tested.Code, tested.Body)
		}
	}
	if len(received) != 2 || received[0] != "Bearer hidden-provider-api-key-1234" || received[1] != "Bearer unsaved-provider-key-9876" {
		t.Fatal("wrong stored/unsaved models auth")
	}
	stored, _ = s.cloudProviders.Get(context.Background(), "cw")
	key, _ := s.cloudProviders.Key(stored)
	if key != "hidden-provider-api-key-1234" {
		t.Fatal("unsaved test key was persisted")
	}
	grant := call(http.MethodPost, path+"/grant", map[string]any{"usd": 1})
	if grant.Code != 200 || !strings.Contains(grant.Body.String(), `"granted_micros":1000000`) {
		t.Fatalf("grant: %s", grant.Body)
	}
	deleted := call(http.MethodDelete, path, nil)
	if deleted.Code != 200 {
		t.Fatal(deleted.Body)
	}
	for _, target := range m.Targets() {
		if target.ID == "cloud-cw" {
			t.Fatal("delete left a route")
		}
	}
	listed := call(http.MethodGet, path, nil)
	if !strings.Contains(listed.Body.String(), `"enabled":false`) || !strings.Contains(listed.Body.String(), `"granted_micros":1000000`) {
		t.Fatalf("delete lost history: %s", listed.Body)
	}
	events, err := s.workloadStore.ListAuditEvents(context.Background(), "", 100)
	if err != nil {
		t.Fatal(err)
	}
	var changes int
	for _, event := range events {
		if strings.HasPrefix(event.Type, "cloud_provider.") {
			changes++
		}
		if bytes.Contains(event.Payload, []byte("hidden-provider-api-key-1234")) || bytes.Contains(event.Payload, []byte("unsaved-provider-key-9876")) {
			t.Fatal("key present in audit")
		}
	}
	if changes != 6 {
		t.Fatalf("expected six audited calls, got %d", changes)
	}
}

func TestCloudProviderAdminValidationAndMissingEncryption(t *testing.T) {
	t.Setenv("VRAM_SECRETS_KEY", "")
	s, _, stop := testServer(t)
	defer stop()
	path := "/api/v1/admin/cloud-providers/cw"
	for _, test := range []struct {
		token, idempotency string
		code               int
	}{{"", "k", 401}, {"alice-token", "k", 403}, {"admin-token", "", 400}} {
		w := cloudRequest(t, s, http.MethodPut, path, test.token, test.idempotency, cloudAPIBody("https://example.invalid/v1"))
		if w.Code != test.code {
			t.Fatalf("auth status %d want %d", w.Code, test.code)
		}
	}
	w := cloudRequest(t, s, http.MethodPut, path, "admin-token", "k", cloudAPIBody("https://example.invalid/v1"))
	if w.Code != 400 || !strings.Contains(w.Body.String(), cloudproviders.ErrSecretsNotConfigured.Error()) {
		t.Fatalf("missing encryption error: %s", w.Body)
	}
	for _, alter := range []func(map[string]any){
		func(b map[string]any) { b["base_url"] = "http://example.invalid/v1" },
		func(b map[string]any) { b["base_url"] = "https://key@example.invalid/v1" },
		func(b map[string]any) { b["base_url"] = "https://example.invalid/v1?key=bad" },
		func(b map[string]any) { b["slots"] = 0 }, func(b map[string]any) { b["slots"] = 65 },
		func(b map[string]any) { b["daily_cap_usd"] = -1 }, func(b map[string]any) { b["daily_cap_usd"] = 0.0000001 },
		func(b map[string]any) { b["models"] = []map[string]any{{"lb_model": "", "provider_model": "m"}} },
		func(b map[string]any) {
			b["models"] = []map[string]any{{"lb_model": "m", "provider_model": "m"}, {"lb_model": "m", "provider_model": "m2"}}
		},
		func(b map[string]any) {
			b["models"] = []map[string]any{{"lb_model": "m", "provider_model": "m", "input_usd_per_m": -0.01}}
		},
	} {
		body := cloudAPIBody("https://example.invalid/v1")
		body["api_key"] = ""
		alter(body)
		w := cloudRequest(t, s, http.MethodPut, path, "admin-token", "k", body)
		if w.Code != 400 {
			t.Fatalf("validation accepted %+v: %s", body, w.Body)
		}
	}
	body := cloudAPIBody("https://example.invalid/v1")
	body["api_key"] = ""
	w = cloudRequest(t, s, http.MethodPut, path, "admin-token", "k", body)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"ready":false`) {
		t.Fatalf("keyless metadata create: %s", w.Body)
	}
	for _, usd := range []any{0, -1, 100.000001} {
		w := cloudRequest(t, s, http.MethodPost, path+"/grant", "admin-token", "k", map[string]any{"usd": usd})
		if w.Code != 400 {
			t.Fatalf("grant accepted %v", usd)
		}
	}
	for _, suffix := range []string{"/grant", "/test"} {
		w := cloudRequest(t, s, http.MethodPost, path+suffix, "admin-token", "", map[string]any{"usd": 1})
		if w.Code != 400 {
			t.Fatal("mutation accepted without idempotency header")
		}
	}
}
