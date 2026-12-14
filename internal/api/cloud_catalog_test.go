package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"vram-governor/internal/cloudproviders"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func TestCloudCatalogAdminContract(t *testing.T) {
	t.Setenv("VRAM_SECRETS_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/models" {
			if r.Header.Get("Authorization") != "Bearer hidden-provider-api-key-1234" && r.Header.Get("Authorization") != "Bearer typed-secret-9876" {
				t.Error("wrong catalog credentials")
			}
			fmt.Fprint(w, `{"data":[{"id":"google/gemma-4-31b-it","context_length":131072},{"id":"google/gemma-4-26b-a4b-it","context_length":65536}]}`)
			return
		}
		if r.Header.Get("Authorization") != "" {
			t.Error("pricing request included key")
		}
		fmt.Fprint(w, `{"data":{"endpoints":[{"provider_name":"CoreWeave","tag":"coreweave/fp4","status":0,"quantization":"fp4","pricing":{"prompt":"0.00000034","completion":"0.00000068","input_cache_read":"0.000000085"}}]}}`)
	}))
	defer upstream.Close()
	t.Setenv("VRAM_OPENROUTER_PRICING_URL", upstream.URL+"/pricing")
	s, m, stop := testServer(t)
	defer stop()
	s.cloudProviders = cloudproviders.New(s.workloadStore.(store.CloudProviderStore), upstream.Client())
	local := workloads.Target{ID: "catalog-local", Adapter: "llamacpp", Models: []string{"gemma-4-31b-it"}, ModelPools: map[string]workloads.ModelPool{"gemma-4-26b-a4b-it": {}}, Enabled: false}
	m.RegisterTarget(local)
	m.RegisterTarget(workloads.Target{ID: "catalog-cloud", Adapter: "llamacpp", Cloud: true, Models: []string{"cloud-only"}})
	if err := m.ConfigureCloudProviders(context.Background(), s.cloudProviders); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/admin/cloud-providers/catalog-provider"
	call := func(method, path string, body any) *httptest.ResponseRecorder {
		return cloudRequest(t, s, method, path, "admin-token", "catalog-mutation", body)
	}
	for _, tt := range []struct {
		token, key string
		status     int
	}{{"", "k", 401}, {"alice-token", "k", 403}, {"admin-token", "", 400}} {
		w := cloudRequest(t, s, http.MethodPost, path+"/catalog", tt.token, tt.key, map[string]any{})
		if w.Code != tt.status {
			t.Fatalf("auth: %d want %d", w.Code, tt.status)
		}
	}
	unsaved := call(http.MethodPost, path+"/catalog", map[string]any{"api_key": "typed-secret-9876", "base_url": upstream.URL + "/v1"})
	if unsaved.Code != 200 || strings.Contains(unsaved.Body.String(), "typed-secret") {
		t.Fatalf("unsaved: %d %s", unsaved.Code, unsaved.Body)
	}
	if _, err := s.cloudProviders.Get(context.Background(), "catalog-provider"); err != store.ErrNotFound {
		t.Fatal("unsaved preview persisted")
	}
	if w := call(http.MethodPost, path+"/catalog", map[string]any{}); w.Code != 404 {
		t.Fatal(w.Body)
	}
	body := cloudAPIBody(upstream.URL + "/v1")
	body["pricing_source"] = map[string]any{"openrouter_provider": "CoreWeave"}
	body["models"] = []map[string]any{{"lb_model": "gemma-4-31b-it", "provider_model": "google/gemma-4-31b-it", "input_usd_per_m": 2, "cached_usd_per_m": 1, "output_usd_per_m": 3, "price_source": "manual", "price_locked": true, "openrouter_model": "google/gemma-4-31b-it", "quantization": "fp4"}}
	if w := call(http.MethodPut, path, body); w.Code != 200 {
		t.Fatal(w.Body)
	}
	before, _ := s.cloudProviders.Get(context.Background(), "catalog-provider")
	w := call(http.MethodPost, path+"/catalog", map[string]any{"api_key": "typed-secret-9876"})
	if w.Code != 200 {
		t.Fatalf("catalog: %d %s", w.Code, w.Body)
	}
	var result cloudproviders.CatalogResult
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Models) != 2 || result.Models[1].SuggestedLBModel != "gemma-4-26b-a4b-it" || result.Models[1].Confidence != 1 || result.Models[1].InputUSDPerM != 340000 || result.Models[1].CachedUSDPerM != 85000 || result.Models[1].PriceSource != "openrouter" {
		t.Fatalf("wrong result: %s", w.Body)
	}
	if !reflect.DeepEqual(result.LBModels, []string{"gemma-4-26b-a4b-it", "gemma-4-31b-it"}) {
		t.Fatal(result.LBModels)
	}
	after, _ := s.cloudProviders.Get(context.Background(), "catalog-provider")
	if !reflect.DeepEqual(before.Models, after.Models) || !before.UpdatedAt.Equal(after.UpdatedAt) || after.CatalogAt == nil || !reflect.DeepEqual(before.KeyCiphertext, after.KeyCiphertext) {
		t.Fatal("catalog mutated configuration")
	}
	body["api_key"] = ""
	body["auto_add_matched"] = true
	w = call(http.MethodPut, path, body)
	if w.Code != 200 {
		t.Fatal(w.Body)
	}
	after, _ = s.cloudProviders.Get(context.Background(), "catalog-provider")
	if len(after.Models) != 2 || after.Models[0].InputUSDPerM != 2000000 || after.Models[1].LBModel != "gemma-4-26b-a4b-it" || after.Models[1].InputUSDPerM != 340000 || after.Models[1].PriceAt == nil {
		t.Fatal(after.Models)
	}
	for _, url := range []string{path, "/api/v1/admin/cloud-providers"} {
		w = call(http.MethodGet, url, nil)
		for _, field := range []string{`"catalog_at"`, `"price_at"`, `"price_source":"openrouter"`, `"quantization":"fp4"`} {
			if !strings.Contains(w.Body.String(), field) {
				t.Fatalf("GET missing %s: %s", field, w.Body)
			}
		}
	}
	key, _ := s.cloudProviders.Key(after)
	if key != "hidden-provider-api-key-1234" {
		t.Fatal("typed key persisted")
	}
	events, err := s.workloadStore.ListAuditEvents(context.Background(), "", 100)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, event := range events {
		if event.Type == "cloud_provider.catalog" {
			count++
		}
		if strings.Contains(string(event.Payload), "typed-secret") || strings.Contains(string(event.Payload), "hidden-provider-api-key") {
			t.Fatal("audit leaked key")
		}
	}
	if count != 2 {
		t.Fatalf("catalog audit events: %d", count)
	}
}
