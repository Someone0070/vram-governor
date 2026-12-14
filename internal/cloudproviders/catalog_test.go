package cloudproviders

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestMatchModels(t *testing.T) {
	lb := []string{"gemma-4-31b-it", "gemma-4-26b-a4b-it", "qwen3.8-27b-q5_k_m", "glm-ocr", "llama-3.1-8b-instruct"}
	for _, tt := range []struct {
		provider, want string
		confidence     float64
	}{
		{"google/gemma-4-31b-it", lb[0], 1},
		{"google/gemma-4-31B-it", lb[0], 1},
		{"google/gemma-4-26b-a4b-it", lb[1], 1},
		{"Qwen/Qwen3.8-27B", lb[2], 1},
		{"meta-llama/Llama-3.1-8B-Instruct", lb[4], 1},
		{"google/gemma-4-31b-instruct", lb[0], .98},
		{"Gemma 4 31B IT FP8", lb[0], 1},
		{"google/gemma-4-31b-it-q4_0.gguf", lb[0], 1},
		{"gemma-4-31b-it-bf16", lb[0], 1},
		{"gemma-4-31b-it-awq", lb[0], 1},
		{"glm-ocr-fp4", lb[3], 1},
		{"google/gemma-4-31b-it-chat", lb[0], .8},
		{"google/gemma-4-26b-it", "", 0},
		{"google/gemma-4-31b-a4b-it", "", 0},
		{"google/gemma-3-31b-it", "", 0},
		{"another-4-31b-it", "", 0},
		{"Qwen/Qwen3.9-27B", "", 0},
		{"Qwen/Qwen8.3-27B", "", 0},
		{"meta-llama/Llama-3.1-70B-Instruct", "", 0},
		{"totally-unrelated", "", 0},
	} {
		t.Run(tt.provider, func(t *testing.T) {
			got := matchModels(lb, []string{tt.provider})[tt.provider]
			if got.LBModel != tt.want || got.Confidence != tt.confidence {
				t.Fatalf("got %+v; want %s %v", got, tt.want, tt.confidence)
			}
		})
	}
	// A very similar alternate size can never become a fallback suggestion.
	if m := matchModels([]string{lb[1]}, []string{"google/gemma-4-31b-it"})["google/gemma-4-31b-it"]; m.LBModel != "" {
		t.Fatal(m)
	}
}

func TestTokenPrice(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want domain.USD
	}{{"0.00000034", 340000}, {"0.000000085", 85000}, {"0.000000000001", 1}, {"0.000002125678", 2125678}, {"0", 0}, {"1.0", 1000000000000}} {
		got, err := tokenPrice(tt.in)
		if err != nil || got != tt.want {
			t.Fatalf("%s: %d %v", tt.in, got, err)
		}
	}
	for _, value := range []string{"-1", "NaN", "1/3", "0.0000000000001", "9223372036854775808", "", "1e1000000"} {
		if _, err := tokenPrice(value); err == nil {
			t.Fatalf("accepted %q", value)
		}
	}
	for _, tt := range []struct{ provider, lb, want string }{
		{"Qwen/Qwen3.8-27B", "", "qwen/qwen3.8-27b"},
		{"alias", "qwen3.8-27b-q5_k_m", "qwen/qwen3.8-27b"},
		{"alias", "gemma-4-31b-it", "google/gemma-4-31b-it"},
		{"alias", "llama-3.1-8b-instruct-fp8", "meta-llama/llama-3.1-8b-instruct"},
	} {
		if got := openRouterModel(tt.provider, tt.lb); got != tt.want {
			t.Fatalf("derived %s want %s", got, tt.want)
		}
	}
}

func TestCloudCatalogPricingCacheRefreshAndLocks(t *testing.T) {
	secretEnv(t)
	ctx := context.Background()
	var pricingCalls, catalogCalls atomic.Int64
	var failPricing atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/models":
			catalogCalls.Add(1)
			if r.Header.Get("Authorization") != "Bearer catalog-secret-1234" {
				t.Error("missing catalog auth")
			}
			fmt.Fprint(w, `{"data":[{"id":"google/gemma-4-31B-it","context_window":8192,"pricing":{"prompt":"0.00000034"}},{"id":"Qwen/Qwen3.8-27B","max_model_len":32768},{"id":"locked","context_length":4096},{"id":"override","context_length":8192}]}`)
		default:
			pricingCalls.Add(1)
			if r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
				t.Error("pricing carried credentials")
			}
			if strings.Contains(r.URL.Path, "locked") {
				t.Error("looked up locked model")
			}
			if r.URL.Path != "/pricing/google/gemma-4-31b-it/endpoints" && r.URL.Path != "/pricing/qwen/qwen3.8-27b/endpoints" && r.URL.Path != "/pricing/custom/override/endpoints" {
				t.Errorf("wrong pricing path %s", r.URL.Path)
			}
			if failPricing.Load() {
				http.Error(w, "private response text", 503)
				return
			}
			fmt.Fprint(w, `{"data":{"endpoints":[{"provider_name":"Other","tag":"other","pricing":{"prompt":"1","completion":"1"}},{"provider_name":"CoreWeave","tag":"aaa","status":1,"pricing":{"prompt":"1","completion":"1"}},{"provider_name":"CoreWeave","tag":"coreweave/fp4","quantization":"fp4","status":0,"context_length":16384,"pricing":{"prompt":"0.00000034","completion":"0.00000068"}}]}}`)
		}
	}))
	defer server.Close()
	t.Setenv("VRAM_OPENROUTER_PRICING_URL", server.URL+"/pricing")
	s := New(store.NewMemoryStore(), server.Client())
	s.SetLBModels(func() []string { return []string{"gemma-4-31b-it", "qwen3.8-27b-q5_k_m"} })
	p := providerFixture()
	p.BaseURL, p.PricingSource.OpenRouterProvider = server.URL+"/v1", "CoreWeave"
	p.Models[0].LBModel, p.Models[0].ProviderModel = "gemma-4-31b-it", "google/gemma-4-31B-it"
	p.Models = append(p.Models, domain.CloudModel{LBModel: "locked", ProviderModel: "locked", InputUSDPerM: 7, CachedUSDPerM: 8, OutputUSDPerM: 9, PriceLocked: true}, domain.CloudModel{LBModel: "override", ProviderModel: "override", OpenRouterModel: "custom/override"})
	p, err := s.Put(ctx, p, "catalog-secret-1234")
	if err != nil {
		t.Fatal(err)
	}
	before := p
	result, err := s.Catalog(ctx, p.ID, "", "")
	if err != nil || len(result.Models) != 4 {
		t.Fatalf("%+v %v", result, err)
	}
	c := result.Models[0]
	if c.SuggestedLBModel != "gemma-4-31b-it" || c.Confidence != 1 || c.ContextLength != 8192 || c.ContextWindow != 8192 || len(c.Pricing) == 0 || c.InputUSDPerM != 340000 || c.CachedUSDPerM != c.InputUSDPerM || c.OutputUSDPerM != 680000 || c.PriceSource != "openrouter" || c.PriceAt == nil || c.Quantization != "fp4" {
		t.Fatalf("bad discovery: %+v", c)
	}
	if result.Models[1].MaxModelLen != 32768 || result.Models[1].SuggestedLBModel != "qwen3.8-27b-q5_k_m" {
		t.Fatal(result.Models[1])
	}
	p, _ = s.Get(ctx, p.ID)
	if !reflect.DeepEqual(p.Models, before.Models) || !p.UpdatedAt.Equal(before.UpdatedAt) || p.CatalogAt == nil || len(p.Catalog) != 4 {
		t.Fatal("catalog changed active mappings or failed to cache")
	}
	if pricingCalls.Load() != 3 || catalogCalls.Load() != 1 {
		t.Fatal("excess discovery requests")
	}
	changed, err := s.Refresh(ctx, p.ID)
	if err != nil || !changed {
		t.Fatalf("refresh %v %v", changed, err)
	}
	p, _ = s.Get(ctx, p.ID)
	if p.Models[0].PriceAt == nil || p.Models[0].Quantization != "fp4" || p.Models[1].InputUSDPerM != 7 || p.Models[1].PriceSource != "manual" || p.Models[2].PriceSource != "openrouter" {
		t.Fatal(p.Models)
	}
	last := p.Models[0]
	failPricing.Store(true)
	if _, err := s.Refresh(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	p, _ = s.Get(ctx, p.ID)
	if p.Models[0].InputUSDPerM != last.InputUSDPerM || !p.Models[0].PriceAt.Equal(*last.PriceAt) || p.Models[0].PriceError == "" || strings.Contains(p.Models[0].PriceError, "private") {
		t.Fatal("failed lookup lost prices or leaked body")
	}
	failPricing.Store(false)
	p, err = s.PutWithAutoAdd(ctx, p, "", true)
	if err != nil || len(p.Models) != 4 || p.Models[3].LBModel != "qwen3.8-27b-q5_k_m" || p.Models[3].InputUSDPerM != 340000 {
		t.Fatalf("auto add: %+v %v", p.Models, err)
	}
	p, err = s.PutWithAutoAdd(ctx, p, "", true)
	if err != nil || len(p.Models) != 4 {
		t.Fatal("auto-add duplicated mappings")
	}
}

func TestCloudCatalogUnsavedValidationRedirectAndCancellation(t *testing.T) {
	secretEnv(t)
	var mode atomic.Int64
	var redirected atomic.Int64
	destination := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1) }))
	defer destination.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			http.Redirect(w, r, destination.URL, 302)
		case 2:
			fmt.Fprint(w, `{"data":`)
		case 3:
			http.Error(w, "temporary-secret-1234", 401)
		default:
			fmt.Fprint(w, `{"data":[{"id":"glm-ocr","context_length":8192},{"id":"temporary-secret-1234"}]}`)
		}
	}))
	defer server.Close()
	s := New(store.NewMemoryStore(), server.Client())
	s.SetLBModels(func() []string { return []string{"glm-ocr"} })
	ctx := context.Background()
	r, err := s.Catalog(ctx, "new", "temporary-secret-1234", server.URL)
	if err != nil || len(r.Models) != 1 || r.Models[0].SuggestedLBModel != "glm-ocr" {
		t.Fatalf("unsaved: %+v %v", r, err)
	}
	if _, err = s.Get(ctx, "new"); err != store.ErrNotFound {
		t.Fatal("unsaved catalog persisted provider")
	}
	for _, base := range []string{"http://example.invalid", "https://user@example.invalid", "https://example.invalid?x=y", "https://example.invalid/#x"} {
		if _, err = s.Catalog(ctx, "new", "temporary-secret-1234", base); err == nil {
			t.Fatal("accepted invalid URL")
		}
	}
	if _, err = s.Catalog(ctx, "new", "", server.URL); err == nil {
		t.Fatal("missing key accepted")
	}
	if _, err = s.Catalog(ctx, "new", "key\r\nheader", server.URL); err == nil {
		t.Fatal("header injection accepted")
	}
	for _, value := range []int64{1, 2, 3} {
		mode.Store(value)
		_, err = s.Catalog(ctx, "new", "temporary-secret-1234", server.URL)
		if err == nil || strings.Contains(err.Error(), "temporary-secret") {
			t.Fatalf("bad failure: %v", err)
		}
	}
	if redirected.Load() != 0 {
		t.Fatal("followed credentialed redirect")
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = s.Catalog(cancelled, "new", "temporary-secret-1234", server.URL); err == nil {
		t.Fatal("ignored cancellation")
	}
	if s.client.Timeout != 10*time.Second {
		t.Fatal("missing provider timeout")
	}
}

func TestCloudCatalogSixHourRefreshSchedule(t *testing.T) {
	secretEnv(t)
	var calls atomic.Int64
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"data":[{"id":"provider/gemma"}]}`)
	}))
	defer server.Close()
	s := New(store.NewMemoryStore(), server.Client())
	now := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	s.now = func() time.Time { return now }
	p := providerFixture()
	p.BaseURL = server.URL
	p.PricingSource.OpenRouterProvider = ""
	p, err := s.Put(context.Background(), p, "catalog-secret-1234")
	if err != nil {
		t.Fatal(err)
	}
	next := map[string]time.Time{}
	s.refreshDue(context.Background(), next)
	if calls.Load() != 0 {
		t.Fatal("startup was not jittered")
	}
	now = next[p.ID].Add(time.Second)
	s.refreshDue(context.Background(), next)
	if calls.Load() != 1 {
		t.Fatal("first refresh missing")
	}
	now = now.Add(5 * time.Hour)
	s.refreshDue(context.Background(), next)
	if calls.Load() != 1 {
		t.Fatal("refresh before six hours")
	}
	now = next[p.ID].Add(time.Second)
	s.refreshDue(context.Background(), next)
	if calls.Load() != 2 {
		t.Fatal("six hour refresh missing")
	}
	if err = s.Disable(context.Background(), p.ID); err != nil {
		t.Fatal(err)
	}
	now = now.Add(7 * time.Hour)
	s.refreshDue(context.Background(), next)
	if calls.Load() != 2 {
		t.Fatal("disabled provider refreshed")
	}
}

func TestCloudCatalogPricingDefaults(t *testing.T) {
	p := providerFixture()
	providerDefaults(&p)
	if p.PricingSource.OpenRouterProvider != "CoreWeave" {
		t.Fatal(p.PricingSource)
	}
	p.BaseURL = "https://api.inference.wandb.ai.evil.invalid/v1"
	p.PricingSource.OpenRouterProvider = ""
	providerDefaults(&p)
	if p.PricingSource.OpenRouterProvider != "" {
		t.Fatal("default applied to different host")
	}
	// Metadata remains ordinary provider JSON, requiring no schema migration.
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var round domain.CloudProvider
	if err = json.Unmarshal(b, &round); err != nil {
		t.Fatal(err)
	}
}

func TestCloudCatalogAutoAddEveryConfidentMatch(t *testing.T) {
	secretEnv(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":[{"id":"google/gemma-4-31b-it","context_length":8192},{"id":"glm-ocr"},{"id":"Qwen/Qwen3.8-27B-chat"},{"id":"google/gemma-4-26b-it"}]}`)
	}))
	defer server.Close()
	s := New(store.NewMemoryStore(), server.Client())
	s.SetLBModels(func() []string { return []string{"gemma-4-31b-it", "glm-ocr", "qwen3.8-27b"} })
	p := providerFixture()
	p.BaseURL, p.Models = server.URL, nil
	p, err := s.PutWithAutoAdd(context.Background(), p, "catalog-secret-1234", true)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Models) != 2 || p.Models[0].LBModel != "gemma-4-31b-it" || p.Models[1].LBModel != "glm-ocr" {
		t.Fatalf("wrong auto mappings: %+v", p.Models)
	}
	if p.Models[0].ContextLimit != 8192 || p.Models[0].PriceSource != "manual" {
		t.Fatal(p.Models[0])
	}
	// An explicit mapping takes precedence over every catalog suggestion.
	p.Models = p.Models[:1]
	p.Models[0].ProviderModel, p.Models[0].InputUSDPerM, p.Models[0].PriceLocked = "hand-picked", 123, true
	p, err = s.PutWithAutoAdd(context.Background(), p, "", true)
	if err != nil || len(p.Models) != 2 || p.Models[0].ProviderModel != "hand-picked" || p.Models[0].InputUSDPerM != 123 {
		t.Fatalf("overwrote manual mapping: %+v %v", p.Models, err)
	}
}

func TestCloudCatalogCacheOriginAndConcurrentDisable(t *testing.T) {
	secretEnv(t)
	ctx := context.Background()
	entered, release := make(chan struct{}), make(chan struct{})
	var block atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if block.Load() {
			close(entered)
			<-release
		}
		fmt.Fprint(w, `{"data":[{"id":"google/gemma-4-31b-it"}]}`)
	}))
	defer server.Close()
	s := New(store.NewMemoryStore(), server.Client())
	s.SetLBModels(func() []string { return []string{"gemma-4-31b-it"} })
	p := providerFixture()
	p.BaseURL = server.URL
	p, err := s.Put(ctx, p, "catalog-secret-1234")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Catalog(ctx, p.ID, "", ""); err != nil {
		t.Fatal(err)
	}
	p, _ = s.Get(ctx, p.ID)
	if p.CatalogBaseURL != server.URL {
		t.Fatal("cache origin missing")
	}
	p.BaseURL = server.URL + "/different"
	p, err = s.Put(ctx, p, "")
	if err != nil {
		t.Fatal(err)
	}
	if p.CatalogAt != nil || len(p.Catalog) != 0 {
		t.Fatal("URL change kept stale catalog")
	}
	// Typed previews of a different URL do not supply mappings for the saved URL.
	if _, err = s.Catalog(ctx, p.ID, "catalog-secret-1234", server.URL); err != nil {
		t.Fatal(err)
	}
	p, _ = s.Get(ctx, p.ID)
	if p.CatalogBaseURL != server.URL || p.BaseURL != server.URL+"/different" {
		t.Fatal("preview changed configuration")
	}
	p, err = s.PutWithAutoAdd(ctx, p, "", true)
	if err != nil {
		t.Fatal(err)
	}
	if p.CatalogBaseURL != p.BaseURL {
		t.Fatal("auto-add reused a different origin")
	}
	block.Store(true)
	done := make(chan error, 1)
	go func() { _, err := s.Refresh(ctx, p.ID); done <- err }()
	<-entered
	if err = s.Disable(ctx, p.ID); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	p, _ = s.Get(ctx, p.ID)
	if p.Enabled {
		t.Fatal("in-flight refresh overwrote a concurrent disable")
	}
}

func TestCloudCatalogRefreshAliasSettings(t *testing.T) {
	secretEnv(t)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/models" {
			fmt.Fprint(w, `{"data":[{"id":"google/gemma"}]}`)
			return
		}
		if r.URL.Path != "/pricing/custom/override/endpoints" {
			t.Errorf("wrong alias pricing URL %s", r.URL.Path)
		}
		fmt.Fprint(w, `{"data":{"endpoints":[{"provider_name":"CoreWeave","tag":"cw","status":0,"pricing":{"prompt":"0.000001","completion":"0.000002"}}]}}`)
	}))
	defer server.Close()
	t.Setenv("VRAM_OPENROUTER_PRICING_URL", server.URL+"/pricing")
	s := New(store.NewMemoryStore(), server.Client())
	p := providerFixture()
	p.BaseURL = server.URL
	p.PricingSource.OpenRouterProvider = "CoreWeave"
	p.Models[0].PriceLocked = true
	alias := p.Models[0]
	alias.LBModel = "alias"
	alias.PriceLocked = false
	alias.OpenRouterModel = "custom/override"
	p.Models = append(p.Models, alias)
	p, err := s.Put(context.Background(), p, "catalog-secret-1234")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Refresh(context.Background(), p.ID); err != nil {
		t.Fatal(err)
	}
	p, _ = s.Get(context.Background(), p.ID)
	if p.Models[0].InputUSDPerM != 340000 || p.Models[1].InputUSDPerM != 1000000 || p.Models[1].PriceSource != "openrouter" {
		t.Fatalf("alias settings crossed: %+v", p.Models)
	}
}

func TestDeepInfraPricedFromOpenRouter(t *testing.T) {
	p := domain.CloudProvider{BaseURL: "https://api.deepinfra.com/v1/openai"}
	providerDefaults(&p)
	if p.PricingSource.OpenRouterProvider != "DeepInfra" {
		t.Fatalf("pricing source %q", p.PricingSource.OpenRouterProvider)
	}
	p = domain.CloudProvider{BaseURL: "https://example.com/v1"}
	providerDefaults(&p)
	if p.PricingSource.OpenRouterProvider != "" {
		t.Fatal("unknown host got a pricing source")
	}
}
