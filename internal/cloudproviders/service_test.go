package cloudproviders

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func providerFixture() domain.CloudProvider {
	return domain.CloudProvider{ID: "cw", Label: "CoreWeave", BaseURL: "https://api.inference.wandb.ai/v1", Enabled: true, Slots: 2, DailyCapUSD: 1_000_000, Models: []domain.CloudModel{{LBModel: "gemma", ProviderModel: "google/gemma", InputUSDPerM: 340_000, CachedUSDPerM: 85_000, OutputUSDPerM: 680_000, ContextLimit: 8192}}}
}
func secretEnv(t *testing.T) {
	t.Helper()
	t.Setenv("VRAM_SECRETS_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
}
func TestCloudEncryption(t *testing.T) {
	c, err := NewCipher(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	sealed, nonce, err := c.Encrypt("cw", "test-api-key-hidden")
	if err != nil {
		t.Fatal(err)
	}
	key, err := c.Decrypt("cw", sealed, nonce)
	if err != nil || key != "test-api-key-hidden" {
		t.Fatalf("roundtrip failed: %v", err)
	}
	if _, err := c.Decrypt("other", sealed, nonce); err == nil {
		t.Fatal("wrong additional data accepted")
	}
	sealed[0] ^= 1
	if _, err := c.Decrypt("cw", sealed, nonce); err == nil {
		t.Fatal("modified ciphertext accepted")
	}
	if _, err := c.Decrypt("cw", sealed, nonce[:1]); err == nil {
		t.Fatal("malformed nonce accepted")
	}
	for _, value := range []string{"", "invalid", base64.StdEncoding.EncodeToString(make([]byte, 16))} {
		if _, err := NewCipher(value); err == nil {
			t.Fatal("bad encryption key accepted")
		}
	}
}
func TestCloudKeyPersistenceAndReadiness(t *testing.T) {
	secretEnv(t)
	backing := store.NewMemoryStore()
	s := New(backing, nil)
	ctx := context.Background()
	p, err := s.Put(ctx, providerFixture(), "test-api-key-hidden")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(p.KeyCiphertext), "test-api-key-hidden") || p.KeyLast4 != "dden" {
		t.Fatal("key not encrypted or suffix wrong")
	}
	p.Label = "Updated"
	p, err = s.Put(ctx, p, "")
	if err != nil {
		t.Fatal(err)
	}
	if key, err := s.Key(p); err != nil || key != "test-api-key-hidden" {
		t.Fatal("empty update lost the key")
	}
	if ready, _ := s.Ready(p); !ready {
		t.Fatal("provider not ready")
	}
	encoded, _ := json.Marshal(p)
	if strings.Contains(string(encoded), "test-api-key-hidden") || strings.Contains(string(encoded), "key_ciphertext") {
		t.Fatal("provider JSON exposed secrets")
	}
	t.Setenv("VRAM_SECRETS_KEY", "")
	missing := New(backing, nil)
	if ready, reason := missing.Ready(p); ready || reason != ErrSecretsNotConfigured.Error() {
		t.Fatalf("missing encryption key readiness: %t %s", ready, reason)
	}
	if _, err := missing.Put(ctx, p, "another-secret-key"); !errors.Is(err, ErrSecretsNotConfigured) {
		t.Fatalf("missing secrets config: %v", err)
	}
	if _, err := missing.Put(ctx, p, ""); err != nil {
		t.Fatalf("metadata update without key should be allowed: %v", err)
	}
}
func TestCloudMoneyAndCachedCost(t *testing.T) {
	for _, test := range []struct {
		input  string
		micros int64
	}{{"0.34", 340000}, {"0.000001", 1}, {"1", 1000000}, {"1e-6", 1}, {"-0.5", -500000}} {
		var usd domain.USD
		if err := json.Unmarshal([]byte(test.input), &usd); err != nil || int64(usd) != test.micros {
			t.Fatalf("%s: %d %v", test.input, usd, err)
		}
		encoded, _ := json.Marshal(usd)
		var again domain.USD
		_ = json.Unmarshal(encoded, &again)
		if again != usd {
			t.Fatal("decimal roundtrip changed micro-USD")
		}
	}
	for _, input := range []string{`null`, `"0.34"`, `0.0000001`, `1e30`, `true`} {
		var usd domain.USD
		if json.Unmarshal([]byte(input), &usd) == nil {
			t.Fatalf("accepted %s", input)
		}
	}
	cost, err := domain.CloudCost(providerFixture().Models[0], 1000, 400, 200)
	if err != nil || cost != 374 {
		t.Fatalf("cost = %d err=%v, want 374 micro-USD", cost, err)
	}
	cost, err = domain.CloudCost(domain.CloudModel{InputUSDPerM: 1, CachedUSDPerM: 1, OutputUSDPerM: 1}, 1, 0, 1)
	if err != nil || cost != 1 {
		t.Fatalf("round once upward: %d %v", cost, err)
	}
}
func TestCloudReservationsAndAtomicSettlement(t *testing.T) {
	secretEnv(t)
	backing := store.NewMemoryStore()
	s := New(backing, nil)
	ctx := context.Background()
	clock := time.Date(2026, 11, 18, 23, 59, 0, 0, time.UTC)
	s.now = func() time.Time { return clock }
	p := providerFixture()
	p.DailyCapUSD = 1000
	p, err := s.Put(ctx, p, "test-api-key-hidden")
	if err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if _, ok := s.Reserve(ctx, fmt.Sprint(i), p.ID, "gemma", 1000, 1000); ok {
				accepted.Add(1)
			}
		}(i)
	}
	wg.Wait()
	// Each estimate is 1020 micros: none fits a cap of 1000.
	if accepted.Load() != 0 {
		t.Fatal("over-cap reservation accepted")
	}
	if _, err := s.Grant(ctx, p.ID, 1000); err != nil {
		t.Fatal(err)
	}
	if estimate, ok := s.Reserve(ctx, "one", p.ID, "gemma", 1000, 1000); !ok || estimate != 1020 {
		t.Fatalf("grant did not unblock: %d %t", estimate, ok)
	}
	if _, ok := s.Reserve(ctx, "two", p.ID, "gemma", 1000, 1000); ok {
		t.Fatal("open reservation not included in spend gate")
	}
	perf := &domain.ExecutionPerformance{PromptTokens: 1000, CachedTokens: 400, CompletionTokens: 200}
	if err := s.Settle(ctx, "one", perf); err != nil {
		t.Fatal(err)
	}
	if err := s.Settle(ctx, "one", perf); err != nil {
		t.Fatal(err)
	}
	if perf.ActualCostMicros != 374 || perf.CloudProviderID != p.ID || perf.ProviderModel != "google/gemma" {
		t.Fatalf("bad performance: %+v", perf)
	}
	spend, _ := backing.GetCloudSpend(ctx, "2026-11-18", p.ID)
	if spend.SpentMicros != 374 || spend.Requests != 1 || spend.PromptTokens != 1000 || spend.CachedTokens != 400 || spend.CompletionTokens != 200 {
		t.Fatalf("bad spend: %+v", spend)
	}
	status, _ := s.Status(ctx, p)
	if status.ReservedMicros != 0 || status.RemainingMicros != 1626 {
		t.Fatalf("bad remaining: %+v", status)
	}
	if _, ok := s.Reserve(ctx, "failure", p.ID, "gemma", 1000, 1000); !ok {
		t.Fatal("reservation rejected")
	}
	s.Release("failure")
	status, _ = s.Status(ctx, p)
	if status.ReservedMicros != 0 {
		t.Fatal("failed request kept reservation")
	}
	clock = clock.Add(2 * time.Minute)
	status, _ = s.Status(ctx, p)
	if status.Today.Day != "2026-11-19" || status.Today.SpentMicros != 0 || status.Today.GrantedMicros != 0 {
		t.Fatal("UTC daily rollover failed")
	}
	p.DailyCapUSD = 0
	_, _ = s.Put(ctx, p, "")
	_, _ = s.Grant(ctx, p.ID, 1000000)
	if _, ok := s.Reserve(ctx, "off", p.ID, "gemma", 1, 1); ok {
		t.Fatal("grant enabled a zero-cap route")
	}
}
func TestCloudProviderModelsTestAndErrors(t *testing.T) {
	secretEnv(t)
	ctx := context.Background()
	key := "stored-secret-key"
	var status atomic.Int64
	status.Store(200)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" || r.Header.Get("Authorization") != "Bearer "+key {
			t.Error("models URL/auth mismatch")
		}
		if status.Load() != 200 {
			http.Error(w, r.Header.Get("Authorization"), int(status.Load()))
			return
		}
		fmt.Fprint(w, `{"data":[{"id":"provider/gemma"}]}`)
	}))
	defer server.Close()
	s := New(store.NewMemoryStore(), server.Client())
	p := providerFixture()
	p.BaseURL = server.URL + "/v1"
	if _, err := s.Put(ctx, p, key); err != nil {
		t.Fatal(err)
	}
	result, err := s.Test(ctx, p.ID, "", "")
	if err != nil || result.HTTPStatus != 200 || len(result.Models) != 1 || result.Models[0] != "provider/gemma" {
		t.Fatalf("models test: %+v %v", result, err)
	}
	key = "unsaved-secret-key"
	result, err = s.Test(ctx, p.ID, key, "")
	if err != nil || result.HTTPStatus != 200 {
		t.Fatal("unsaved test key failed")
	}
	p, _ = s.Get(ctx, p.ID)
	stored, _ := s.Key(p)
	if stored != "stored-secret-key" {
		t.Fatal("test persisted temporary key")
	}
	// a provider that was never saved can be tested with a typed URL and key
	result, err = s.Test(ctx, "brand-new", key, server.URL+"/v1")
	if err != nil || result.HTTPStatus != 200 || len(result.Models) != 1 {
		t.Fatalf("unsaved provider test: %+v %v", result, err)
	}
	if _, err := s.Get(ctx, "brand-new"); err == nil {
		t.Fatal("testing an unsaved provider saved it")
	}
	if _, err := s.Test(ctx, "brand-new", key, "http://plain.example/v1"); err == nil {
		t.Fatal("non-https test URL accepted")
	}
	if _, err := s.Test(ctx, "brand-new", "", server.URL+"/v1"); err == nil {
		t.Fatal("unsaved provider without a key accepted")
	}
	status.Store(401)
	result, err = s.Test(ctx, p.ID, key, "")
	data, _ := json.Marshal(result)
	if err != nil || result.HTTPStatus != 401 || strings.Contains(string(data), key) {
		t.Fatal("unsafe provider error")
	}
}

func TestRecentRequestsAndInFlight(t *testing.T) {
	secretEnv(t)
	ctx := context.Background()
	s := New(store.NewMemoryStore(), nil)
	p, err := s.Put(ctx, providerFixture(), "provider-key-1234")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"ok", "retry", "fail", "gone"} {
		if _, ok := s.Reserve(ctx, id, p.ID, "gemma", 100, 100); !ok {
			t.Fatal("reserve", id)
		}
	}
	if st, _ := s.Status(ctx, p); st.InFlight != 4 {
		t.Fatalf("in flight %d", st.InFlight)
	}
	if err := s.Settle(ctx, "ok", &domain.ExecutionPerformance{PromptTokens: 100, CachedTokens: 40, CompletionTokens: 20}); err != nil {
		t.Fatal(err)
	}
	s.NoteFailure("retry", "cloud provider returned HTTP 503", true)
	s.Release("retry")
	s.NoteFailure("fail", "cloud provider returned HTTP 429", false)
	s.Release("fail")
	s.Release("gone")
	s.Release("ok") // already settled: no second entry
	st, _ := s.Status(ctx, p)
	if st.InFlight != 0 || len(st.Recent) != 4 {
		t.Fatalf("in flight %d, recent %d", st.InFlight, len(st.Recent))
	}
	got := []string{}
	for _, r := range st.Recent {
		got = append(got, r.Status)
	}
	if strings.Join(got, ",") != "cancelled,failed,retried,ok" {
		t.Fatalf("statuses newest first: %v", got)
	}
	if ok := st.Recent[3]; ok.CachedTokens != 40 || ok.CostMicros <= 0 || ok.LBModel != "gemma" || ok.ProviderModel != "google/gemma" {
		t.Fatalf("settled entry: %+v", ok)
	}
	if st.Recent[1].Error != "cloud provider returned HTTP 429" {
		t.Fatalf("failure reason: %+v", st.Recent[1])
	}
}

func TestRequestLimitsAndFreeModels(t *testing.T) {
	secretEnv(t)
	ctx := context.Background()
	s := New(store.NewMemoryStore(), nil)
	free := providerFixture()
	free.ID, free.DailyCapUSD, free.RequestsPerMinute, free.RequestsPerDay = "gemini", 0, 2, 3
	free.Models[0].InputUSDPerM, free.Models[0].CachedUSDPerM, free.Models[0].OutputUSDPerM = 0, 0, 0
	free, err := s.Put(ctx, free, "gemini-key-1234")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	s.now = func() time.Time { return now }
	for _, id := range []string{"a", "b"} {
		if _, ok := s.Reserve(ctx, id, free.ID, "gemma", 1000, 1000); !ok {
			t.Fatal("free model with a $0 cap must be allowed:", id)
		}
	}
	if s.Available(ctx, free.ID, "gemma", 1000, 1000) {
		t.Fatal("per-minute limit not enforced")
	}
	now = now.Add(61 * time.Second)
	if _, ok := s.Reserve(ctx, "c", free.ID, "gemma", 1000, 1000); !ok {
		t.Fatal("minute window did not roll over")
	}
	now = now.Add(61 * time.Second)
	if s.Available(ctx, free.ID, "gemma", 1000, 1000) {
		t.Fatal("per-day limit not enforced")
	}
	if st, _ := s.Status(ctx, free); st.RequestsStartedToday != 3 {
		t.Fatalf("started today %d", st.RequestsStartedToday)
	}
	// A priced model still needs a cap above 0.
	paid := providerFixture()
	paid.DailyCapUSD = 0
	paid, _ = s.Put(ctx, paid, "paid-key-1234")
	if s.Available(ctx, paid.ID, "gemma", 1000, 1000) {
		t.Fatal("priced model ran with a $0 cap")
	}
}
