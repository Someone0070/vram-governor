package store

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

type cloudSQLDriver struct {
	t        *testing.T
	provider domain.CloudProvider
	spend    domain.CloudSpend
}
type cloudSQLConn struct{ state *cloudSQLDriver }

func (d *cloudSQLDriver) Open(string) (driver.Conn, error) { return &cloudSQLConn{state: d}, nil }
func (*cloudSQLConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (*cloudSQLConn) Close() error              { return nil }
func (*cloudSQLConn) Begin() (driver.Tx, error) { return nil, errors.New("unexpected transaction") }
func (c *cloudSQLConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if !strings.Contains(q, "INSERT INTO cloud_providers") || !strings.Contains(q, "ON CONFLICT(id) DO UPDATE") {
		c.state.t.Fatal("provider upsert SQL missing", q)
	}
	body := args[1].Value.([]byte)
	if bytes.Contains(body, c.state.provider.KeyCiphertext) || strings.Contains(string(body), "key_nonce") {
		c.state.t.Fatal("encrypted bytes leaked into provider JSON")
	}
	var p domain.CloudProvider
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, err
	}
	p.KeyCiphertext = args[2].Value.([]byte)
	p.KeyNonce = args[3].Value.([]byte)
	p.CreatedAt = args[4].Value.(time.Time)
	p.UpdatedAt = args[5].Value.(time.Time)
	c.state.provider = p
	return driver.RowsAffected(1), nil
}
func (c *cloudSQLConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(q, "FROM cloud_providers") {
		body, _ := json.Marshal(c.state.provider)
		values := [][]driver.Value{{body, c.state.provider.KeyCiphertext, c.state.provider.KeyNonce, c.state.provider.CreatedAt, c.state.provider.UpdatedAt}}
		if len(args) > 0 && args[0].Value != c.state.provider.ID {
			values = nil
		}
		return &fakePGRows{columns: []string{"body", "key_ciphertext", "key_nonce", "created_at", "updated_at"}, values: values}, nil
	}
	if strings.Contains(q, "INSERT INTO cloud_spend") {
		for _, field := range []string{"spent_micros", "granted_micros", "requests", "prompt_tokens", "cached_tokens", "completion_tokens"} {
			if !strings.Contains(q, field+"=cloud_spend."+field+"+EXCLUDED."+field) {
				c.state.t.Fatalf("non-atomic increment of %s", field)
			}
		}
		s := &c.state.spend
		s.SpentMicros += args[2].Value.(int64)
		s.GrantedMicros += args[3].Value.(int64)
		s.Requests += args[4].Value.(int64)
		s.PromptTokens += args[5].Value.(int64)
		s.CachedTokens += args[6].Value.(int64)
		s.CompletionTokens += args[7].Value.(int64)
	}
	s := c.state.spend
	return &fakePGRows{columns: []string{"spent_micros", "granted_micros", "requests", "prompt_tokens", "cached_tokens", "completion_tokens"}, values: [][]driver.Value{{s.SpentMicros, s.GrantedMicros, s.Requests, s.PromptTokens, s.CachedTokens, s.CompletionTokens}}}, nil
}
func TestCloudPostgresRoundtripAndAtomicIncrementSQL(t *testing.T) {
	p := domain.CloudProvider{ID: "cw", BaseURL: "https://example.invalid/v1", KeyCiphertext: []byte{7, 8, 9}, KeyNonce: []byte{1, 2, 3}, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(), Models: []domain.CloudModel{{LBModel: "gemma", InputUSDPerM: 340000}}}
	at := p.UpdatedAt
	p.Models[0].PriceSource, p.Models[0].PriceAt, p.Models[0].PriceLocked = "openrouter", &at, true
	p.Models[0].OpenRouterModel, p.Models[0].Quantization, p.Models[0].PriceError = "google/gemma", "fp4", "last lookup failed"
	p.PricingSource.OpenRouterProvider = "CoreWeave"
	p.CatalogAt, p.CatalogBaseURL = &at, p.BaseURL
	p.Catalog = []domain.CloudCatalogModel{{ProviderModel: "google/gemma", ContextLength: 8192, Pricing: json.RawMessage(`{"prompt":"0.00000034"}`), InputUSDPerM: 340000, PriceAt: &at, PriceSource: "openrouter"}}
	state := &cloudSQLDriver{t: t, provider: p}
	name := fmt.Sprintf("cloud-contract-%d", fakePGSeq.Add(1))
	sql.Register(name, state)
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := &PostgresWorkloadStore{db: db}
	ctx := context.Background()
	if err := s.PutCloudProvider(ctx, p); err != nil {
		t.Fatal(err)
	}
	for _, list := range []bool{false, true} {
		var got domain.CloudProvider
		if list {
			all, err := s.ListCloudProviders(ctx)
			if err != nil || len(all) != 1 {
				t.Fatal("list", err)
			}
			got = all[0]
		} else {
			got, err = s.GetCloudProvider(ctx, p.ID)
			if err != nil {
				t.Fatal(err)
			}
		}
		if got.ID != p.ID || !bytes.Equal(got.KeyCiphertext, p.KeyCiphertext) || got.Models[0].InputUSDPerM != 340000 {
			t.Fatal("postgres provider roundtrip changed values")
		}
		if !reflect.DeepEqual(got.Models, p.Models) || !reflect.DeepEqual(got.Catalog, p.Catalog) || got.CatalogAt == nil || !got.CatalogAt.Equal(at) || got.PricingSource != p.PricingSource || got.CatalogBaseURL != p.BaseURL {
			t.Fatal("provider JSON lost catalog/pricing metadata")
		}
	}
	if _, err := s.GetCloudProvider(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("not found = %v", err)
	}
	for i := 0; i < 2; i++ {
		_, err = s.AddCloudSpend(ctx, domain.CloudSpend{Day: "2026-11-18", ProviderID: p.ID, SpentMicros: 374, Requests: 1, PromptTokens: 1000, CachedTokens: 400, CompletionTokens: 200})
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.GetCloudSpend(ctx, "2026-11-18", p.ID)
	if err != nil || got.SpentMicros != 748 || got.Requests != 2 || got.CachedTokens != 800 {
		t.Fatalf("postgres spend roundtrip: %+v %v", got, err)
	}
}
