package store

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestCloudSpendIncrementsAtomicallyAndProviderCopies(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	p := domain.CloudProvider{ID: "cw", KeyCiphertext: []byte{1, 2}, Models: []domain.CloudModel{{LBModel: "gemma"}}}
	if err := s.PutCloudProvider(ctx, p); err != nil {
		t.Fatal(err)
	}
	p.KeyCiphertext[0] = 9
	p.Models[0].LBModel = "changed"
	copy, err := s.GetCloudProvider(ctx, "cw")
	if err != nil || copy.KeyCiphertext[0] != 1 || copy.Models[0].LBModel != "gemma" {
		t.Fatal("store retained caller slices")
	}
	list, _ := s.ListCloudProviders(ctx)
	list[0].KeyCiphertext[0] = 8
	copy, _ = s.GetCloudProvider(ctx, "cw")
	if copy.KeyCiphertext[0] != 1 {
		t.Fatal("list exposed store slices")
	}
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.AddCloudSpend(ctx, domain.CloudSpend{Day: "2026-11-18", ProviderID: "cw", SpentMicros: 3, GrantedMicros: 10, Requests: 1, PromptTokens: 9, CachedTokens: 4, CompletionTokens: 2})
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	spend, _ := s.GetCloudSpend(ctx, "2026-11-18", "cw")
	if spend.SpentMicros != 300 || spend.GrantedMicros != 1000 || spend.Requests != 100 || spend.PromptTokens != 900 || spend.CachedTokens != 400 || spend.CompletionTokens != 200 {
		t.Fatalf("lost increments: %+v", spend)
	}
	p.Enabled = false
	_ = s.PutCloudProvider(ctx, p)
	after, _ := s.GetCloudSpend(ctx, "2026-11-18", "cw")
	if after != spend {
		t.Fatal("disable lost spend")
	}
}
func TestCloudCatalogProviderCopies(t *testing.T) {
	s := NewMemoryStore()
	at := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	p := domain.CloudProvider{ID: "copy", CatalogAt: &at, Models: []domain.CloudModel{{PriceAt: &at}}, Catalog: []domain.CloudCatalogModel{{ProviderModel: "gemma", Pricing: []byte(`{"prompt":"1"}`), PriceAt: &at}}}
	if err := s.PutCloudProvider(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	p.Catalog[0].Pricing[0] = 'x'
	at = at.Add(time.Hour)
	for _, list := range []bool{false, true} {
		got, err := s.GetCloudProvider(context.Background(), p.ID)
		if err != nil {
			t.Fatal(err)
		}
		if list {
			rows, err := s.ListCloudProviders(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			got = rows[0]
		}
		if got.CatalogAt.Hour() != 12 || got.Models[0].PriceAt.Hour() != 12 || got.Catalog[0].PriceAt.Hour() != 12 || string(got.Catalog[0].Pricing) != `{"prompt":"1"}` {
			t.Fatal("store retained caller-owned catalog data")
		}
		*got.CatalogAt = at
		*got.Models[0].PriceAt = at
		*got.Catalog[0].PriceAt = at
		got.Catalog[0].Pricing[0] = 'z'
	}
}
func TestCloudProviderMigration(t *testing.T) {
	body, err := os.ReadFile(filepath.Join("..", "..", "migrations", "0043_cloud_providers.sql"))
	if err != nil {
		t.Fatal(err)
	}
	sql := strings.ToLower(string(body))
	for _, fragment := range []string{"set lock_timeout = '5s'", "create table if not exists cloud_providers", "body jsonb not null", "key_ciphertext bytea", "key_nonce bytea", "create table if not exists cloud_spend", "day date not null", "spent_micros bigint not null default 0", "granted_micros bigint not null default 0", "cached_tokens bigint", "primary key (day, provider_id)"} {
		if !strings.Contains(sql, fragment) {
			t.Fatalf("missing migration semantic %q", fragment)
		}
	}
}
