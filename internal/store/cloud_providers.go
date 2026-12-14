package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"sort"

	"vram-governor/internal/domain"
)

type CloudProviderStore interface {
	ListCloudProviders(context.Context) ([]domain.CloudProvider, error)
	GetCloudProvider(context.Context, string) (domain.CloudProvider, error)
	PutCloudProvider(context.Context, domain.CloudProvider) error
	GetCloudSpend(context.Context, string, string) (domain.CloudSpend, error)
	AddCloudSpend(context.Context, domain.CloudSpend) (domain.CloudSpend, error)
}

var _ CloudProviderStore = (*MemoryStore)(nil)
var _ CloudProviderStore = (*PostgresWorkloadStore)(nil)

func cloneCloudProvider(p domain.CloudProvider) domain.CloudProvider {
	p.Models = append([]domain.CloudModel(nil), p.Models...)
	for i := range p.Models {
		if p.Models[i].PriceAt != nil {
			at := *p.Models[i].PriceAt
			p.Models[i].PriceAt = &at
		}
	}
	p.Catalog = append([]domain.CloudCatalogModel(nil), p.Catalog...)
	for i := range p.Catalog {
		p.Catalog[i].Pricing = append(json.RawMessage(nil), p.Catalog[i].Pricing...)
		if p.Catalog[i].PriceAt != nil {
			at := *p.Catalog[i].PriceAt
			p.Catalog[i].PriceAt = &at
		}
	}
	if p.CatalogAt != nil {
		at := *p.CatalogAt
		p.CatalogAt = &at
	}
	p.KeyCiphertext = append([]byte(nil), p.KeyCiphertext...)
	p.KeyNonce = append([]byte(nil), p.KeyNonce...)
	if p.KeySetAt != nil {
		t := *p.KeySetAt
		p.KeySetAt = &t
	}
	return p
}

func (m *MemoryStore) ListCloudProviders(ctx context.Context) ([]domain.CloudProvider, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rows := make([]domain.CloudProvider, 0, len(m.cloudProviders))
	for _, p := range m.cloudProviders {
		rows = append(rows, cloneCloudProvider(p))
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })
	return rows, nil
}
func (m *MemoryStore) GetCloudProvider(ctx context.Context, id string) (domain.CloudProvider, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.cloudProviders[id]
	if !ok {
		return p, ErrNotFound
	}
	return cloneCloudProvider(p), nil
}
func (m *MemoryStore) PutCloudProvider(ctx context.Context, p domain.CloudProvider) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cloudProviders == nil {
		m.cloudProviders = make(map[string]domain.CloudProvider)
	}
	m.cloudProviders[p.ID] = cloneCloudProvider(p)
	return nil
}
func (m *MemoryStore) GetCloudSpend(ctx context.Context, day, id string) (domain.CloudSpend, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s := m.cloudSpend[day+"/"+id]
	s.Day, s.ProviderID = day, id
	return s, nil
}
func (m *MemoryStore) AddCloudSpend(ctx context.Context, d domain.CloudSpend) (domain.CloudSpend, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cloudSpend == nil {
		m.cloudSpend = make(map[string]domain.CloudSpend)
	}
	s := m.cloudSpend[d.Day+"/"+d.ProviderID]
	s.Day, s.ProviderID = d.Day, d.ProviderID
	s.SpentMicros += d.SpentMicros
	s.GrantedMicros += d.GrantedMicros
	s.Requests += d.Requests
	s.PromptTokens += d.PromptTokens
	s.CachedTokens += d.CachedTokens
	s.CompletionTokens += d.CompletionTokens
	m.cloudSpend[d.Day+"/"+d.ProviderID] = s
	return s, nil
}

func scanCloudProvider(row interface{ Scan(...any) error }) (domain.CloudProvider, error) {
	var p domain.CloudProvider
	var body, ciphertext, nonce []byte
	var created, updated sql.NullTime
	err := row.Scan(&body, &ciphertext, &nonce, &created, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrNotFound
	}
	if err != nil {
		return p, err
	}
	if err = json.Unmarshal(body, &p); err != nil {
		return p, err
	}
	p.KeyCiphertext, p.KeyNonce, p.CreatedAt, p.UpdatedAt = ciphertext, nonce, created.Time, updated.Time
	return p, nil
}
func (p *PostgresWorkloadStore) ListCloudProviders(ctx context.Context) ([]domain.CloudProvider, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT body,key_ciphertext,key_nonce,created_at,updated_at FROM cloud_providers ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]domain.CloudProvider, 0)
	for rows.Next() {
		v, err := scanCloudProvider(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
func (p *PostgresWorkloadStore) GetCloudProvider(ctx context.Context, id string) (domain.CloudProvider, error) {
	return scanCloudProvider(p.db.QueryRowContext(ctx, `SELECT body,key_ciphertext,key_nonce,created_at,updated_at FROM cloud_providers WHERE id=$1`, id))
}
func (p *PostgresWorkloadStore) PutCloudProvider(ctx context.Context, v domain.CloudProvider) error {
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	_, err = p.db.ExecContext(ctx, `INSERT INTO cloud_providers(id,body,key_ciphertext,key_nonce,created_at,updated_at) VALUES($1,$2,$3,$4,$5,$6)
	ON CONFLICT(id) DO UPDATE SET body=EXCLUDED.body,key_ciphertext=EXCLUDED.key_ciphertext,key_nonce=EXCLUDED.key_nonce,updated_at=EXCLUDED.updated_at`, v.ID, body, v.KeyCiphertext, v.KeyNonce, v.CreatedAt, v.UpdatedAt)
	return err
}
func scanCloudSpend(row interface{ Scan(...any) error }, day, id string) (domain.CloudSpend, error) {
	s := domain.CloudSpend{Day: day, ProviderID: id}
	err := row.Scan(&s.SpentMicros, &s.GrantedMicros, &s.Requests, &s.PromptTokens, &s.CachedTokens, &s.CompletionTokens)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return s, err
}
func (p *PostgresWorkloadStore) GetCloudSpend(ctx context.Context, day, id string) (domain.CloudSpend, error) {
	return scanCloudSpend(p.db.QueryRowContext(ctx, `SELECT spent_micros,granted_micros,requests,prompt_tokens,cached_tokens,completion_tokens FROM cloud_spend WHERE day=$1 AND provider_id=$2`, day, id), day, id)
}
func (p *PostgresWorkloadStore) AddCloudSpend(ctx context.Context, d domain.CloudSpend) (domain.CloudSpend, error) {
	return scanCloudSpend(p.db.QueryRowContext(ctx, `INSERT INTO cloud_spend(day,provider_id,spent_micros,granted_micros,requests,prompt_tokens,cached_tokens,completion_tokens) VALUES($1,$2,$3,$4,$5,$6,$7,$8)
	ON CONFLICT(day,provider_id) DO UPDATE SET spent_micros=cloud_spend.spent_micros+EXCLUDED.spent_micros,
	granted_micros=cloud_spend.granted_micros+EXCLUDED.granted_micros,requests=cloud_spend.requests+EXCLUDED.requests,
	prompt_tokens=cloud_spend.prompt_tokens+EXCLUDED.prompt_tokens,cached_tokens=cloud_spend.cached_tokens+EXCLUDED.cached_tokens,completion_tokens=cloud_spend.completion_tokens+EXCLUDED.completion_tokens
	RETURNING spent_micros,granted_micros,requests,prompt_tokens,cached_tokens,completion_tokens`, d.Day, d.ProviderID, d.SpentMicros, d.GrantedMicros, d.Requests, d.PromptTokens, d.CachedTokens, d.CompletionTokens), d.Day, d.ProviderID)
}
