package cloudproviders

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"hash/fnv"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

const catalogInterval = 6 * time.Hour

type CatalogResult struct {
	Models   []domain.CloudCatalogModel `json:"models"`
	LBModels []string                   `json:"lb_models"`
}

// SetLBModels supplies a live inventory; the callback is never called with the
// service mutex held and discovery never runs on the scheduler path.
func (s *Service) SetLBModels(models func() []string) {
	s.mu.Lock()
	s.lbModels = models
	s.mu.Unlock()
}

func (s *Service) localModels() []string {
	s.mu.Lock()
	models := s.lbModels
	s.mu.Unlock()
	out := []string{}
	if models != nil {
		out = append(out, models()...)
	}
	sort.Strings(out)
	return out
}

func (s *Service) catalogSettings(ctx context.Context, id, key, baseURL string) (domain.CloudProvider, string, bool, error) {
	p, err := s.Get(ctx, id)
	exists := err == nil
	if err != nil && !(errors.Is(err, store.ErrNotFound) && baseURL != "" && key != "") {
		return p, "", exists, err
	}
	if baseURL != "" {
		u, err := url.Parse(baseURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
			return p, "", exists, errors.New("base_url must be an https URL without credentials, query or fragment")
		}
		p.ID, p.BaseURL = id, strings.TrimRight(baseURL, "/")
	}
	if key == "" {
		key, err = s.Key(p)
		if err != nil {
			return p, "", exists, err
		}
	}
	if strings.ContainsAny(key, "\r\n") {
		return p, "", exists, errors.New("invalid provider API key")
	}
	providerDefaults(&p)
	return p, key, exists, nil
}

func (s *Service) fetchCatalog(ctx context.Context, p domain.CloudProvider, key string) ([]domain.CloudCatalogModel, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(p.BaseURL, "/")+"/models", nil)
	if err != nil {
		return nil, errors.New("invalid provider base URL")
	}
	request.Header.Set("Authorization", "Bearer "+key)
	response, err := s.client.Do(request)
	if err != nil {
		return nil, errors.New("provider connection failed or timed out")
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, errors.New("provider returned an unsuccessful status")
	}
	var payload struct {
		Data []struct {
			ID            string          `json:"id"`
			ContextLength int             `json:"context_length"`
			ContextWindow int             `json:"context_window"`
			MaxModelLen   int             `json:"max_model_len"`
			Pricing       json.RawMessage `json:"pricing"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(&payload); err != nil {
		return nil, errors.New("provider returned invalid models JSON")
	}
	if payload.Data == nil {
		return nil, errors.New("provider returned invalid models JSON")
	}
	out := []domain.CloudCatalogModel{}
	seen := map[string]bool{}
	for _, m := range payload.Data {
		if m.ID == "" || strings.Contains(m.ID, key) || seen[m.ID] {
			continue
		}
		seen[m.ID] = true
		if bytes.Contains(m.Pricing, []byte(key)) {
			m.Pricing = nil
		}
		length := m.ContextLength
		if length <= 0 {
			length = m.ContextWindow
		}
		if length <= 0 {
			length = m.MaxModelLen
		}
		out = append(out, domain.CloudCatalogModel{ProviderModel: m.ID, ContextLength: max(0, length), ContextWindow: max(0, m.ContextWindow), MaxModelLen: max(0, m.MaxModelLen), Pricing: m.Pricing})
	}
	return out, nil
}

func (s *Service) discover(ctx context.Context, p domain.CloudProvider, key string) (CatalogResult, error) {
	lb := s.localModels()
	catalog, err := s.fetchCatalog(ctx, p, key)
	if err != nil {
		return CatalogResult{}, err
	}
	s.matchCatalog(lb, catalog)
	s.priceCatalog(ctx, p, catalog)
	return CatalogResult{Models: catalog, LBModels: lb}, nil
}

func (s *Service) matchCatalog(lb []string, catalog []domain.CloudCatalogModel) {
	ids := make([]string, len(catalog))
	for i := range catalog {
		ids[i] = catalog[i].ProviderModel
	}
	matches := matchModels(lb, ids)
	for i := range catalog {
		m := matches[catalog[i].ProviderModel]
		catalog[i].SuggestedLBModel, catalog[i].Confidence = m.LBModel, m.Confidence
	}
}

// Catalog caches only discovery data. Active mappings/prices and credentials
// remain untouched, including when a typed URL/key previews unsaved settings.
func (s *Service) Catalog(ctx context.Context, id, key, baseURL string) (CatalogResult, error) {
	p, key, exists, err := s.catalogSettings(ctx, id, key, baseURL)
	if err != nil {
		return CatalogResult{}, err
	}
	result, err := s.discover(ctx, p, key)
	if err != nil || !exists {
		return result, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	latest, err := s.store.GetCloudProvider(ctx, id)
	if err != nil {
		return CatalogResult{}, err
	}
	if !latest.UpdatedAt.Equal(p.UpdatedAt) {
		return CatalogResult{}, errors.New("provider changed during catalog fetch; retry")
	}
	now := s.now().UTC()
	latest.Catalog, latest.CatalogAt = result.Models, &now
	latest.CatalogBaseURL = p.BaseURL
	if err := s.store.PutCloudProvider(ctx, latest); err != nil {
		return CatalogResult{}, errors.New("provider catalog persistence failed")
	}
	s.providers[id] = cloneProvider(latest)
	return result, nil
}

func (s *Service) autoAdd(ctx context.Context, p domain.CloudProvider, key string) (domain.CloudProvider, error) {
	// Validate all caller configuration before making any outbound request, but
	// permit an empty mappings list that auto-add is about to populate.
	check := p
	if len(check.Models) == 0 {
		check.Models = []domain.CloudModel{{LBModel: "pending", ProviderModel: "pending"}}
	}
	if err := Validate(check); err != nil {
		return p, err
	}
	previous, err := s.Get(ctx, p.ID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return p, errors.New("provider persistence unavailable")
	}
	p.Catalog, p.CatalogAt = previous.Catalog, previous.CatalogAt
	p.CatalogBaseURL = previous.CatalogBaseURL
	origin := previous.CatalogBaseURL
	if origin == "" {
		origin = previous.BaseURL
	}
	if origin != p.BaseURL {
		p.Catalog, p.CatalogAt = nil, nil
	}
	if p.CatalogAt == nil {
		if key == "" {
			key, err = s.Key(previous)
			if err != nil {
				return p, err
			}
		}
		if strings.ContainsAny(key, "\r\n") {
			return p, errors.New("invalid provider API key")
		}
		p.Catalog, err = s.fetchCatalog(ctx, p, key)
		if err != nil {
			return p, err
		}
		now := s.now().UTC()
		p.CatalogAt = &now
		p.CatalogBaseURL = p.BaseURL
	}
	s.matchCatalog(s.localModels(), p.Catalog)
	s.priceCatalog(ctx, p, p.Catalog)
	mapped := map[string]bool{}
	for _, m := range p.Models {
		mapped[m.LBModel] = true
	}
	for _, c := range p.Catalog {
		if c.Confidence < .95 || mapped[c.SuggestedLBModel] {
			continue
		}
		source := c.PriceSource
		if source == "" {
			source = "manual"
		}
		p.Models = append(p.Models, domain.CloudModel{LBModel: c.SuggestedLBModel, ProviderModel: c.ProviderModel, ContextLimit: c.ContextLength, InputUSDPerM: c.InputUSDPerM, CachedUSDPerM: c.CachedUSDPerM, OutputUSDPerM: c.OutputUSDPerM, PriceSource: source, PriceAt: c.PriceAt, PriceError: c.PriceError, Quantization: c.Quantization, OpenRouterModel: c.OpenRouterModel})
		mapped[c.SuggestedLBModel] = true
	}
	return p, nil
}

// Refresh updates active unlocked prices after network work finishes. Compare
// the configuration version so a concurrent PUT/disable cannot be overwritten.
func (s *Service) Refresh(ctx context.Context, id string) (bool, error) {
	p, key, _, err := s.catalogSettings(ctx, id, "", "")
	if err != nil {
		return false, err
	}
	if !p.Enabled {
		return false, nil
	}
	result, err := s.discover(ctx, p, key)
	if err != nil {
		return false, err
	}
	// Several LB aliases may share a provider id but have independent locks,
	// quantizations or OpenRouter overrides. Price each distinct mapping before
	// taking the cache lock, rather than applying the first alias's settings to all.
	prices := make(map[string]domain.CloudCatalogModel, len(p.Models))
	seen := map[string]bool{}
	for _, m := range p.Models {
		duplicate := seen[m.ProviderModel]
		seen[m.ProviderModel] = true
		if m.PriceLocked {
			continue
		}
		found := false
		if !duplicate {
			for _, c := range result.Models {
				if c.ProviderModel == m.ProviderModel {
					prices[m.LBModel], found = c, true
					break
				}
			}
		}
		if !found {
			single := p
			single.Models = []domain.CloudModel{m}
			row := []domain.CloudCatalogModel{{ProviderModel: m.ProviderModel}}
			s.priceCatalog(ctx, single, row)
			prices[m.LBModel] = row[0]
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	latest, err := s.store.GetCloudProvider(ctx, id)
	if err != nil {
		return false, err
	}
	if !latest.UpdatedAt.Equal(p.UpdatedAt) || !bytes.Equal(latest.KeyCiphertext, p.KeyCiphertext) {
		return false, nil
	}
	oldModels := append([]domain.CloudModel(nil), latest.Models...)
	for i := range latest.Models {
		m := &latest.Models[i]
		if m.PriceLocked {
			continue
		}
		if c, ok := prices[m.LBModel]; ok {
			m.InputUSDPerM, m.CachedUSDPerM, m.OutputUSDPerM = c.InputUSDPerM, c.CachedUSDPerM, c.OutputUSDPerM
			m.PriceSource, m.PriceAt, m.PriceError, m.Quantization = c.PriceSource, c.PriceAt, c.PriceError, c.Quantization
		}
	}
	now := s.now().UTC()
	latest.Catalog, latest.CatalogAt = result.Models, &now
	latest.CatalogBaseURL = p.BaseURL
	changed := !reflect.DeepEqual(oldModels, latest.Models)
	if changed {
		latest.UpdatedAt = now
	}
	if err := s.store.PutCloudProvider(ctx, latest); err != nil {
		return false, errors.New("provider refresh persistence failed")
	}
	s.providers[id] = latest
	return changed, nil
}

func refreshJitter(id string) time.Duration {
	h := fnv.New32a()
	_, _ = h.Write([]byte(id))
	return time.Duration(h.Sum32()%300) * time.Second
}

// StartCatalogRefresh is tied to controller shutdown. Polling inventories once a
// minute is cheap; each enabled provider gets one catalog fetch per six hours,
// staggered by id. Failed fetches wait a full interval, avoiding retry storms.
func (s *Service) StartCatalogRefresh(ctx context.Context, apply func(context.Context) error) {
	s.refreshOnce.Do(func() { go s.catalogLoop(ctx, apply) })
}

func (s *Service) catalogLoop(ctx context.Context, apply func(context.Context) error) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	next := map[string]time.Time{}
	pendingApply := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		pendingApply = s.refreshDue(ctx, next) || pendingApply
		if pendingApply && apply != nil {
			pendingApply = apply(ctx) != nil
		}
	}
}

func (s *Service) refreshDue(ctx context.Context, next map[string]time.Time) bool {
	providers, err := s.store.ListCloudProviders(ctx)
	if err != nil {
		return false
	}
	now, changed := s.now(), false
	for _, p := range providers {
		if ctx.Err() != nil {
			break
		}
		if !p.Enabled {
			delete(next, p.ID)
			continue
		}
		due, ok := next[p.ID]
		if !ok {
			due = now.Add(refreshJitter(p.ID))
			if p.CatalogAt != nil && p.CatalogAt.Add(catalogInterval).After(now) {
				due = p.CatalogAt.Add(catalogInterval + refreshJitter(p.ID))
			}
		}
		// An explicit catalog fetch also postpones the next automatic fetch.
		if p.CatalogAt != nil {
			cachedDue := p.CatalogAt.Add(catalogInterval + refreshJitter(p.ID))
			if cachedDue.After(due) {
				due = cachedDue
			}
		}
		next[p.ID] = due
		if now.Before(due) {
			continue
		}
		updated, _ := s.Refresh(ctx, p.ID)
		changed = updated || changed
		next[p.ID] = s.now().Add(catalogInterval + refreshJitter(p.ID))
	}
	return changed
}
