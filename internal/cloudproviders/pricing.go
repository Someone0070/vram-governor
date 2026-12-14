package cloudproviders

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"

	"vram-governor/internal/domain"
)

func providerDefaults(p *domain.CloudProvider) {
	u, _ := url.Parse(p.BaseURL)
	// OpenRouter's provider_name for hosts we know; others are priced by hand.
	known := map[string]string{"api.inference.wandb.ai": "CoreWeave", "api.deepinfra.com": "DeepInfra"}
	if u != nil && p.PricingSource.OpenRouterProvider == "" {
		p.PricingSource.OpenRouterProvider = known[strings.ToLower(u.Hostname())]
	}
	for i := range p.Models {
		if p.Models[i].PriceSource == "" {
			p.Models[i].PriceSource = "manual"
		}
	}
}

var decimalPrice = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+)?$`)
var routerModelID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]*/[a-zA-Z0-9][a-zA-Z0-9._:-]*$`)

func validOpenRouterModel(id string) bool { return len(id) <= 256 && routerModelID.MatchString(id) }

// tokenPrice converts USD/token to micro-USD per million tokens in one exact
// rational operation. Sub-micro prices are rejected rather than silently rounded.
func tokenPrice(value string) (domain.USD, error) {
	if len(value) > 80 || !decimalPrice.MatchString(value) {
		return 0, errors.New("invalid pricing decimal")
	}
	r, ok := new(big.Rat).SetString(value)
	if !ok {
		return 0, errors.New("invalid pricing decimal")
	}
	r.Mul(r, big.NewRat(1_000_000_000_000, 1))
	if !r.IsInt() || !r.Num().IsInt64() {
		return 0, errors.New("price exceeds micro-USD precision or range")
	}
	return domain.USD(r.Num().Int64()), nil
}

func openRouterModel(providerModel, lb string) string {
	if strings.Contains(providerModel, "/") {
		id := strings.ToLower(providerModel)
		if validOpenRouterModel(id) {
			return id
		}
		return ""
	}
	n := normalizeModel(lb)
	family := ""
	switch {
	case strings.HasPrefix(n, "gemma-"):
		family = "google"
	case strings.HasPrefix(n, "qwen"):
		family = "qwen"
	case strings.HasPrefix(n, "llama-"):
		family = "meta-llama"
	case strings.HasPrefix(n, "glm-"):
		family = "z-ai"
	case strings.HasPrefix(n, "deepseek-"):
		family = "deepseek"
	case strings.HasPrefix(n, "mistral-") || strings.HasPrefix(n, "mixtral-"):
		family = "mistralai"
	}
	if family == "" {
		return ""
	}
	// OpenRouter retains decimal family versions, e.g. qwen3.8 / llama-3.1.
	slug := strings.ToLower(strings.TrimSpace(lb))
	slug = strings.NewReplacer("_", "-", " ", "-").Replace(slug)
	for {
		next := quantSuffix.ReplaceAllString(slug, "")
		if next == slug {
			break
		}
		slug = next
	}
	if strings.HasPrefix(slug, "llama-") && strings.HasSuffix(slug, "-it") {
		slug = strings.TrimSuffix(slug, "-it") + "-instruct"
	}
	return family + "/" + slug
}

type endpointPrice struct {
	ProviderName  string          `json:"provider_name"`
	Tag           string          `json:"tag"`
	ContextLength int             `json:"context_length"`
	Quantization  string          `json:"quantization"`
	Status        json.RawMessage `json:"status"`
	Pricing       struct {
		Prompt     string  `json:"prompt"`
		Completion string  `json:"completion"`
		Cache      *string `json:"input_cache_read"`
	} `json:"pricing"`
}

func endpointOnline(status json.RawMessage) bool {
	s := strings.ToLower(strings.Trim(string(status), `"`))
	return s == "" || s == "null" || s == "0" || s == "online" || s == "active" || s == "ok"
}

func (s *Service) lookupPrice(ctx context.Context, provider, model, quantization string) (endpointPrice, error) {
	var zero endpointPrice
	if !validOpenRouterModel(model) {
		return zero, errors.New("OpenRouter model id is unavailable")
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, s.pricingURL+"/"+model+"/endpoints", nil)
	if err != nil || request.URL.User != nil || request.URL.Hostname() == "" || request.URL.RawQuery != "" || request.URL.Fragment != "" || (request.URL.Scheme != "https" && request.URL.Scheme != "http") {
		return zero, errors.New("invalid OpenRouter pricing URL")
	}
	// Public endpoint: never copy a provider Authorization header or API key.
	publicClient := *s.client
	publicClient.Jar = nil
	response, err := publicClient.Do(request)
	if err != nil {
		return zero, errors.New("OpenRouter pricing connection failed or timed out")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return zero, errors.New("OpenRouter pricing returned an unsuccessful status")
	}
	var result struct {
		Data struct {
			Endpoints []endpointPrice `json:"endpoints"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(&result); err != nil {
		return zero, errors.New("OpenRouter returned invalid pricing JSON")
	}
	var matches []endpointPrice
	for _, e := range result.Data.Endpoints {
		if strings.EqualFold(e.ProviderName, provider) && endpointOnline(e.Status) && (quantization == "" || strings.EqualFold(e.Quantization, quantization)) {
			matches = append(matches, e)
		}
	}
	// Multiple variants must have a stable choice; a known quantization is pinned.
	sort.Slice(matches, func(i, j int) bool { return matches[i].Tag < matches[j].Tag })
	if len(matches) == 0 {
		return zero, errors.New("OpenRouter provider endpoint is unavailable")
	}
	return matches[0], nil
}

func (s *Service) priceCatalog(ctx context.Context, p domain.CloudProvider, catalog []domain.CloudCatalogModel) {
	providerDefaults(&p)
	// A model id can occur multiple times in provider catalogs. Fetch public
	// endpoints once for each model/quantization in this refresh.
	type lookup struct {
		endpoint endpointPrice
		err      error
	}
	cache := map[string]lookup{}
	for i := range catalog {
		c := &catalog[i]
		// Prefer an active mapping, then the last catalog price on failed lookup.
		for _, old := range p.Catalog {
			if old.ProviderModel == c.ProviderModel {
				copyCatalogPrice(c, old)
				break
			}
		}
		locked := false
		lb := c.SuggestedLBModel
		for _, m := range p.Models {
			if m.ProviderModel != c.ProviderModel {
				continue
			}
			c.InputUSDPerM, c.CachedUSDPerM, c.OutputUSDPerM = m.InputUSDPerM, m.CachedUSDPerM, m.OutputUSDPerM
			c.PriceSource, c.PriceAt, c.Quantization, c.OpenRouterModel = m.PriceSource, m.PriceAt, m.Quantization, m.OpenRouterModel
			c.PriceError, locked, lb = m.PriceError, m.PriceLocked, m.LBModel
			break
		}
		if locked {
			c.PriceError = ""
			continue
		}
		if p.PricingSource.OpenRouterProvider == "" {
			continue
		}
		model := c.OpenRouterModel
		if model == "" {
			model = openRouterModel(c.ProviderModel, lb)
		}
		key := model + "|" + c.Quantization
		v, ok := cache[key]
		if !ok {
			v.endpoint, v.err = s.lookupPrice(ctx, p.PricingSource.OpenRouterProvider, model, c.Quantization)
			cache[key] = v
		}
		if v.err != nil {
			c.PriceError = v.err.Error()
			continue
		}
		input, err := tokenPrice(v.endpoint.Pricing.Prompt)
		output, err2 := tokenPrice(v.endpoint.Pricing.Completion)
		cached, err3 := input, error(nil)
		if v.endpoint.Pricing.Cache != nil {
			cached, err3 = tokenPrice(*v.endpoint.Pricing.Cache)
		}
		if err != nil || err2 != nil || err3 != nil {
			c.PriceError = "OpenRouter returned invalid token prices"
			continue
		}
		now := s.now().UTC()
		c.InputUSDPerM, c.CachedUSDPerM, c.OutputUSDPerM = input, cached, output
		c.PriceSource, c.PriceAt, c.PriceError, c.Quantization = "openrouter", &now, "", v.endpoint.Quantization
		if c.ContextLength == 0 {
			c.ContextLength = max(0, v.endpoint.ContextLength)
		}
	}
}

func copyCatalogPrice(dst *domain.CloudCatalogModel, src domain.CloudCatalogModel) {
	dst.InputUSDPerM, dst.CachedUSDPerM, dst.OutputUSDPerM = src.InputUSDPerM, src.CachedUSDPerM, src.OutputUSDPerM
	dst.PriceSource, dst.PriceAt, dst.PriceError, dst.Quantization = src.PriceSource, src.PriceAt, src.PriceError, src.Quantization
	dst.OpenRouterModel = src.OpenRouterModel
}
