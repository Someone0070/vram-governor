package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"time"
)

// USD stores money as integer micro-USD, including prices per million tokens.
// Its JSON representation is a decimal dollar amount, without a float round trip.
type USD int64

const MicrosPerUSD int64 = 1_000_000

func (u USD) MarshalJSON() ([]byte, error) {
	n := big.NewInt(int64(u))
	negative := n.Sign() < 0
	n.Abs(n)
	whole, fraction := new(big.Int), new(big.Int)
	whole.QuoRem(n, big.NewInt(MicrosPerUSD), fraction)
	s := whole.String()
	if fraction.Sign() != 0 {
		s += "." + strings.TrimRight(fmt.Sprintf("%06d", fraction.Int64()), "0")
	}
	if negative {
		s = "-" + s
	}
	return []byte(s), nil
}

func (u *USD) UnmarshalJSON(b []byte) error {
	if bytes.Equal(b, []byte("null")) || !json.Valid(b) || len(b) > 40 || len(b) == 0 || b[0] == '"' {
		return fmt.Errorf("USD must be a number with at most six decimal places")
	}
	r, ok := new(big.Rat).SetString(string(b))
	if !ok {
		return fmt.Errorf("invalid USD amount")
	}
	r.Mul(r, big.NewRat(MicrosPerUSD, 1))
	if !r.IsInt() || !r.Num().IsInt64() {
		return fmt.Errorf("USD amount is out of range or has more than six decimal places")
	}
	*u = USD(r.Num().Int64())
	return nil
}

type CloudModel struct {
	LBModel         string     `json:"lb_model"`
	ProviderModel   string     `json:"provider_model"`
	InputUSDPerM    USD        `json:"input_usd_per_m"`
	CachedUSDPerM   USD        `json:"cached_usd_per_m"`
	OutputUSDPerM   USD        `json:"output_usd_per_m"`
	ContextLimit    int        `json:"context_limit"`
	OpenRouterModel string     `json:"openrouter_model,omitempty"`
	PriceSource     string     `json:"price_source"`
	PriceAt         *time.Time `json:"price_at,omitempty"`
	PriceLocked     bool       `json:"price_locked,omitempty"`
	PriceError      string     `json:"price_error,omitempty"`
	Quantization    string     `json:"quantization,omitempty"`
	// Disabled keeps the mapping and prices but routes nothing to this model.
	Disabled bool `json:"disabled,omitempty"`
}

type CloudPricingSource struct {
	OpenRouterProvider string `json:"openrouter_provider,omitempty"`
}

// CloudCatalogModel retains discovery metadata separately from active mappings.
type CloudCatalogModel struct {
	ProviderModel    string          `json:"provider_model"`
	ContextLength    int             `json:"context_length"`
	ContextWindow    int             `json:"context_window,omitempty"`
	MaxModelLen      int             `json:"max_model_len,omitempty"`
	Pricing          json.RawMessage `json:"pricing,omitempty"`
	SuggestedLBModel string          `json:"suggested_lb_model,omitempty"`
	Confidence       float64         `json:"confidence"`
	InputUSDPerM     USD             `json:"input_usd_per_m"`
	CachedUSDPerM    USD             `json:"cached_usd_per_m"`
	OutputUSDPerM    USD             `json:"output_usd_per_m"`
	OpenRouterModel  string          `json:"openrouter_model,omitempty"`
	PriceSource      string          `json:"price_source"`
	PriceAt          *time.Time      `json:"price_at,omitempty"`
	PriceError       string          `json:"price_error,omitempty"`
	Quantization     string          `json:"quantization,omitempty"`
}

type CloudProvider struct {
	ID          string       `json:"id"`
	Label       string       `json:"label"`
	BaseURL     string       `json:"base_url"`
	Enabled     bool         `json:"enabled"`
	Slots       int          `json:"slots"`
	Models      []CloudModel `json:"models"`
	DailyCapUSD USD          `json:"daily_cap_usd"`
	// Request quotas (free tiers): 0 means no limit. The day is the UTC day.
	RequestsPerMinute int                 `json:"requests_per_minute,omitempty"`
	RequestsPerDay    int                 `json:"requests_per_day,omitempty"`
	KeyLast4          string              `json:"key_last4"`
	KeySetAt          *time.Time          `json:"key_set_at,omitempty"`
	KeyCiphertext     []byte              `json:"-"`
	KeyNonce          []byte              `json:"-"`
	CreatedAt         time.Time           `json:"created_at"`
	UpdatedAt         time.Time           `json:"updated_at"`
	PricingSource     CloudPricingSource  `json:"pricing_source"`
	Catalog           []CloudCatalogModel `json:"catalog,omitempty"`
	CatalogAt         *time.Time          `json:"catalog_at,omitempty"`
	CatalogBaseURL    string              `json:"catalog_base_url,omitempty"`
}

type CloudSpend struct {
	Day              string `json:"day"`
	ProviderID       string `json:"provider_id"`
	SpentMicros      int64  `json:"spent_micros"`
	GrantedMicros    int64  `json:"granted_micros"`
	Requests         int64  `json:"requests"`
	PromptTokens     int64  `json:"prompt_tokens"`
	CachedTokens     int64  `json:"cached_tokens"`
	CompletionTokens int64  `json:"completion_tokens"`
}

// CloudCost rounds up once, after summing all three token classes.
func CloudCost(model CloudModel, prompt, cached, completion int64) (int64, error) {
	if prompt < 0 || cached < 0 || completion < 0 || model.InputUSDPerM < 0 || model.CachedUSDPerM < 0 || model.OutputUSDPerM < 0 {
		return 0, fmt.Errorf("negative cloud usage or price")
	}
	cached = min(cached, prompt)
	sum := new(big.Int)
	for _, pair := range [][2]int64{{prompt - cached, int64(model.InputUSDPerM)}, {cached, int64(model.CachedUSDPerM)}, {completion, int64(model.OutputUSDPerM)}} {
		sum.Add(sum, new(big.Int).Mul(big.NewInt(pair[0]), big.NewInt(pair[1])))
	}
	sum.Add(sum, big.NewInt(MicrosPerUSD-1)).Quo(sum, big.NewInt(MicrosPerUSD))
	if !sum.IsInt64() {
		return 0, fmt.Errorf("cloud cost exceeds the micro-USD range")
	}
	return sum.Int64(), nil
}
