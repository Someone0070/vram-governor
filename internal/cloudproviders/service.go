// Package cloudproviders manages encrypted credentials and controller-local,
// in-flight spend reservations. Durable spend is authoritative in the store.
package cloudproviders

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

var ErrSecretsNotConfigured = errors.New("VRAM_SECRETS_KEY is not configured on the controller")
var validID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

type Cipher struct{ aead cipher.AEAD }

func NewCipher(encoded string) (*Cipher, error) {
	if encoded == "" {
		return nil, ErrSecretsNotConfigured
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(key) != 32 {
		return nil, errors.New("VRAM_SECRETS_KEY must be base64 of 32 bytes")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, errors.New("could not initialize controller secrets")
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errors.New("could not initialize controller secrets")
	}
	return &Cipher{aead: aead}, nil
}
func (c *Cipher) Encrypt(id, key string) ([]byte, []byte, error) {
	if c == nil {
		return nil, nil, ErrSecretsNotConfigured
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, nil, errors.New("could not encrypt provider key")
	}
	return c.aead.Seal(nil, nonce, []byte(key), []byte(id)), nonce, nil
}
func (c *Cipher) Decrypt(id string, ciphertext, nonce []byte) (string, error) {
	if c == nil {
		return "", ErrSecretsNotConfigured
	}
	if len(nonce) != c.aead.NonceSize() {
		return "", errors.New("provider key cannot be decrypted")
	}
	plain, err := c.aead.Open(nil, nonce, ciphertext, []byte(id))
	if err != nil {
		return "", errors.New("provider key cannot be decrypted")
	}
	return string(plain), nil
}

type providerPause struct {
	until  time.Time
	reason string
}

// Pause keeps a provider out of admissions until a time, after an account
// error (401/402/403). Its route stays, so it comes back by itself.
func (s *Service) Pause(id, reason string, until time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.paused == nil {
		s.paused = make(map[string]providerPause)
	}
	s.paused[id] = providerPause{until, reason}
}

// pausedLocked: caller holds s.mu.
func (s *Service) pausedLocked(id string) (string, bool) {
	p, ok := s.paused[id]
	if !ok || !s.now().Before(p.until) {
		delete(s.paused, id)
		return "", false
	}
	return fmt.Sprintf("%s; paused until %s UTC", p.reason, p.until.UTC().Format("15:04")), true
}

// underRequestLimitsLocked: caller holds s.mu.
func (s *Service) underRequestLimitsLocked(p domain.CloudProvider) bool {
	now := s.now()
	if p.RequestsPerMinute > 0 {
		recent := s.starts[p.ID][:0]
		for _, at := range s.starts[p.ID] {
			if now.Sub(at) < time.Minute {
				recent = append(recent, at)
			}
		}
		if s.starts == nil {
			s.starts = make(map[string][]time.Time)
		}
		s.starts[p.ID] = recent
		if len(recent) >= p.RequestsPerMinute {
			return false
		}
	}
	if p.RequestsPerDay > 0 && s.dayStarts[now.UTC().Format("2006-01-02")+"|"+p.ID] >= p.RequestsPerDay {
		return false
	}
	return true
}

func (s *Service) countStartLocked(id string) {
	now := s.now()
	if s.starts == nil {
		s.starts = make(map[string][]time.Time)
	}
	s.starts[id] = append(s.starts[id], now)
	day := now.UTC().Format("2006-01-02")
	if s.dayStarts == nil {
		s.dayStarts = make(map[string]int)
	}
	for k := range s.dayStarts {
		if !strings.HasPrefix(k, day+"|") {
			delete(s.dayStarts, k)
		}
	}
	s.dayStarts[day+"|"+id]++
}

type cachedSpend struct {
	v  domain.CloudSpend
	at time.Time
}

type reservation struct {
	provider string
	micros   int64
	model    domain.CloudModel
	started  time.Time
	failure  string // set by NoteFailure before the release
	retried  bool
}

// RequestLog is one finished cloud request, for the farm's live view.
type RequestLog struct {
	At               time.Time `json:"at"`
	LBModel          string    `json:"lb_model"`
	ProviderModel    string    `json:"provider_model"`
	Status           string    `json:"status"` // ok, retried, failed, cancelled
	PromptTokens     int64     `json:"prompt_tokens"`
	CachedTokens     int64     `json:"cached_tokens"`
	CompletionTokens int64     `json:"completion_tokens"`
	CostMicros       int64     `json:"cost_micros"`
	DurationMS       int64     `json:"duration_ms"`
	Error            string    `json:"error,omitempty"`
}

const recentRequests = 50

// logLocked: caller holds s.mu.
func (s *Service) logLocked(provider string, entry RequestLog) {
	list := append([]RequestLog{entry}, s.recent[provider]...)
	if len(list) > recentRequests {
		list = list[:recentRequests]
	}
	s.recent[provider] = list
}

type Service struct {
	store        store.CloudProviderStore
	cipher       *Cipher
	cipherErr    error
	client       *http.Client
	mu           sync.Mutex
	reservations map[string]reservation
	now          func() time.Time
	// This controller is the only writer of providers and spend, so admission
	// reads them from memory: querying Postgres for every waiting job on every
	// scheduler pass is what made the controller CPU-bound (2026-11-18).
	providers   map[string]domain.CloudProvider
	recent      map[string][]RequestLog // newest first, in memory only
	paused      map[string]providerPause
	starts      map[string][]time.Time // admissions in the last minute, per provider
	dayStarts   map[string]int         // admissions today (UTC), per provider; key day|id
	spend       map[string]cachedSpend // day + "|" + provider id; re-read after 15 s so a manual SQL fix shows
	lbModels    func() []string
	refreshOnce sync.Once
	pricingURL  string
}

func New(backing store.CloudProviderStore, client *http.Client) *Service {
	c, err := NewCipher(os.Getenv("VRAM_SECRETS_KEY"))
	transportClient := http.Client{}
	if client != nil {
		transportClient = *client
	}
	transportClient.Timeout = 10 * time.Second
	// Do not forward credentials through redirects, including to another host.
	transportClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	pricingURL := os.Getenv("VRAM_OPENROUTER_PRICING_URL")
	if pricingURL == "" {
		pricingURL = "https://openrouter.ai/api/v1/models"
	}
	return &Service{store: backing, cipher: c, cipherErr: err, client: &transportClient, reservations: make(map[string]reservation), now: time.Now, providers: make(map[string]domain.CloudProvider), recent: make(map[string][]RequestLog), spend: make(map[string]cachedSpend), pricingURL: strings.TrimRight(pricingURL, "/")}
}

func (s *Service) Key(p domain.CloudProvider) (string, error) {
	if s.cipherErr != nil {
		return "", s.cipherErr
	}
	if len(p.KeyCiphertext) == 0 {
		return "", errors.New("provider has no API key")
	}
	return s.cipher.Decrypt(p.ID, p.KeyCiphertext, p.KeyNonce)
}
func (s *Service) Ready(p domain.CloudProvider) (bool, string) {
	if !p.Enabled {
		return false, "provider is disabled"
	}
	if err := Validate(p); err != nil {
		return false, err.Error()
	}
	if _, err := s.Key(p); err != nil {
		return false, err.Error()
	}
	return true, ""
}
func (s *Service) List(ctx context.Context) ([]domain.CloudProvider, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list, err := s.store.ListCloudProviders(ctx)
	if err == nil {
		for i := range list {
			providerDefaults(&list[i])
		}
		s.providers = make(map[string]domain.CloudProvider, len(list))
		s.spend = make(map[string]cachedSpend)
		for _, p := range list {
			s.providers[p.ID] = cloneProvider(p)
		}
	}
	return list, err
}

// providerLocked and spendLocked: caller holds s.mu.
func (s *Service) providerLocked(ctx context.Context, id string) (domain.CloudProvider, error) {
	if p, ok := s.providers[id]; ok {
		return p, nil
	}
	p, err := s.store.GetCloudProvider(ctx, id)
	if err == nil {
		s.providers[id] = p
	}
	return p, err
}
func (s *Service) spendLocked(ctx context.Context, day, id string) (domain.CloudSpend, error) {
	key := day + "|" + id
	if c, ok := s.spend[key]; ok && s.now().Sub(c.at) < 15*time.Second {
		return c.v, nil
	}
	v, err := s.store.GetCloudSpend(ctx, day, id)
	if err == nil {
		for k := range s.spend {
			if !strings.HasPrefix(k, day+"|") {
				delete(s.spend, k) // keep only today's rows
			}
		}
		s.spend[key] = cachedSpend{v, s.now()}
	}
	return v, err
}
func (s *Service) recordSpendLocked(v domain.CloudSpend) {
	if v.Day != "" && v.ProviderID != "" {
		s.spend[v.Day+"|"+v.ProviderID] = cachedSpend{v, s.now()}
	}
}
func (s *Service) Get(ctx context.Context, id string) (domain.CloudProvider, error) {
	p, err := s.store.GetCloudProvider(ctx, id)
	providerDefaults(&p)
	return p, err
}

func Validate(p domain.CloudProvider) error {
	if !validID.MatchString(p.ID) {
		return errors.New("id must contain 1..64 letters, digits, underscores or hyphens")
	}
	u, err := url.Parse(p.BaseURL)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Opaque != "" {
		return errors.New("base_url must be an https URL without credentials, query or fragment")
	}
	if p.Slots < 1 || p.Slots > 64 {
		return errors.New("slots must be between 1 and 64")
	}
	if p.RequestsPerMinute < 0 || p.RequestsPerDay < 0 {
		return errors.New("request limits must be 0 (no limit) or more")
	}
	if p.DailyCapUSD < 0 || p.DailyCapUSD > domain.USD(math.MaxInt64-100*domain.MicrosPerUSD) {
		return errors.New("daily_cap_usd is out of range")
	}
	seen := make(map[string]bool)
	if len(p.Models) == 0 {
		return errors.New("at least one model is required")
	}
	for _, m := range p.Models {
		if strings.TrimSpace(m.LBModel) == "" || seen[m.LBModel] {
			return errors.New("every lb_model must be non-empty and unique")
		}
		seen[m.LBModel] = true
		if strings.TrimSpace(m.ProviderModel) == "" {
			return errors.New("provider_model is required")
		}
		if m.InputUSDPerM < 0 || m.CachedUSDPerM < 0 || m.OutputUSDPerM < 0 {
			return errors.New("model prices must be non-negative")
		}
		if m.ContextLimit < 0 {
			return errors.New("context_limit must be non-negative (0 means unspecified)")
		}
		if m.PriceSource != "" && m.PriceSource != "manual" && m.PriceSource != "openrouter" {
			return errors.New("price_source must be manual or openrouter")
		}
		if m.OpenRouterModel != "" && !validOpenRouterModel(m.OpenRouterModel) {
			return errors.New("openrouter_model must be author/slug")
		}
	}
	return nil
}

func (s *Service) Put(ctx context.Context, p domain.CloudProvider, key string) (domain.CloudProvider, error) {
	return s.PutWithAutoAdd(ctx, p, key, false)
}

func (s *Service) PutWithAutoAdd(ctx context.Context, p domain.CloudProvider, key string, autoAdd bool) (domain.CloudProvider, error) {
	p = cloneProvider(p)
	providerDefaults(&p)
	if autoAdd {
		var err error
		p, err = s.autoAdd(ctx, p, key)
		if err != nil {
			return domain.CloudProvider{}, err
		}
	}
	if err := Validate(p); err != nil {
		return p, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	previous, err := s.store.GetCloudProvider(ctx, p.ID)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return domain.CloudProvider{}, errors.New("provider persistence unavailable")
	}
	p.KeyCiphertext, p.KeyNonce, p.KeyLast4, p.KeySetAt, p.CreatedAt = previous.KeyCiphertext, previous.KeyNonce, previous.KeyLast4, previous.KeySetAt, previous.CreatedAt
	// Catalog is controller-owned cache, never replaced by a PUT request.
	if !autoAdd || p.CatalogAt == nil {
		p.Catalog, p.CatalogAt = previous.Catalog, previous.CatalogAt
		p.CatalogBaseURL = previous.CatalogBaseURL
		origin := previous.CatalogBaseURL
		if origin == "" {
			origin = previous.BaseURL
		}
		if origin != p.BaseURL {
			p.Catalog, p.CatalogAt, p.CatalogBaseURL = nil, nil, ""
		}
	}
	now := s.now().UTC()
	p.UpdatedAt = now
	if p.CreatedAt.IsZero() {
		p.CreatedAt = now
	}
	if key != "" {
		if s.cipherErr != nil {
			return domain.CloudProvider{}, s.cipherErr
		}
		if len(key) < 4 || strings.ContainsAny(key, "\r\n") {
			return domain.CloudProvider{}, errors.New("invalid provider API key")
		}
		p.KeyCiphertext, p.KeyNonce, err = s.cipher.Encrypt(p.ID, key)
		if err != nil {
			return domain.CloudProvider{}, err
		}
		p.KeyLast4, p.KeySetAt = key[len(key)-4:], &now
	}
	if err := s.store.PutCloudProvider(ctx, p); err != nil {
		return domain.CloudProvider{}, errors.New("provider persistence failed")
	}
	s.providers[p.ID] = cloneProvider(p)
	return p, nil
}
func (s *Service) Disable(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, err := s.store.GetCloudProvider(ctx, id)
	if err != nil {
		return err
	}
	p.Enabled, p.UpdatedAt = false, s.now().UTC()
	if err := s.store.PutCloudProvider(ctx, p); err != nil {
		return err
	}
	s.providers[p.ID] = p
	return nil
}

type Status struct {
	domain.CloudProvider
	Ready                bool              `json:"ready"`
	NotReadyReason       string            `json:"not_ready_reason,omitempty"`
	TargetID             string            `json:"target_id"`
	Today                domain.CloudSpend `json:"today"`
	CapMicros            int64             `json:"cap_micros"`
	ReservedMicros       int64             `json:"reserved_micros"`
	InFlight             int               `json:"in_flight"`
	RequestsLastMinute   int               `json:"requests_last_minute"`
	RequestsStartedToday int               `json:"requests_started_today"`
	Recent               []RequestLog      `json:"recent"`
	RemainingMicros      int64             `json:"remaining_micros"`
}

func (s *Service) Status(ctx context.Context, p domain.CloudProvider) (Status, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	day := s.now().UTC().Format("2006-01-02")
	spend, err := s.spendLocked(ctx, day, p.ID)
	if err != nil {
		return Status{}, err
	}
	reserved := s.reserved(p.ID)
	ready, reason := s.Ready(p)
	if why, paused := s.pausedLocked(p.ID); ready && paused {
		ready, reason = false, why
	}
	return Status{CloudProvider: p, Ready: ready, NotReadyReason: reason, TargetID: "cloud-" + p.ID, Today: spend, CapMicros: int64(p.DailyCapUSD), ReservedMicros: reserved, InFlight: s.inFlightLocked(p.ID), RequestsLastMinute: s.lastMinuteLocked(p.ID), RequestsStartedToday: s.dayStarts[s.now().UTC().Format("2006-01-02")+"|"+p.ID], Recent: append([]RequestLog{}, s.recent[p.ID]...), RemainingMicros: max(0, safeRemaining(int64(p.DailyCapUSD), spend.GrantedMicros, spend.SpentMicros, reserved))}, nil
}
func safeRemaining(cap, granted, spent, reserved int64) int64 {
	// Saturating addition prevents wrapping an otherwise unlimited grant history.
	limit := cap + min(granted, math.MaxInt64-cap)
	return max(0, limit-spent) - reserved
}
func (s *Service) lastMinuteLocked(id string) int {
	n := 0
	for _, at := range s.starts[id] {
		if s.now().Sub(at) < time.Minute {
			n++
		}
	}
	return n
}
func (s *Service) inFlightLocked(id string) int {
	n := 0
	for _, r := range s.reservations {
		if r.provider == id {
			n++
		}
	}
	return n
}
func (s *Service) reserved(id string) int64 {
	var total int64
	for _, r := range s.reservations {
		// Requests crossing midnight still own budget until they settle today.
		if r.provider == id {
			total += r.micros
		}
	}
	return total
}

func (s *Service) Reserve(ctx context.Context, workID, id, lbModel string, prompt, output int64) (int64, bool) {
	return s.checkBudget(ctx, workID, id, lbModel, prompt, output, true, time.Time{})
}
func (s *Service) ReserveVersion(ctx context.Context, workID, id, lbModel string, prompt, output int64, version time.Time) (int64, bool) {
	return s.checkBudget(ctx, workID, id, lbModel, prompt, output, true, version)
}
func (s *Service) Available(ctx context.Context, id, lbModel string, prompt, output int64) bool {
	_, ok := s.checkBudget(ctx, "", id, lbModel, prompt, output, false, time.Time{})
	return ok
}
func (s *Service) checkBudget(ctx context.Context, workID, id, lbModel string, prompt, output int64, reserve bool, version time.Time) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.reservations[workID]; ok {
		return 0, false
	}
	p, err := s.providerLocked(ctx, id)
	if err != nil {
		return 0, false
	}
	if !s.underRequestLimitsLocked(p) {
		return 0, false
	}
	if !version.IsZero() && !p.UpdatedAt.Equal(version) {
		return 0, false
	}
	if ready, _ := s.Ready(p); !ready {
		return 0, false
	}
	if _, paused := s.pausedLocked(id); paused {
		return 0, false
	}
	var model domain.CloudModel
	found := false
	for _, m := range p.Models {
		if m.LBModel == lbModel && !m.Disabled {
			model, found = m, true
			break
		}
	}
	if !found {
		return 0, false
	}
	if output <= 0 {
		output = 1024
	}
	estimate, err := domain.CloudCost(model, prompt, 0, output)
	if err != nil {
		return 0, false
	}
	day := s.now().UTC().Format("2006-01-02")
	spend, err := s.spendLocked(ctx, day, id)
	if err != nil {
		return 0, false
	}
	// A free model (price 0) needs no budget; a priced one needs a cap above 0.
	if estimate > 0 && (p.DailyCapUSD <= 0 || estimate > safeRemaining(int64(p.DailyCapUSD), spend.GrantedMicros, spend.SpentMicros, s.reserved(id))) {
		return 0, false
	}
	if reserve {
		s.reservations[workID] = reservation{provider: id, micros: estimate, model: model, started: s.now()}
		s.countStartLocked(id)
	}
	return estimate, true
}

// Release ends a reservation that never settled: logged as retried, failed or
// cancelled (no failure noted).
func (s *Service) Release(workID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.reservations[workID]
	if !ok {
		return
	}
	status := "cancelled"
	if r.failure != "" {
		status = map[bool]string{true: "retried", false: "failed"}[r.retried]
	}
	s.logLocked(r.provider, RequestLog{At: s.now().UTC(), LBModel: r.model.LBModel, ProviderModel: r.model.ProviderModel, Status: status, DurationMS: s.now().Sub(r.started).Milliseconds(), Error: r.failure})
	delete(s.reservations, workID)
}

// NoteFailure records why a cloud request ended before it settled. The message
// must already be safe to show (cloudBackendError strips provider bodies).
func (s *Service) NoteFailure(workID, message string, retried bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if r, ok := s.reservations[workID]; ok {
		if len(message) > 120 {
			message = message[:120]
		}
		r.failure, r.retried = message, retried
		s.reservations[workID] = r
	}
}

// Settle holds the reservation until the atomic durable increment succeeds.
// Repeated calls after success are harmless; admission cannot race the increment.
func (s *Service) Settle(ctx context.Context, workID string, perf *domain.ExecutionPerformance) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.reservations[workID]
	if !ok {
		return nil
	}
	if perf == nil {
		return errors.New("cloud response has no usage performance")
	}
	cost, err := domain.CloudCost(r.model, perf.PromptTokens, perf.CachedTokens, perf.CompletionTokens)
	if err != nil {
		return err
	}
	// Actual spend belongs to the UTC day on which the request settles.
	updated, err := s.store.AddCloudSpend(ctx, domain.CloudSpend{Day: s.now().UTC().Format("2006-01-02"), ProviderID: r.provider, SpentMicros: cost, Requests: 1, PromptTokens: perf.PromptTokens, CachedTokens: min(perf.CachedTokens, perf.PromptTokens), CompletionTokens: perf.CompletionTokens})
	if err != nil {
		return errors.New("cloud spend persistence failed")
	}
	s.recordSpendLocked(updated)
	perf.CloudProviderID, perf.ProviderModel, perf.ActualCostMicros = r.provider, r.model.ProviderModel, cost
	s.logLocked(r.provider, RequestLog{At: s.now().UTC(), LBModel: r.model.LBModel, ProviderModel: r.model.ProviderModel, Status: "ok", PromptTokens: perf.PromptTokens, CachedTokens: min(perf.CachedTokens, perf.PromptTokens), CompletionTokens: perf.CompletionTokens, CostMicros: cost, DurationMS: s.now().Sub(r.started).Milliseconds()})
	delete(s.reservations, workID)
	return nil
}
func (s *Service) Grant(ctx context.Context, id string, usd domain.USD) (domain.CloudSpend, error) {
	if usd <= 0 || usd > 100*domain.USD(domain.MicrosPerUSD) {
		return domain.CloudSpend{}, errors.New("usd must be greater than 0 and at most 100")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.providerLocked(ctx, id); err != nil {
		return domain.CloudSpend{}, err
	}
	updated, err := s.store.AddCloudSpend(ctx, domain.CloudSpend{Day: s.now().UTC().Format("2006-01-02"), ProviderID: id, GrantedMicros: int64(usd)})
	if err == nil {
		s.recordSpendLocked(updated)
	}
	return updated, err
}

type TestResult struct {
	Models     []string `json:"models"`
	HTTPStatus int      `json:"http_status"`
	LatencyMS  int64    `json:"latency_ms"`
	Error      string   `json:"error,omitempty"`
}

// Test lists the provider's models. baseURL with a typed key tests unsaved
// settings, so a first test can find the model ids the first save needs.
func (s *Service) Test(ctx context.Context, id, key, baseURL string) (TestResult, error) {
	p, err := s.Get(ctx, id)
	if err != nil && !(errors.Is(err, store.ErrNotFound) && baseURL != "" && key != "") {
		return TestResult{}, err
	}
	if baseURL != "" && key != "" {
		p.ID, p.BaseURL = id, baseURL
		u, perr := url.Parse(baseURL)
		if perr != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return TestResult{}, errors.New("base_url must be an https URL without credentials, query or fragment")
		}
	}
	if key == "" {
		key, err = s.Key(p)
		if err != nil {
			return TestResult{}, err
		}
	}
	if strings.ContainsAny(key, "\r\n") {
		return TestResult{}, errors.New("invalid provider API key")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(p.BaseURL, "/")+"/models", nil)
	if err != nil {
		return TestResult{}, errors.New("invalid provider base URL")
	}
	request.Header.Set("Authorization", "Bearer "+key)
	started := time.Now()
	response, err := s.client.Do(request)
	result := TestResult{Models: []string{}, LatencyMS: time.Since(started).Milliseconds()}
	if err != nil {
		result.Error = "provider connection failed or timed out"
		return result, nil
	}
	defer response.Body.Close()
	result.HTTPStatus = response.StatusCode
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		result.Error = "provider returned an unsuccessful status"
		return result, nil
	}
	var models struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(&models); err != nil {
		result.Error = "provider returned invalid models JSON"
		return result, nil
	}
	for _, m := range models.Data {
		if m.ID != "" && !strings.Contains(m.ID, key) {
			result.Models = append(result.Models, m.ID)
		}
	}
	return result, nil
}

func (s *Service) String() string {
	return fmt.Sprintf("cloud providers (secrets configured: %t)", s.cipherErr == nil)
}
