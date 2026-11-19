package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/cloudproviders"
	"vram-governor/internal/domain"
)

// ConfigureCloudProviders loads durable runtime routes before scheduling starts.
func (m *Manager) ConfigureCloudProviders(ctx context.Context, service *cloudproviders.Service) error {
	m.mu.Lock()
	m.cloudProviders = service
	m.mu.Unlock()
	service.SetLBModels(m.CloudLBModels)
	return m.ApplyCloudProviders(ctx)
}

// CloudLBModels includes aliases and model-pool keys from every local llama
// target, including targets currently disabled or disconnected.
func (m *Manager) CloudLBModels() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	seen := map[string]bool{}
	for _, t := range m.targets {
		if t.Cloud || t.Adapter != "llamacpp" {
			continue
		}
		for _, model := range t.Models {
			if model != "" {
				seen[model] = true
			}
		}
		for model := range t.ModelPools {
			if model != "" {
				seen[model] = true
			}
		}
	}
	models := make([]string, 0, len(seen))
	for model := range seen {
		models = append(models, model)
	}
	sort.Strings(models)
	return models
}

func (m *Manager) WakeCloudProviders() { m.signal() }

// ApplyCloudProviders replaces only runtime-managed cloud routes. In-flight
// requests retain their immutable target snapshot; config-file routes stay intact.
func (m *Manager) ApplyCloudProviders(ctx context.Context) error {
	m.cloudApplyMu.Lock()
	defer m.cloudApplyMu.Unlock()
	m.mu.RLock()
	service := m.cloudProviders
	m.mu.RUnlock()
	if service == nil {
		return nil
	}
	providers, err := service.List(ctx)
	if err != nil {
		return errors.New("cloud provider routes could not be loaded")
	}
	routes := make(map[string]Target)
	for _, p := range providers {
		ready, _ := service.Ready(p)
		if !ready {
			continue
		}
		key, err := service.Key(p)
		if err != nil {
			continue
		}
		t := Target{ID: "cloud-" + p.ID, CloudProviderID: p.ID, CloudUpdatedAt: p.UpdatedAt, Adapter: "llamacpp", Cloud: true, Enabled: true, Endpoint: p.BaseURL, Slots: p.Slots, Authorization: "Bearer " + key, CloudModels: make(map[string]domain.CloudModel)}
		for _, model := range p.Models {
			if model.Disabled {
				continue
			}
			t.Models = append(t.Models, model.LBModel)
			t.CloudModels[model.LBModel] = model
		}
		routes[t.ID] = t
	}
	m.mu.Lock()
	for id := range routes {
		if old, exists := m.targets[id]; exists && old.CloudProviderID == "" {
			m.mu.Unlock()
			return errors.New("cloud target id conflicts with configured target")
		}
	}
	for id, t := range m.targets {
		if t.CloudProviderID != "" {
			delete(m.targets, id)
		}
	}
	for id, t := range routes {
		m.targets[id] = t
	}
	m.mu.Unlock()
	m.signal()
	return nil
}

func targetLLMPath(target Target, req domain.WorkloadRequest) string {
	if target.CloudProviderID != "" {
		return "/chat/completions"
	}
	return llmPath(req)
}

// An OpenAI-compatible cloud variant of HTTPAdapter, selected by the target
// rather than a new queue/adapter name. Use an allowlist to keep future llama
// extensions (including all slot, cache and sampler controls) off the wire.
func rewriteCloudBody(target Target, req domain.WorkloadRequest, body map[string]any) error {
	if target.CloudProviderID == "" {
		return nil
	}
	var original struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(req.Payload, &original); err != nil {
		return errors.New("invalid cloud request JSON")
	}
	model, ok := target.CloudModels[original.Model]
	if !ok {
		return errors.New("cloud model mapping is unavailable")
	}
	allowed := map[string]bool{}
	for _, k := range strings.Fields("model messages stream stream_options max_tokens max_completion_tokens temperature top_p n stop presence_penalty frequency_penalty logit_bias logprobs top_logprobs seed response_format tools tool_choice parallel_tool_calls user service_tier store metadata reasoning_effort modalities audio prediction verbosity prompt_cache_key safety_identifier") {
		allowed[k] = true
	}
	for k := range body {
		if !allowed[k] {
			delete(body, k)
		}
	}
	body["model"] = model.ProviderModel
	if _, ok := body["max_tokens"]; !ok {
		if _, ok := body["max_completion_tokens"]; !ok {
			limit := req.Bounds.MaxOutput
			if limit <= 0 {
				limit = 1024
			}
			body["max_tokens"] = limit
		}
	}
	if streaming, _ := body["stream"].(bool); streaming {
		body["stream_options"] = map[string]any{"include_usage": true}
	} else {
		delete(body, "stream_options")
	}
	return nil
}

func cloudBackendError(target Target, err error, status int) error {
	if target.CloudProviderID == "" {
		return err
	}
	if err == nil {
		return nil
	}
	// Provider error bodies and transport errors may reflect Authorization. Never
	// persist them, expose them to callers or pass them to audit/trace sinks.
	var backend *BackendError
	if errors.As(err, &backend) {
		status = backend.Status
	}
	// 401/402/403 are about the account (key, billing), not the request: the
	// job goes back to the queue for a local route and the provider pauses.
	// Failing them outright lost 273 jobs to a CoreWeave 402 (2026-11-19).
	account := status == http.StatusUnauthorized || status == http.StatusPaymentRequired || status == http.StatusForbidden
	retryable := status == 0 || status == http.StatusTooManyRequests || status >= 500 || account
	message := "cloud provider connection failed or timed out"
	if status != 0 {
		message = fmt.Sprintf("cloud provider returned HTTP %d", status)
	}
	switch status {
	case http.StatusUnauthorized:
		message += " (API key rejected)"
	case http.StatusPaymentRequired:
		message += " (payment required: check the provider account's billing)"
	case http.StatusForbidden:
		message += " (access denied for this key or model)"
	}
	return &BackendError{TargetID: target.ID, Status: status, Retryable: retryable, Message: message}
}

func cloudHTTPClient(client *http.Client, target Target) *http.Client {
	if target.CloudProviderID == "" {
		return client
	}
	copy := *client
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &copy
}

func (m *Manager) reserveCloud(ctx context.Context, w *domain.Workload, req Requirements, target Target) (int64, bool) {
	if target.CloudProviderID == "" {
		return 0, true
	}
	m.mu.RLock()
	service := m.cloudProviders
	m.mu.RUnlock()
	if service == nil {
		return 0, false
	}
	prompt, output := cloudEstimateTokens(w, req)
	return service.ReserveVersion(ctx, w.Request.ID, target.CloudProviderID, req.Model, prompt, output, target.CloudUpdatedAt)
}
func cloudEstimateTokens(w *domain.Workload, req Requirements) (int64, int64) {
	// Cloud defaults are explicit and independent of the local pool default.
	var body struct {
		MaxTokens           int64 `json:"max_tokens"`
		MaxCompletionTokens int64 `json:"max_completion_tokens"`
	}
	_ = json.Unmarshal(w.Request.Payload, &body)
	output := max(body.MaxTokens, body.MaxCompletionTokens)
	if output <= 0 {
		output = int64(w.Request.Bounds.MaxOutput)
	}
	if output <= 0 {
		output = 1024
	}
	return int64(max(0, req.ContextTokens-req.OutputTokens)), output
}

// cloudAccountPause is how long a provider rests after an account error.
const cloudAccountPause = 10 * time.Minute

func cloudAccountError(failure error) (*BackendError, bool) {
	var backend *BackendError
	if errors.As(failure, &backend) && (backend.Status == http.StatusUnauthorized || backend.Status == http.StatusPaymentRequired || backend.Status == http.StatusForbidden) {
		return backend, true
	}
	return nil, false
}

func (m *Manager) noteCloudFailure(id string, failure error, retried bool) {
	m.mu.RLock()
	service := m.cloudProviders
	m.mu.RUnlock()
	if service != nil && failure != nil {
		service.NoteFailure(id, failure.Error(), retried)
	}
}
func (m *Manager) pauseCloudProvider(target Target, reason string, until time.Time) {
	m.mu.RLock()
	service := m.cloudProviders
	m.mu.RUnlock()
	if service != nil {
		service.Pause(target.CloudProviderID, reason, until)
	}
}
func (m *Manager) releaseCloud(id string) {
	m.mu.RLock()
	service := m.cloudProviders
	m.mu.RUnlock()
	if service != nil {
		service.Release(id)
	}
}
func (m *Manager) settleCloud(ctx context.Context, w *domain.Workload, target Target) error {
	if target.CloudProviderID == "" {
		return nil
	}
	m.mu.RLock()
	service := m.cloudProviders
	m.mu.RUnlock()
	if service == nil || w.Execution == nil {
		return errors.New("cloud settlement unavailable")
	}
	if err := service.Settle(ctx, w.Request.ID, w.Execution.Performance); err != nil {
		return err
	}
	if w.Plan != nil && w.Execution.Performance != nil {
		w.Plan.ActualCostMicros = w.Execution.Performance.ActualCostMicros
	}
	m.cloudConcurrencySucceeded(target, workloadModel(w))
	return nil
}

// Cloud concurrency per provider route and model, AIMD: a provider's real
// parallel limit is unknown and per model (CoreWeave 429'd Qwen at 10 while
// gemma ran at 24, 2026-11-19). A 429 halves it; each success adds 1/limit,
// so it climbs back by about one slot per limit successes, up to the
// configured slots.
type cloudConcurrencyState struct {
	mu     sync.Mutex
	limits map[string]float64 // target id + "|" + model
}

func (m *Manager) cloudConcurrency(target Target, model string) int {
	c := &m.cloudLimits
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.limits[target.ID+"|"+model]; ok {
		return max(1, min(target.Slots, int(v)))
	}
	return max(1, target.Slots)
}

func (m *Manager) cloudConcurrencySucceeded(target Target, model string) {
	c := &m.cloudLimits
	c.mu.Lock()
	defer c.mu.Unlock()
	key := target.ID + "|" + model
	v, ok := c.limits[key]
	if !ok {
		return // never throttled: already at the configured slots
	}
	if v += 1 / v; v >= float64(target.Slots) {
		delete(c.limits, key)
		return
	}
	c.limits[key] = v
}

func (m *Manager) cloudConcurrencyFailed(target Target, model string, failure error) {
	var backend *BackendError
	if !errors.As(failure, &backend) || backend.Status != http.StatusTooManyRequests {
		return
	}
	c := &m.cloudLimits
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.limits == nil {
		c.limits = make(map[string]float64)
	}
	key := target.ID + "|" + model
	v, ok := c.limits[key]
	if !ok {
		v = float64(max(1, target.Slots))
	}
	c.limits[key] = max(1, v/2)
}
