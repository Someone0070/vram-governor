package workloads

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"sync"
	"time"
	"unicode/utf8"

	"vram-governor/internal/domain"
)

// Prefix reuse design: 62acc89 tools/server/server-context.cpp + README;
// upstream tools/server/server-task.cpp (server_prompt_cache::load/update),
// src/llama-kv-cache.cpp and llama-kv-cache-iswa.cpp. Rig patches are unavailable.
// Slot similarity is LCP / NEW prompt length: the threshold must be below the
// measured shared fraction. id_slot avoids the LRU lottery but cannot recover
// discarded KV. RAM cache stores bounded sequence states plus checkpoints, not
// independently reusable system tokens. f_keep=-1, f_sim=0 are initial search
// values for an EMPTY destination slot, NOT proof of a failed RAM lookup.
// RAM selection also rejects LCP / STORED prompt < 0.25, then requires both
// f_keep and f_sim to improve. Stored prompts include generated suffixes: a
// 56% prefix of the new input can still fail that old-prompt retention gate.
// At 1648 stored tokens the gate needs >=412 shared tokens; character counts
// cannot establish that. 8 GiB holds only about eleven 695.7-MiB states, and
// three checkpoints do not prove one is usable at divergence. kv-unified can
// save/clear idle slots, making RAM lookup necessary despite slot affinity.
// --cache-reuse enables non-prefix KV shifting, not ordinary prefix reuse.
// SWA overwrites positions needed at divergence; recurrent state cannot usually
// rewind by removing a suffix. A usable checkpoint at/before divergence permits
// replay; otherwise the server resets. Full SWA retains old KV, but hybrid
// recurrence still requires checkpoints. User-boundary context checkpoints are
// distinct from governor's durable execution checkpoints. Presets must measure
// reuse and memory; instance full-SWA requires a known capability fit.
// No rig/local llama.cpp source is accessible: these are upstream source and
// documented-behavior findings, not verification of rig-specific patches.
// Supplied aggregate percentages cannot identify which fallback fired. Count
// actual cached tokens, never RAM occupancy or affinity decisions as hits.
const prefixSampleMaxBytes = 64 << 10

type promptCacheState struct {
	mu          sync.Mutex
	recent      []prefixSample
	busy        map[string]map[int]*prefixSlot
	buckets     map[string]map[int64]*CacheMetrics
	lastSummary time.Time
}
type prefixSlot struct {
	count int
	until time.Time
}
type prefixSample struct {
	duration                      time.Duration
	model, scope, target, runtime string
	parts                         []string
	text                          string
	slot                          int
	tokens                        int64
	promptTPS                     float64
	at                            time.Time
}
type CacheMetrics struct {
	Requests         int64   `json:"requests"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CachedTokens     int64   `json:"cached_tokens"`
	HitShare         float64 `json:"hit_share"`
	AffinitySelected int64   `json:"prefix_affinity_selected"`
	AffinityBypassed int64   `json:"prefix_affinity_bypassed"`
	DuplicateHits    int64   `json:"duplicate_cache_hits"`
}

func cacheRequest(req domain.WorkloadRequest) (model, scope string, parts []string, text string) {
	var b map[string]json.RawMessage
	if json.Unmarshal(req.Payload, &b) != nil {
		return
	}
	_ = json.Unmarshal(b["model"], &model)
	if model == "" {
		return
	}
	opts := map[string]json.RawMessage{}
	for _, k := range []string{"tools", "tool_choice", "chat_template", "chat_template_kwargs", "response_format"} {
		if v := b[k]; len(v) > 0 {
			opts[k] = v
		}
	}
	raw, _ := json.Marshal(opts)
	scope = req.Adapter + "\x00" + req.PrincipalID + "\x00" + req.WorkloadType + "\x00" + string(raw)
	var messages []json.RawMessage
	if json.Unmarshal(b["messages"], &messages) == nil && len(messages) > 0 {
		for _, msg := range messages {
			var value any
			if json.Unmarshal(msg, &value) != nil {
				return "", "", nil, ""
			}
			v, _ := json.Marshal(value)
			parts = append(parts, string(v))
		}
	} else {
		_ = json.Unmarshal(b["prompt"], &text)
	}
	return
}
func prefixRuntime(t Target) string {
	b, _ := json.Marshal([]any{t.Endpoint, t.RuntimeIdentity, t.ModelFingerprint, t.RuntimeArgs})
	return string(b)
}
func prefixKey(model, scope string, parts []string, text string) string {
	b, _ := json.Marshal([]any{model, scope, parts, text})
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func commonText(a, b string) string {
	n := min(len(a), len(b))
	i := 0
	for i < n && a[i] == b[i] {
		i++
	}
	for i > 0 && !utf8.ValidString(a[:i]) {
		i--
	}
	return a[:i]
}
func sharedPrefix(parts []string, text string, s *prefixSample) ([]string, string, int) {
	if len(parts) > 0 && len(s.parts) > 0 {
		n, size := 0, 0
		for n < min(len(parts), len(s.parts)) && parts[n] == s.parts[n] {
			size += len(parts[n])
			n++
		}
		// The first differing message usually still opens the same way (a
		// shared document header before a varying chunk), and llama.cpp reuses
		// that text too: count it, or every slot looks equally good.
		if n < min(len(parts), len(s.parts)) {
			if p := commonText(parts[n], s.parts[n]); len(p) > 0 {
				return parts[:n], p, size + len(p)
			}
		}
		return parts[:n], "", size
	}
	p := commonText(text, s.text)
	return nil, p, len(p)
}
func (c *promptCacheState) bestLocked(req domain.WorkloadRequest, now time.Time) (prefixSample, int, string, bool) {
	model, scope, parts, text := cacheRequest(req)
	return c.bestPrefixLocked(prefixSample{model: model, scope: scope, parts: parts, text: text}, now)
}
func (c *promptCacheState) metricLocked(model string, at time.Time) *CacheMetrics {
	if c.buckets == nil {
		c.buckets = map[string]map[int64]*CacheMetrics{}
	}
	minute := at.Unix() / 60
	for m, bs := range c.buckets {
		for k := range bs {
			if k < minute-1440 {
				delete(bs, k)
			}
		}
		if len(bs) == 0 {
			delete(c.buckets, m)
		}
	}
	if c.buckets[model] == nil {
		c.buckets[model] = map[int64]*CacheMetrics{}
	}
	if c.buckets[model][minute] == nil {
		c.buckets[model][minute] = &CacheMetrics{}
	}
	return c.buckets[model][minute]
}

// CacheMetrics uses minute buckets and token-weighted shares; duplicate hits
// contribute zero GPU tokens. Windows are bounded to the last 24 hours.
func (m *Manager) CacheMetrics(now time.Time, window time.Duration) map[string]CacheMetrics {
	c := &m.promptCache
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string]CacheMetrics{}
	for model, bs := range c.buckets {
		var v CacheMetrics
		for minute, b := range bs {
			at := time.Unix(minute*60, 0)
			if at.Before(now.Add(-window).Truncate(time.Minute)) || at.After(now) {
				continue
			}
			v.Requests += b.Requests
			v.PromptTokens += b.PromptTokens
			v.CachedTokens += b.CachedTokens
			v.AffinitySelected += b.AffinitySelected
			v.AffinityBypassed += b.AffinityBypassed
			v.DuplicateHits += b.DuplicateHits
		}
		if v.PromptTokens > 0 {
			v.HitShare = float64(v.CachedTokens) / float64(v.PromptTokens)
		}
		out[model] = v
	}
	return out
}
func (m *Manager) RecordDuplicateCacheHit(model string) {
	c := &m.promptCache
	c.mu.Lock()
	c.metricLocked(model, time.Now()).DuplicateHits++
	c.mu.Unlock()
}
func (m *Manager) logCacheSummary(now time.Time) {
	c := &m.promptCache
	c.mu.Lock()
	if c.lastSummary.IsZero() {
		c.lastSummary = now
	}
	due := now.Sub(c.lastSummary) >= time.Hour
	if due {
		c.lastSummary = now
	}
	c.mu.Unlock()
	if due {
		m.log.Info("prompt cache hourly summary", "models", m.CacheMetrics(now, time.Hour))
	}
}

// Changes placements only, preserving existing admission order. Unknown prompt
// throughput never justifies waiting; repeated passes cannot renew the budget.
func (m *Manager) prefixAffinity(req domain.WorkloadRequest, targets []Target, estimates map[string]*targetEstimate, now, arrived time.Time) (string, bool) {
	c := &m.promptCache
	c.mu.Lock()
	defer c.mu.Unlock()
	s, n, _, ok := c.bestLocked(req, now)
	if !ok {
		return "", false
	}
	total := len(s.text)
	for _, p := range s.parts {
		total += len(p)
	}
	if total == 0 {
		return "", false
	}
	saved := time.Duration(0)
	if s.promptTPS > 0 {
		saved = time.Duration(float64(time.Second) * float64(s.tokens) * float64(n) / float64(total) / s.promptTPS)
	}
	var t Target
	finish := func(e *targetEstimate) time.Time {
		if e.end.IsZero() {
			return e.start.Add(e.duration)
		}
		return e.end
	}
	var earliest time.Time
	for _, candidate := range targets {
		if candidate.Cloud || !candidate.Enabled || candidate.Quarantined || candidate.Adapter != req.Adapter || (!containsString(candidate.Models, s.model) && !containsString(candidate.Models, "*")) || req.PinnedTargetID != "" && req.PinnedTargetID != candidate.ID {
			continue
		}
		e := estimates[candidate.ID]
		if e == nil {
			continue
		}
		if earliest.IsZero() || finish(e).Before(earliest) {
			earliest = finish(e)
		}
		if candidate.ID == s.target && prefixRuntime(candidate) == s.runtime {
			t = candidate
		}
	}
	e := estimates[t.ID]
	selected := t.ID != "" && e != nil && finish(e).Sub(earliest) <= saved && now.Sub(arrived) < saved
	if t.ID != "" && e != nil && !finish(e).After(earliest) {
		selected = true
	}
	v := c.metricLocked(s.model, now)
	if !selected {
		v.AffinityBypassed++
		return "", false
	}
	v.AffinitySelected++
	return t.ID, req.QueuePolicy == domain.QueueWait && e.start.After(now) && now.Sub(arrived) < saved
}

type promptUsage struct {
	Usage struct {
		Prompt  int64 `json:"prompt_tokens"`
		Input   int64 `json:"input_tokens"`
		Details struct {
			Cached int64 `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
		InputDetails struct {
			Cached int64 `json:"cached_tokens"`
		} `json:"input_tokens_details"`
	} `json:"usage"`
	Timings struct {
		Cached int64   `json:"cache_n"`
		Prompt int64   `json:"prompt_n"`
		TPS    float64 `json:"prompt_per_second"`
	} `json:"timings"`
}

func (a *HTTPAdapter) preparePromptCache(req domain.WorkloadRequest, target Target, body map[string]any) func([]byte, bool) {
	c := a.promptCache
	if c == nil || a.kind != "llama" || target.Cloud || req.WorkloadType == WorkloadTypeEmbeddings {
		return func([]byte, bool) {}
	}
	model, scope, parts, text := cacheRequest(req)
	if model == "" {
		return func([]byte, bool) {}
	}
	runtime := prefixRuntime(target)
	slotKey := target.ID + "\x00" + model + "\x00" + runtime
	c.mu.Lock()
	if c.busy == nil {
		c.busy = map[string]map[int]*prefixSlot{}
	}
	if c.busy[slotKey] == nil {
		c.busy[slotKey] = map[int]*prefixSlot{}
	}
	slot := -1
	started := time.Now()
	s, n, _, ok := c.bestLocked(req, started)
	duration := s.duration
	if explicit, present := body["id_slot"]; present {
		switch v := explicit.(type) {
		case int:
			slot = v
		case float64:
			slot = int(v)
		}
	} else {
		slots := target.Slots
		if p, yes := target.ModelPools[model]; yes {
			slots = p.Slots
		}
		if ok && s.target == target.ID && s.runtime == runtime && s.slot >= 0 && s.slot < slots {
			busy := c.busy[slotKey][s.slot]
			total := len(s.text)
			for _, p := range s.parts {
				total += len(p)
			}
			saved := time.Duration(0)
			if total > 0 && s.promptTPS > 0 {
				saved = time.Duration(float64(time.Second) * float64(s.tokens) * float64(n) / float64(total) / s.promptTPS)
			}
			if busy == nil || duration > 0 && busy.until.Sub(started) < saved {
				slot = s.slot
			}
		}
		if slot < 0 {
			for i := 0; i < slots; i++ {
				if c.busy[slotKey][i] == nil {
					slot = i
					break
				}
			}
		}
		if slot >= 0 {
			body["id_slot"] = slot
		}
	}
	if slot >= 0 {
		busy := c.busy[slotKey][slot]
		if busy == nil {
			busy = &prefixSlot{}
			c.busy[slotKey][slot] = busy
		}
		busy.count++
		if busy.until.Before(started) {
			busy.until = started
		}
		// Unknown duration cannot justify waiting.
		if duration <= 0 {
			duration = time.Hour
		}
		busy.until = busy.until.Add(duration)
	}
	body["cache_prompt"] = true
	c.mu.Unlock()
	var once sync.Once
	return func(raw []byte, success bool) {
		once.Do(func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			if slot >= 0 {
				if busy := c.busy[slotKey][slot]; busy != nil {
					busy.count--
					if busy.count <= 0 {
						delete(c.busy[slotKey], slot)
					}
				}
			}
			if len(c.busy[slotKey]) == 0 {
				delete(c.busy, slotKey)
			}
			if !success {
				return
			}
			var u promptUsage
			_ = json.Unmarshal(raw, &u)
			prompt := max(u.Usage.Prompt, u.Usage.Input)
			cached := max(u.Usage.Details.Cached, u.Usage.InputDetails.Cached, u.Timings.Cached)
			if prompt == 0 {
				prompt = u.Timings.Prompt + cached
			}
			cached = min(max(cached, 0), prompt)
			v := c.metricLocked(model, time.Now())
			v.Requests++
			v.PromptTokens += prompt
			v.CachedTokens += cached
			tps := u.Timings.TPS
			if math.IsNaN(tps) || math.IsInf(tps, 0) {
				tps = 0
			}
			if tps <= 0 {
				if p, ok := target.ModelPools[model]; ok {
					tps = p.PromptTPS
				}
			}
			size := len(text)
			for _, p := range parts {
				size += len(p)
			}
			if size == 0 || size > prefixSampleMaxBytes {
				return
			}
			sample := prefixSample{duration: time.Since(started), model: model, scope: scope, target: target.ID, runtime: runtime, parts: parts, text: text, slot: slot, tokens: prompt, promptTPS: tps, at: time.Now()}
			kept := c.recent[:0]
			for _, s := range c.recent {
				// A slot holds only its latest prompt: older samples for it
				// would steer requests to KV that is already gone.
				sameSlot := slot >= 0 && s.slot == slot && s.target == target.ID && s.runtime == runtime && s.model == model
				if time.Since(s.at) < time.Hour && !sameSlot {
					kept = append(kept, s)
				}
			}
			c.recent = append(kept, sample)
			if len(c.recent) > 512 {
				c.recent = append([]prefixSample(nil), c.recent[len(c.recent)-512:]...)
			}
		})
	}
}
