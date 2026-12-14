package workloads

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

const simpleLLMSwapWaitFloor = 60 * time.Second

type simpleLLMModelDemand struct {
	model       string
	jobs        int
	reserved    int
	oldest      time.Time
	maxPriority int
	byClient    map[string]int
	loadBound   time.Duration
	ready       bool
}

// simpleLLMSwapBound gives a lone model a finite wait while charging the
// incumbent queue two measured loads before reclaiming a card.
// simpleLLMMinorityBound stretches the starvation bound of a model with no
// demand share by how deep the other models' queues are per card, up to
// simpleLLMMinorityWaitCap: its jobs batch instead of swapping a full card
// for one or two of them.
func simpleLLMMinorityBound(bound time.Duration, own, total, cards int) time.Duration {
	others := max(0, total-own)
	scale := float64(others) / float64(8*max(1, cards))
	if scale <= 1 {
		return bound
	}
	return min(simpleLLMMinorityWaitCap, time.Duration(float64(bound)*min(scale, 8)))
}

const simpleLLMMinorityWaitCap = 15 * time.Minute

func simpleLLMSwapBound(load time.Duration) time.Duration {
	return max(simpleLLMSwapWaitFloor, 2*load)
}

func simpleLLMCardShare(demand, throughput map[string]float64, cards int) map[string]int {
	shares := make(map[string]int, len(demand))
	if cards <= 0 || len(demand) == 0 {
		return shares
	}
	total := 0.0
	weights := make(map[string]float64, len(demand))
	for model, amount := range demand {
		if amount <= 0 {
			continue
		}
		rate := throughput[model]
		if rate <= 0 {
			rate = 1
		}
		weights[model] = amount / rate
		total += weights[model]
	}
	if total == 0 {
		return shares
	}
	type remainder struct {
		model    string
		fraction float64
	}
	left := make([]remainder, 0, len(weights))
	assigned := 0
	for model, weight := range weights {
		exact := float64(cards) * weight / total
		shares[model] = int(exact)
		assigned += shares[model]
		left = append(left, remainder{model, exact - float64(shares[model])})
	}
	sort.Slice(left, func(i, j int) bool {
		if left[i].fraction != left[j].fraction {
			return left[i].fraction > left[j].fraction
		}
		return left[i].model < left[j].model
	})
	for i := 0; i < cards-assigned; i++ {
		shares[left[i%len(left)].model]++
	}
	return shares
}

func simpleLLMDeliveredChunk(chunk []byte) bool {
	return countStreamTokens(chunk) > 0 || bytes.Contains(chunk, []byte(`"tool_calls"`))
}

func (m *Manager) simpleLLMLoadEstimate(ctx context.Context, target Target, model string) time.Duration {
	if m.store == nil {
		return 30 * time.Second
	}
	measured := m.progressLoadReclaim(ctx, model, []Target{target}, false)
	if measured > 0 && (m.residency.TransitionTimeout <= 0 || measured < m.residency.TransitionTimeout) {
		return measured
	}
	backing, ok := m.store.(store.CapabilityStore)
	if !ok {
		return 30 * time.Second
	}
	var modelBytes int64
	var rates []float64
	_ = store.WalkCapability(ctx, backing, store.CapabilityQuery{Kind: "load"}, func(record capability.Record) {
		load := record.Load
		if load == nil || load.Outcome != "loaded" {
			return
		}
		if load.Model == model && load.Identity.GGUF.Size > modelBytes {
			modelBytes = load.Identity.GGUF.Size
		}
		if load.TargetID == target.ID && (load.Tier == "disk" || load.Tier == "ram") && load.Identity.GGUF.Size > 0 && load.WallSeconds > 0 {
			rates = append(rates, float64(load.Identity.GGUF.Size)/load.WallSeconds)
		}
	})
	if modelBytes <= 0 || len(rates) == 0 {
		return 30 * time.Second
	}
	sort.Float64s(rates)
	bytesPerSecond := rates[len(rates)/2]
	if bytesPerSecond <= 0 {
		return 30 * time.Second
	}
	return time.Duration(float64(time.Second) * float64(modelBytes) / bytesPerSecond)
}

func (m *Manager) orderSimpleLLMModels(queue []*domain.Workload, adapter Adapter, running map[string]int) []*domain.Workload {
	if len(queue) < 2 {
		return queue
	}
	demands := make(map[string]*simpleLLMModelDemand)
	for _, w := range queue {
		req, err := m.simpleLLMRequirements(context.Background(), adapter, w.Request)
		if err != nil || req.Model == "" {
			continue
		}
		d := demands[req.Model]
		if d == nil {
			d = &simpleLLMModelDemand{model: req.Model, oldest: w.CreatedAt, byClient: make(map[string]int)}
			demands[req.Model] = d
		}
		d.jobs++
		d.reserved += m.simpleLLMPlannedUse(req)
		d.byClient[simpleLLMClient(w)]++
		if w.CreatedAt.Before(d.oldest) {
			d.oldest = w.CreatedAt
		}
		d.maxPriority = max(d.maxPriority, effectiveWorkloadPriority(w))
	}
	if len(demands) < 2 {
		return queue
	}
	m.mu.RLock()
	targets := make([]Target, 0, len(m.targets))
	for _, target := range m.targets {
		if target.Adapter == "llamacpp" {
			targets = append(targets, target)
		}
	}
	m.mu.RUnlock()
	m.simpleLLM.mu.Lock()
	for model, d := range demands {
		bestLoad := time.Duration(0)
		for _, target := range targets {
			if !containsString(target.Models, model) {
				continue
			}
			state := m.simpleLLM.routes[target.ID]
			if state != nil && state.currentModel == model && state.inFlight < simpleLLMSlots(target, model) {
				d.ready = true
			}
			if pool, ok := modelPool(target, model); ok && pool.DecodeTPS > 0 {
				d.ready = d.ready || state != nil && state.currentModel == model
			}
			if load := m.simpleLLMLoadEstimate(context.Background(), target, model); load > 0 && (bestLoad == 0 || load < bestLoad) {
				bestLoad = load
			}
		}
		d.loadBound = simpleLLMSwapBound(bestLoad)
	}
	m.simpleLLM.mu.Unlock()

	groups := make(map[string][]*domain.Workload)
	for _, w := range queue {
		req, err := m.simpleLLMRequirements(context.Background(), adapter, w.Request)
		if err == nil {
			groups[req.Model] = append(groups[req.Model], w)
		}
	}
	models := make([]*simpleLLMModelDemand, 0, len(demands))
	for _, d := range demands {
		models = append(models, d)
	}
	sort.SliceStable(models, func(i, j int) bool {
		left, right := models[i], models[j]
		// Priority is compared before model affinity: grouping cannot make a
		// higher-priority head wait behind a lower-priority model backlog.
		if left.maxPriority != right.maxPriority {
			return left.maxPriority > right.maxPriority
		}
		if left.ready != right.ready {
			return left.ready
		}
		if !left.oldest.Equal(right.oldest) {
			return left.oldest.Before(right.oldest)
		}
		return left.model < right.model
	})
	ordered := make([]*domain.Workload, 0, len(queue))
	for _, d := range models {
		ordered = append(ordered, fairSimpleLLMOrder(groups[d.model], running)...)
	}
	return ordered
}

// preplanSimpleLLMSwaps allocates live routes in proportion to demand per
// measured single-card throughput. It only reserves routes here; running jobs
// are never preempted and the reservation drains them naturally.
func (m *Manager) preplanSimpleLLMSwaps(ctx context.Context, queue []*domain.Workload, adapter Adapter) {
	demand := make(map[string]float64)
	priority := make(map[string]int)
	oldest := make(map[string]time.Time)
	waiting := make(map[string]int)
	for _, w := range queue {
		req, err := m.simpleLLMRequirements(ctx, adapter, w.Request)
		if err != nil {
			continue
		}
		demand[req.Model] += float64(max(1, m.simpleLLMPlannedUse(req)))
		priority[req.Model] = max(priority[req.Model], effectiveWorkloadPriority(w))
		waiting[req.Model]++
		if at, ok := oldest[req.Model]; !ok || w.CreatedAt.Before(at) {
			oldest[req.Model] = w.CreatedAt
		}
	}
	if len(demand) < 2 {
		return
	}
	m.mu.RLock()
	targets := make([]Target, 0, len(m.targets))
	for _, target := range m.targets {
		if target.Adapter == "llamacpp" && !target.Cloud {
			targets = append(targets, target)
		}
	}
	m.mu.RUnlock()
	throughput := make(map[string]float64)
	throughputRoutes := make(map[string]int)
	for model := range demand {
		for _, target := range targets {
			if !containsString(target.Models, model) {
				continue
			}
			_, ok := modelPool(target, model)
			if !ok {
				continue
			}
			target = m.withLearnedSpeeds(target, model)
			if learned, ok := modelPool(target, model); ok && learned.DecodeTPS > 0 {
				throughput[model] += learned.DecodeTPS
				throughputRoutes[model]++
			}
		}
	}
	for model, count := range throughputRoutes {
		throughput[model] /= float64(count)
	}
	current := make(map[string]int)
	m.simpleLLM.mu.Lock()
	defer m.simpleLLM.mu.Unlock()
	for _, state := range m.simpleLLM.routes {
		if state.reservedFor != "" {
			current[state.reservedFor]++
		} else if state.currentModel != "" {
			current[state.currentModel]++
		}
	}
	eligibleRoutes := 0
	for _, target := range targets {
		if len(target.Models) > 0 {
			eligibleRoutes++
		}
	}
	share := simpleLLMCardShare(demand, throughput, eligibleRoutes)
	now := time.Now()
	for model, wanted := range share {
		load := time.Duration(0)
		for _, target := range targets {
			if !containsString(target.Models, model) {
				continue
			}
			candidateLoad := m.simpleLLMLoadEstimate(ctx, target, model)
			if candidateLoad > 0 && (load == 0 || candidateLoad < load) {
				load = candidateLoad
			}
		}
		if load <= 0 {
			load = 30 * time.Second
		}
		bound := simpleLLMSwapBound(load)
		if wanted == 0 {
			// The model's demand earns it no card: it takes one only to stop
			// starving, so let it batch while other models have deep queues.
			// A 1-2 min bound made the worker's two cards swap every ~3 min
			// for a trickle of qwen/gemma-26b while 600 gemma-31b waited
			// (2026-11-22).
			bound = simpleLLMMinorityBound(bound, waiting[model], len(queue), eligibleRoutes)
		}
		aged := now.Sub(oldest[model]) >= bound
		higherPriority := false
		demandDriven := false
		for other, p := range priority {
			if other != model && p > priority[model] {
				higherPriority = true
			}
			if other != model && current[other] > share[other] {
				demandDriven = true
			}
		}
		// Starving gets a model one card, not one more per pass: while its
		// first reserved card drained, every pass added another, so a
		// trickle of qwen or gemma-26b took both worker cards (2026-11-22).
		if aged && current[model] == 0 {
			wanted = max(wanted, 1)
		}
		if !aged && !higherPriority && !demandDriven {
			continue
		}
		if wanted <= current[model] && !(aged && current[model] == 0) {
			continue
		}
		if wanted > current[model] {
			m.reserveSimpleLLMRouteLocked(model, toSimpleLLMCandidates(targets), now, waiting)
			m.log.Debug("simple llm route decision", "model", model, "decision", "reserve one route", "reason", map[bool]string{true: "wait bound exceeded", false: "demand allocation"}[aged], "wait_bound", bound)
		}
	}
}

func toSimpleLLMCandidates(targets []Target) []simpleLLMCandidate {
	out := make([]simpleLLMCandidate, 0, len(targets))
	for _, target := range targets {
		out = append(out, simpleLLMCandidate{target: target, slots: target.Slots})
	}
	return out
}

func (m *Manager) simpleLLMMarkLoaded(routeID, model string) {
	m.simpleLLM.mu.Lock()
	if state := m.simpleLLM.routes[routeID]; state != nil && state.currentModel == model {
		state.awaitingLoad = false
	}
	m.simpleLLM.mu.Unlock()
}

func (m *Manager) simpleLLMBlocker(model, fallback string, candidates ...simpleLLMCandidate) string {
	m.simpleLLM.mu.Lock()
	defer m.simpleLLM.mu.Unlock()
	for route, state := range m.simpleLLM.routes {
		if state.reservedFor == model {
			m.log.Debug("simple llm route decision", "route", route, "model", model, "decision", "draining incumbent; reserved for queued model", "current_model", state.currentModel)
			return "waiting for route reserved for " + model + " to drain"
		}
		if state.currentModel == model && state.awaitingLoad && state.inFlight > 0 {
			return "waiting for " + model + " model load on route"
		}
		if state.currentModel == model && state.inFlight > 0 {
			// The blocker is persisted for every waiting job whenever it changes:
			// live token counts here rewrote ~300 rows per pass and slowed
			// refills to 3-4 s (2026-11-22). Keep it stable; numbers go to debug.
			m.log.Debug("simple llm route full", "route", route, "model", model, "jobs", state.inFlight, "reserved_tokens", m.simpleLLM.reservedTokensLocked(route), "typical_output", m.simpleLLM.expectedOutputLocked(model, 0))
			return "waiting for loaded " + model + " route capacity (context pool full)"
		}
	}
	// Every card that can run the model is busy with another one: say which,
	// not "no eligible route" (gemma looked unreachable while the worker's
	// only LLM card took turns between qwen, gemma and glm-ocr, 2026-11-28).
	for _, candidate := range candidates {
		if candidate.target.Cloud {
			continue
		}
		if state := m.simpleLLM.routes[candidate.target.ID]; state != nil && state.currentModel != "" && state.currentModel != model {
			return fmt.Sprintf("waiting for a card: %s is running %s", candidate.target.ID, state.currentModel)
		}
	}
	return fallback
}
