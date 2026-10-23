package workloads

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
)

type routeEFT struct {
	target Target
	finish float64
	wait   float64
	spread float64
}

type admissionEFTSnapshot struct {
	mu         sync.Mutex
	placements map[admissionRouteModelKey]planner.Placement
	loads      map[admissionRouteModelKey]admissionDrainEstimate
	speeds     map[admissionRouteModelKey]learnedSpeed
	active     map[admissionRouteModelKey][]activePlacement
	remaining  map[admissionRouteModelKey][]float64
	counts     map[admissionRouteModelKey]int
	throughput bool
}

type admissionRouteModelKey struct{ target, model string }

func (m *Manager) throughputObjectiveForAdmission(ctx context.Context) bool {
	if snapshot := snapshotFromContext(ctx); snapshot != nil {
		snapshot.eftMu.Lock()
		inputs := snapshot.eft
		snapshot.eftMu.Unlock()
		if inputs != nil {
			inputs.mu.Lock()
			throughput := inputs.throughput
			inputs.mu.Unlock()
			return throughput
		}
	}
	return m.throughputObjective()
}

// admissionEFTInputs snapshots all contended admission data once for the pass.
// Per-workload route scoring then operates only on these private copies.
func (m *Manager) admissionEFTInputs(ctx context.Context) *admissionEFTSnapshot {
	snapshot := snapshotFromContext(ctx)
	if snapshot != nil {
		snapshot.eftMu.Lock()
		if snapshot.eft != nil {
			cached := snapshot.eft
			snapshot.eftMu.Unlock()
			return cached
		}
		snapshot.eftMu.Unlock()
	}
	inputs := &admissionEFTSnapshot{
		placements: make(map[admissionRouteModelKey]planner.Placement), loads: make(map[admissionRouteModelKey]admissionDrainEstimate),
		speeds: make(map[admissionRouteModelKey]learnedSpeed), active: make(map[admissionRouteModelKey][]activePlacement),
		remaining: make(map[admissionRouteModelKey][]float64), counts: make(map[admissionRouteModelKey]int),
	}
	inputs.throughput = m.planner.lastThroughput.Load()
	if m.planner.mu.TryLock() {
		inputs.throughput = m.planner.objective.Effective() == planner.Throughput
		m.planner.lastThroughput.Store(inputs.throughput)
		for _, list := range [][]planner.Placement{m.planner.snapshotCache.Candidates, m.planner.snapshotCache.Placements} {
			for _, p := range list {
				key := admissionRouteModelKey{p.ID, p.Model}
				copy := p
				copy.Rates = make(map[int]planner.RateDistribution, len(p.Rates))
				for n, rates := range p.Rates {
					copy.Rates[n] = rates
				}
				if _, exists := inputs.placements[key]; !exists || p.Decode.Mean > 0 || p.Prompt.Mean > 0 {
					inputs.placements[key] = copy
				}
				if p.Load.Mean > 0 {
					inputs.loads[key] = admissionDrainEstimate{drain: p.Load.Mean, spread: math.Sqrt(p.Load.PredictiveVariance()), ok: true}
				}
			}
		}
		m.planner.mu.Unlock()
	}
	m.speeds.mu.Lock()
	for key, speed := range m.speeds.byKey {
		// Keys are target + NUL + model (see learnedSpeedKey).
		if split := strings.IndexByte(key, '\x00'); split >= 0 {
			inputs.speeds[admissionRouteModelKey{key[:split], key[split+1:]}] = *speed
		}
	}
	m.speeds.mu.Unlock()
	m.placementMu.Lock()
	for _, p := range m.activePlacements {
		key := admissionRouteModelKey{p.targetID, p.model}
		inputs.active[key] = append(inputs.active[key], p)
		inputs.counts[key]++
	}
	m.placementMu.Unlock()
	if snapshot != nil {
		snapshot.mu.Lock()
		rows := make(map[string]*domain.Workload, len(snapshot.positions))
		for id, position := range snapshot.positions {
			rows[id] = copySnapshotWorkload(snapshot.rows[position])
		}
		snapshot.mu.Unlock()
		for key, jobs := range inputs.active {
			for _, job := range jobs {
				inputs.remaining[key] = append(inputs.remaining[key], m.estimatedPlacementRemainingFromInputs(job, rows[job.workloadID], key, inputs))
			}
		}
	}
	if snapshot != nil {
		snapshot.eftMu.Lock()
		if snapshot.eft == nil {
			snapshot.eft = inputs
		} else {
			inputs = snapshot.eft
		}
		snapshot.eftMu.Unlock()
	}
	return inputs
}

func isEFTWaitBlocker(blocker string) bool {
	rest := strings.TrimPrefix(blocker, "waiting ")
	if rest == blocker {
		return false
	}
	digits := 0
	for digits < len(rest) && rest[digits] >= '0' && rest[digits] <= '9' {
		digits++
	}
	return digits > 0 && strings.HasPrefix(rest[digits:], "s for ")
}

func eftWaitBeatsStartNow(busy, startNow routeEFT) bool {
	if busy.wait <= 0 {
		return false
	}
	return startNow.finish-busy.finish > math.Hypot(busy.spread, startNow.spread)
}

func eftWaitDeadline(now time.Time, wait, spread float64, episodeDeadline *time.Time) time.Time {
	if episodeDeadline != nil {
		return *episodeDeadline
	}
	return now.Add(time.Duration((wait + spread) * float64(time.Second)))
}

func eftWaitFitsDeadline(now time.Time, wait float64, episodeDeadline *time.Time) bool {
	return episodeDeadline == nil || wait <= episodeDeadline.Sub(now).Seconds()
}

// routeEFTs uses only the already-built active placement snapshot. Service
// rates come from the planner's measured curve, then its calibration/pool
// fallback. A route with no usable rate is left to the existing ordering.
func (m *Manager) routeEFTs(ctx context.Context, targets []Target, model string, prompt, output float64, imageInput bool) map[string]routeEFT {
	if prompt <= 0 && output <= 0 {
		return nil
	}
	inputs := m.admissionEFTInputs(ctx)
	inputs.mu.Lock()
	defer inputs.mu.Unlock()
	result := make(map[string]routeEFT, len(targets))
	for _, target := range targets {
		pool, pooled := modelPool(target, model)
		if imageInput && pooled && pool.Vision != nil && !*pool.Vision {
			continue
		}
		slots := target.Slots
		contextLimit := target.ContextLimit
		decode, promptRate := 0.0, 0.0
		livePrompt, livePromptSamples := false, 0
		if pooled {
			slots, contextLimit, decode, promptRate = pool.Slots, pool.MaxRequestTokens, pool.DecodeTPS, pool.PromptTPS
		}
		// Learned request-level observations supersede calibration for both phases.
		key := admissionRouteModelKey{target.ID, model}
		if learned, ok := inputs.speeds[key]; ok && learned.samples >= learnedSpeedMinSamples {
			if learned.decode > 0 {
				decode = learned.decode
			}
			if learned.prompt > 0 {
				promptRate = learned.prompt
			}
			if learned.prompt > 0 {
				livePrompt, livePromptSamples = true, learned.samples
			}
		}
		if slots <= 0 {
			slots = 1
		}
		if contextLimit > 0 && prompt+output > float64(contextLimit) {
			continue
		}
		jobs := inputs.active[key]
		n := inputs.counts[key]
		placement := planner.Placement{ID: target.ID, Model: model, Slots: slots, DecodeTPS: decode, PromptTPS: promptRate}
		if candidate, ok := inputs.placements[key]; ok {
			placement.Decode, placement.Prompt, placement.Rates = candidate.Decode, candidate.Prompt, candidate.Rates
		}
		if livePrompt {
			measured := capability.Distribution{Mean: promptRate, Count: livePromptSamples}
			placement.Prompt = measured
			if placement.Rates == nil {
				placement.Rates = make(map[int]planner.RateDistribution)
			}
			rates := placement.Rates[1]
			rates.Prompt = measured
			placement.Rates[1] = rates
		}
		wait := 0.0
		if n >= slots {
			soonest := 0.0
			for _, remaining := range inputs.remaining[key] {
				if remaining > 0 && (soonest == 0 || remaining < soonest) {
					soonest = remaining
				}
			}
			wait = soonest
		}
		serviceConcurrency := min(n+1, slots)
		if serviceConcurrency < 1 {
			serviceConcurrency = 1
		}
		service, ok := planner.JobDuration(placement, prompt, output, serviceConcurrency)
		if !ok {
			continue
		}
		spread := jobPredictionSpread(placement, prompt, output, serviceConcurrency)
		cost := service
		if inputs.throughput && n > 0 {
			newConcurrency := min(n, slots)
			oldConcurrency := max(1, newConcurrency-1)
			incumbents := min(n, slots-1)
			weight := 1.0
			if n < slots {
				incumbents = n
				newConcurrency = n + 1
				oldConcurrency = n
			} else if n > 0 {
				// Any one of the currently running jobs may finish to free a slot.
				// Average the remaining-job slowdown across those possibilities.
				weight = float64(incumbents) / float64(n)
			}
			for _, job := range jobs {
				oldPrompt := float64(max(0, job.contextTokens-job.outputTokens))
				oldOutput := float64(max(0, job.outputTokens))
				before, beforeOK := planner.JobDuration(placement, oldPrompt, oldOutput, oldConcurrency)
				after, afterOK := planner.JobDuration(placement, oldPrompt, oldOutput, newConcurrency)
				if beforeOK && afterOK && after > before {
					cost += weight * (after - before)
				}
			}
		}
		load, loadSpread := 0.0, 0.0
		if !containsString(target.ResidentModels, model) {
			if estimate := inputs.loads[key]; estimate.ok {
				load, loadSpread = estimate.drain, estimate.spread
			}
		}
		result[target.ID] = routeEFT{target: target, wait: wait, finish: wait + load + cost, spread: math.Hypot(spread, loadSpread)}
	}
	return result
}

func jobPredictionSpread(p planner.Placement, prompt, output float64, concurrency int) float64 {
	variance := 0.0
	for _, phase := range []struct {
		tokens float64
		prompt bool
	}{{prompt, true}, {output, false}} {
		if phase.tokens <= 0 {
			continue
		}
		rate := planner.RateEstimate(p, concurrency, phase.prompt)
		if rate.Mean <= 0 {
			continue
		}
		v := rate.PredictiveVariance()
		if v == 0 {
			continue
		}
		d := phase.tokens * math.Sqrt(v) / (rate.Mean * rate.Mean)
		variance += d * d
	}
	return math.Sqrt(variance)
}

func (m *Manager) estimatedPlacementRemainingFromInputs(p activePlacement, row *domain.Workload, key admissionRouteModelKey, inputs *admissionEFTSnapshot) float64 {
	if row == nil || row.StartedAt == nil || row.ProgressTotal <= 0 {
		return 0
	}
	done := row.ProgressCurrent
	total := row.ProgressTotal
	if done <= 0 && row.Progress > 0 {
		done = int(float64(total) * row.Progress)
	}
	if done <= 0 || done >= total {
		return 0
	}
	placement, ok := inputs.placements[key]
	if !ok {
		return 0
	}
	placement.Rates = inputs.placements[key].Rates
	if sample, exists := inputs.speeds[key]; exists && sample.samples >= learnedSpeedMinSamples && sample.prompt > 0 {
		measured := capability.Distribution{Mean: sample.prompt, Count: sample.samples}
		placement.Prompt = measured
		if placement.Rates == nil {
			placement.Rates = make(map[int]planner.RateDistribution)
		}
		rates := placement.Rates[1]
		rates.Prompt = measured
		placement.Rates[1] = rates
	}
	full, known := planner.JobDuration(placement, float64(max(0, p.contextTokens-p.outputTokens)), float64(p.outputTokens), max(1, inputs.counts[key]))
	if !known {
		return 0
	}
	remaining := full * float64(total-done) / float64(total)
	elapsed := time.Since(*row.StartedAt).Seconds()
	if elapsed > 0 && row.Progress > 0 {
		observed := elapsed * (1 - row.Progress) / row.Progress
		if observed > 0 {
			remaining = (remaining + observed) / 2
		}
	}
	return remaining
}

func sortRoutesByEFT(targets []Target, estimates map[string]routeEFT) {
	sort.SliceStable(targets, func(i, j int) bool {
		a, aok := estimates[targets[i].ID]
		b, bok := estimates[targets[j].ID]
		if aok != bok {
			return aok
		}
		if aok && a.finish != b.finish {
			return a.finish < b.finish
		}
		return targets[i].ID < targets[j].ID
	})
}

func eftAlternatives(targets []Target, estimates map[string]routeEFT) []string {
	out := make([]string, 0, len(estimates)+1)
	for _, target := range targets {
		if e, ok := estimates[target.ID]; ok {
			out = append(out, fmt.Sprintf("EFT candidate %s: finish %.1f s (wait %.1f s)", target.ID, e.finish, e.wait))
		}
	}
	return out
}
