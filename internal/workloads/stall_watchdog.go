package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"vram-governor/internal/domain"
)

const (
	routeStallWindow       = 30 * time.Minute
	routeStallQuarantine   = 30 * time.Minute
	routeStallGapFactor    = 3
	routeStallMaxGapSample = 128
	// A stall needs at least the lease TTL without progress; a job running
	// for less than this is never probed, so short jobs cost no /slots call.
	routeStallMinRunning = 30 * time.Second
)

type routeStallSlot struct {
	lastAt          time.Time
	lastPromptDone  int64
	lastDecoded     int64
	taskID          int64
	maxPromptDone   int64
	maxDecoded      int64
	noProgressSince time.Time
	promptRate      float64
	decodeGaps      []time.Duration
	fired           bool
}

type routeStallCount struct {
	count           int
	firstAt         time.Time
	quarantineUntil time.Time
	lastReason      string
}

type routeStallWatchdog struct {
	mu          sync.Mutex
	slots       map[string]*routeStallSlot
	counts      map[string]routeStallCount
	inflight    map[string]bool
	unreachable map[string]bool
	stalledJobs map[string]bool
	running     atomic.Bool // one background sweep at a time
}

type retryBeforeDeliveryError struct{ cause error }

func (e *retryBeforeDeliveryError) Error() string { return e.cause.Error() }
func (e *retryBeforeDeliveryError) Unwrap() error { return e.cause }

// startRouteStallCheck runs the sweep off the manager loop: router probes go
// through node tunnels and a hung router must not delay admission.
func (m *Manager) startRouteStallCheck(ctx context.Context, now time.Time) {
	if !m.routeStallWatch.running.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer m.routeStallWatch.running.Store(false)
		m.checkRouteStalls(ctx, now)
	}()
}

type llamaSlotTelemetry struct {
	ID              int   `json:"id"`
	TaskID          int64 `json:"id_task"`
	Processing      bool  `json:"is_processing"`
	PromptTokens    int64 `json:"n_prompt_tokens"`
	PromptProcessed int64 `json:"n_prompt_tokens_processed"`
	NextToken       []struct {
		Decoded int64 `json:"n_decoded"`
	} `json:"next_token"`
}

type routeStall struct {
	target   Target
	model    string
	slot     int
	forFor   time.Duration
	position int64
}

func (m *Manager) checkRouteStalls(ctx context.Context, now time.Time) {
	rows, err := m.listWorkloads(m.withWorkloadSnapshot(ctx))
	if err != nil {
		return
	}
	type routeModel struct {
		target Target
		model  string
	}
	routes := map[string]routeModel{}
	for _, row := range rows {
		if row.Status != domain.WorkloadRunning || row.Plan == nil || row.Plan.Model == "" {
			continue
		}
		if row.StartedAt == nil || now.Sub(*row.StartedAt) < max(m.leaseTTL, routeStallMinRunning) {
			continue
		}
		target := m.targetByID(row.Plan.TargetID)
		if target.Cloud || target.ID == "" || target.Endpoint == "" || target.Adapter != "llamacpp" && target.Adapter != "llama" {
			continue
		}
		key := target.ID + "\x00" + row.Plan.Model
		routes[key] = routeModel{target: target, model: row.Plan.Model}
	}
	for _, route := range routes {
		if ctx.Err() != nil {
			return
		}
		if m.routeStallQuarantined(route.target.ID, route.model, now) {
			continue
		}
		slots, err := m.readRouteSlots(ctx, route.target, route.model)
		if err != nil {
			continue
		}
		stall := m.observeRouteSlots(route.target, route.model, slots, now)
		if stall != nil {
			m.handleRouteStall(ctx, *stall, now)
		}
	}
}

func (m *Manager) readRouteSlots(ctx context.Context, target Target, model string) ([]llamaSlotTelemetry, error) {
	m.mu.RLock()
	adapter, _ := m.adapters[target.Adapter].(*HTTPAdapter)
	m.mu.RUnlock()
	if adapter == nil || adapter.kind != "llama" {
		return nil, errors.New("route does not use llama HTTP adapter")
	}
	requestCtx, cancel := context.WithTimeout(ctx, runtimeFailureProbeTimeout)
	defer cancel()
	body, status, _, err := adapter.request(requestCtx, http.MethodGet,
		strings.TrimRight(target.Endpoint, "/")+"/slots?model="+url.QueryEscape(model), target.Authorization, nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("router /slots returned %d", status)
	}
	var slots []llamaSlotTelemetry
	if err := json.Unmarshal(body, &slots); err != nil {
		return nil, err
	}
	return slots, nil
}

// readRouteDispatchMetrics samples the router endpoint exposed through the
// node's runtime SSH tunnel. llama.cpp's /metrics endpoint stays available
// while child slots are busy or changing models; /slots remains a compatibility
// fallback for older routers.
func (m *Manager) readRouteDispatchMetrics(ctx context.Context, target Target, model string, calibratedSlots int) (int, int, error) {
	m.mu.RLock()
	adapter, _ := m.adapters[target.Adapter].(*HTTPAdapter)
	m.mu.RUnlock()
	if adapter == nil || adapter.kind != "llama" {
		return 0, 0, errors.New("route does not use llama HTTP adapter")
	}
	requestCtx, cancel := context.WithTimeout(ctx, runtimeFailureProbeTimeout)
	defer cancel()
	metricsURL := strings.TrimRight(target.Endpoint, "/") + "/metrics?model=" + url.QueryEscape(model)
	body, status, _, metricsErr := adapter.request(requestCtx, http.MethodGet, metricsURL, target.Authorization, nil)
	if metricsErr == nil && status == http.StatusOK {
		if busy, ok := llamaProcessingMetric(body); ok && calibratedSlots > 0 {
			return calibratedSlots, busy, nil
		}
	}
	slots, slotsErr := m.readRouteSlots(ctx, target, model)
	if slotsErr != nil {
		if metricsErr != nil {
			return 0, 0, fmt.Errorf("router /metrics: %v; /slots: %w", metricsErr, slotsErr)
		}
		return 0, 0, fmt.Errorf("router /metrics returned %d or lacked requests_processing; /slots: %w", status, slotsErr)
	}
	busy := 0
	for _, slot := range slots {
		if slot.Processing {
			busy++
		}
	}
	return len(slots), busy, nil
}

func llamaProcessingMetric(body []byte) (int, bool) {
	for _, line := range strings.Split(string(body), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		name := fields[0]
		if i := strings.IndexByte(name, '{'); i >= 0 {
			name = name[:i]
		}
		if name != "llamacpp:requests_processing" && name != "llamacpp_requests_processing" {
			continue
		}
		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil || value < 0 || value > float64(^uint(0)>>1) {
			return 0, false
		}
		return int(math.Ceil(value)), true
	}
	return 0, false
}

func (m *Manager) observeRouteSlots(target Target, model string, slots []llamaSlotTelemetry, now time.Time) *routeStall {
	w := &m.routeStallWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.slots == nil {
		w.slots = map[string]*routeStallSlot{}
	}
	seen := map[string]bool{}
	var stalled *routeStall
	// slots share the route's prefill: a slot can wait behind every other
	// slot's remaining prompt without anything being wrong
	var routePrompt int64
	for _, observed := range slots {
		if observed.Processing {
			routePrompt += observed.PromptTokens
		}
	}
	for index, observed := range slots {
		slotID := observed.ID
		if slotID == 0 && index != 0 {
			slotID = index
		}
		key := target.ID + "\x00" + model + "\x00" + fmt.Sprint(slotID)
		seen[key] = true
		state := w.slots[key]
		// A slot last seen long ago belongs to an earlier load of the model
		// (it is only cleaned up while the model is polled): starting from its
		// old clock declared a freshly reloaded Qwen3.8 27B "stalled for 1h2m"
		// at its first poll, unloaded it and requeued six running jobs, again
		// on every retry (2026-10-27).
		if state != nil && now.Sub(state.lastAt) > routeStallStaleAfter(m.leaseTTL) {
			state = nil
		}
		if state == nil {
			state = &routeStallSlot{lastAt: now, noProgressSince: now, lastPromptDone: observed.PromptProcessed, lastDecoded: decodedTokens(observed),
				taskID: observed.TaskID, maxPromptDone: observed.PromptProcessed, maxDecoded: decodedTokens(observed)}
			w.slots[key] = state
			continue
		}
		elapsed := now.Sub(state.lastAt)
		decoded := decodedTokens(observed)
		if elapsed > 0 {
			if delta := observed.PromptProcessed - state.lastPromptDone; delta > 0 {
				state.promptRate = float64(delta) / elapsed.Seconds()
			}
			if delta := decoded - state.lastDecoded; delta > 0 {
				gap := elapsed / time.Duration(delta)
				state.decodeGaps = append(state.decodeGaps, gap)
				if len(state.decodeGaps) > routeStallMaxGapSample {
					state.decodeGaps = append([]time.Duration(nil), state.decodeGaps[len(state.decodeGaps)-routeStallMaxGapSample:]...)
				}
			}
		}
		if observed.TaskID != state.taskID {
			// a new request on this slot starts its own no-progress clock
			state.taskID, state.maxPromptDone, state.maxDecoded = observed.TaskID, 0, 0
			state.noProgressSince, state.fired = now, false
		}
		// Only moving past the furthest point counts: a router stuck
		// re-processing the same prompt (context checkpoint loop) moves its
		// counters back and forth without ever finishing.
		progress := observed.PromptProcessed > state.maxPromptDone || decoded > state.maxDecoded
		if observed.PromptProcessed > state.maxPromptDone {
			state.maxPromptDone = observed.PromptProcessed
		}
		if decoded > state.maxDecoded {
			state.maxDecoded = decoded
		}
		if !observed.Processing {
			state.noProgressSince = now
			state.fired = false
		} else if progress {
			state.noProgressSince = now
			state.fired = false
		} else if !state.fired {
			bound := routeStallBound(target, model, routePrompt, state.promptRate, state.decodeGaps, m.leaseTTL)
			if now.Sub(state.noProgressSince) > bound {
				state.fired = true
				stalled = &routeStall{target: target, model: model, slot: slotID, forFor: now.Sub(state.noProgressSince), position: decoded}
			}
		}
		state.lastAt, state.lastPromptDone, state.lastDecoded = now, observed.PromptProcessed, decoded
	}
	for key := range w.slots {
		if strings.HasPrefix(key, target.ID+"\x00"+model+"\x00") && !seen[key] {
			delete(w.slots, key)
		}
	}
	return stalled
}

// routeStallStaleAfter is how long a slot may go unobserved before its
// tracked state is considered to belong to an earlier load.
func routeStallStaleAfter(leaseTTL time.Duration) time.Duration {
	if leaseTTL < 30*time.Second {
		return 30 * time.Second
	}
	return leaseTTL
}

func decodedTokens(slot llamaSlotTelemetry) int64 {
	var decoded int64
	for _, token := range slot.NextToken {
		if token.Decoded > decoded {
			decoded = token.Decoded
		}
	}
	return decoded
}

func routeStallBound(target Target, model string, promptTokens int64, measuredPromptRate float64, gaps []time.Duration, leaseTTL time.Duration) time.Duration {
	if measuredPromptRate <= 0 {
		measuredPromptRate = target.ModelPools[model].PromptTPS
	}
	promptBound := time.Duration(0)
	if measuredPromptRate > 0 && promptTokens > 0 {
		promptBound = time.Duration(float64(time.Second) * routeStallGapFactor * float64(promptTokens) / measuredPromptRate)
	}
	gapBound := time.Duration(0)
	if len(gaps) > 0 {
		ordered := append([]time.Duration(nil), gaps...)
		sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
		p99 := ordered[(len(ordered)*99-1)/100]
		gapBound = time.Duration(routeStallGapFactor) * p99
	}
	if gapBound > promptBound {
		promptBound = gapBound
	}
	return promptBound + leaseTTL
}

func (m *Manager) handleRouteStall(ctx context.Context, stall routeStall, now time.Time) {
	key := stall.target.ID + "\x00" + stall.model
	w := &m.routeStallWatch
	w.mu.Lock()
	if w.inflight == nil {
		w.inflight = map[string]bool{}
	}
	if w.inflight[key] {
		w.mu.Unlock()
		return
	}
	w.inflight[key] = true
	if w.counts == nil {
		w.counts = map[string]routeStallCount{}
	}
	count := w.counts[key]
	if count.firstAt.IsZero() || now.Sub(count.firstAt) > routeStallWindow {
		count = routeStallCount{firstAt: now}
	}
	count.count++
	reason := fmt.Sprintf("stalled: no tokens for %s at position %d", stall.forFor.Round(time.Second), stall.position)
	count.lastReason = reason
	quarantine := count.count >= 2
	if quarantine {
		count.quarantineUntil = now.Add(routeStallQuarantine)
	}
	w.counts[key] = count
	w.mu.Unlock()
	defer func() { w.mu.Lock(); delete(w.inflight, key); w.mu.Unlock() }()

	var failure error = &BackendError{TargetID: stall.target.ID, Retryable: true, Message: reason}
	var stalledIDs []string
	rows, err := m.listWorkloads(m.withWorkloadSnapshot(ctx))
	if err == nil {
		for _, row := range rows {
			if row.Status != domain.WorkloadRunning || row.Plan == nil || row.Plan.TargetID != stall.target.ID || row.Plan.Model != stall.model {
				continue
			}
			m.mu.RLock()
			reservation := m.reservations[row.Request.ID]
			adapter := m.adapters[row.Request.Adapter]
			handle := row.Execution
			session, cancel := m.streamSessions[row.Request.ID], m.cancels[row.Request.ID]
			m.mu.RUnlock()
			if reservation != nil {
				if handle == nil {
					m.placementMu.Lock()
					handle = reservation.backendHandle
					m.placementMu.Unlock()
				}
			}
			if row.Request.InteractiveStream && session != nil {
				workloadFailure := m.routeStallWorkloadFailure(row, stall, failure)
				var preDelivery *retryBeforeDeliveryError
				session.mu.Lock()
				session.routeStallFailure = workloadFailure
				session.routeStallBeforeDelivery = errors.As(workloadFailure, &preDelivery)
				beforeDelivery := session.routeStallBeforeDelivery
				session.mu.Unlock()
				if err := m.cancelReservationBackend(ctx, reservation, adapter, handle, stall.target); err != nil {
					m.log.Warn("route stall stop failed", "workload_id", row.Request.ID, "error", err)
					continue
				}
				m.confirmReservationBackendStopped(reservation)
				m.markRouteStallJobStopped(row.Request.ID)
				stalledIDs = append(stalledIDs, row.Request.ID)
				if cancel != nil {
					cancel()
				}
				if session.isDisconnected() && row.Request.EdgeRequestID == "" {
					if err := m.cancelDisconnectedStream(context.WithoutCancel(ctx), row); err != nil {
						m.log.Warn("disconnected stalled stream cancellation remains pending", "workload_id", row.Request.ID, "error", err)
					}
					continue
				}
				if beforeDelivery {
					reset := !m.streamBytesForwarded(row)
					if reset && durableInference(row.Request) {
						reset = m.resetUndeliveredInferenceStream(row.Request.ID)
					}
					if reset {
						session.mu.Lock()
						session.delivered = false
						session.transcript = nil
						session.partial = newStreamAggregate(row.Request.WorkloadType == WorkloadTypeCompletion)
						session.mu.Unlock()
						if !session.isDisconnected() {
							if m.retryProviderFailure(context.WithoutCancel(ctx), row, stall.target, workloadFailure) {
								if err := m.releaseTarget(context.WithoutCancel(ctx), reservation); err != nil {
									m.log.Warn("stalled stream route release remains pending", "workload_id", row.Request.ID, "error", err)
								}
								continue
							}
						}
					} else {
						workloadFailure = fmt.Errorf("route stalled after stream output was forwarded; retry would duplicate content: %s", failure)
						session.mu.Lock()
						session.routeStallFailure = workloadFailure
						session.routeStallBeforeDelivery = false
						session.mu.Unlock()
					}
				}
				if reservation != nil {
					m.retryProviderFailureAfterReservation(context.WithoutCancel(ctx), row, stall.target, reservation, workloadFailure)
				} else if !m.retryProviderFailure(context.WithoutCancel(ctx), row, stall.target, workloadFailure) {
					m.fail(context.WithoutCancel(ctx), row, workloadFailure.Error())
				}
				continue
			}
			if reservation != nil {
				if err := m.cancelReservationBackend(ctx, reservation, adapter, handle, stall.target); err != nil {
					m.log.Warn("route stall stop failed", "workload_id", row.Request.ID, "error", err)
					continue
				}
				m.confirmReservationBackendStopped(reservation)
				m.markRouteStallJobStopped(row.Request.ID)
				stalledIDs = append(stalledIDs, row.Request.ID)
				workloadFailure := m.routeStallWorkloadFailure(row, stall, failure)
				m.retryProviderFailureAfterReservation(ctx, row, stall.target, reservation, workloadFailure)
			} else {
				workloadFailure := m.routeStallWorkloadFailure(row, stall, failure)
				m.markRouteStallJobStopped(row.Request.ID)
				stalledIDs = append(stalledIDs, row.Request.ID)
				if !m.retryProviderFailure(ctx, row, stall.target, workloadFailure) {
					m.fail(ctx, row, workloadFailure.Error())
				}
			}
		}
	}
	defer func() {
		w.mu.Lock()
		for _, id := range stalledIDs {
			delete(w.stalledJobs, id)
		}
		w.mu.Unlock()
	}()
	w.mu.Lock()
	if w.unreachable == nil {
		w.unreachable = map[string]bool{}
	}
	w.mu.Unlock()
	if err := m.waitRouteModelDrained(ctx, stall.target.ID, stall.model); err != nil {
		m.log.Warn("route stall unload skipped because route did not drain", "target_id", stall.target.ID, "model", stall.model, "error", err)
		if quarantine {
			m.log.Error("route model quarantined after repeated stalls", "target_id", stall.target.ID, "model", stall.model, "until", count.quarantineUntil)
		}
		return
	}
	if _, err := m.readRouteSlots(ctx, stall.target, stall.model); err != nil {
		w.mu.Lock()
		logOnce := !w.unreachable[key]
		w.unreachable[key] = true
		w.mu.Unlock()
		if logOnce {
			m.log.Warn("route stall unload skipped because router is unreachable; relying on node-loss handling", "target_id", stall.target.ID, "model", stall.model, "error", err)
		}
		if quarantine {
			m.log.Error("route model quarantined after repeated stalls", "target_id", stall.target.ID, "model", stall.model, "until", count.quarantineUntil)
		}
		return
	}
	w.mu.Lock()
	delete(w.unreachable, key)
	w.mu.Unlock()
	keyID := fmt.Sprintf("route-stall:%s:%s:%d", stall.target.ID, stall.model, now.UnixNano())
	if _, _, err := m.ConfigureResidency(ctx, stall.target.ID, stall.model, domain.ResidencyColdDisk, domain.ResidencyAuto, "route-stall-watchdog", keyID); err != nil {
		m.log.Error("route stall model unload failed", "target_id", stall.target.ID, "model", stall.model, "error", err)
	}
	if quarantine {
		m.log.Error("route model quarantined after repeated stalls", "target_id", stall.target.ID, "model", stall.model, "until", count.quarantineUntil)
	}
}

func (m *Manager) markRouteStallJobStopped(id string) {
	w := &m.routeStallWatch
	w.mu.Lock()
	if w.stalledJobs == nil {
		w.stalledJobs = map[string]bool{}
	}
	w.stalledJobs[id] = true
	w.mu.Unlock()
}

func (m *Manager) routeStallWorkloadFailure(row *domain.Workload, stall routeStall, failure error) error {
	if row.Request.InteractiveStream {
		if stall.position == 0 && !m.streamBytesForwarded(row) {
			return &retryBeforeDeliveryError{cause: failure}
		}
		return fmt.Errorf("route stalled after stream output was forwarded; retry would duplicate content: %s", failure)
	}
	return failure
}

func (m *Manager) waitRouteModelDrained(ctx context.Context, targetID, model string) error {
	deadline := time.NewTimer(max(m.leaseTTL, leaseCleanupTimeout))
	defer deadline.Stop()
	// each check lists workloads; drain takes seconds, so poll gently
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		rows, err := m.listWorkloads(m.withWorkloadSnapshot(ctx))
		if err != nil {
			return err
		}
		busy := false
		for _, row := range rows {
			if row.Status == domain.WorkloadRunning && row.Plan != nil && row.Plan.TargetID == targetID && row.Plan.Model == model {
				m.routeStallWatch.mu.Lock()
				stalled := m.routeStallWatch.stalledJobs[row.Request.ID]
				m.routeStallWatch.mu.Unlock()
				if stalled {
					continue
				}
				busy = true
				break
			}
		}
		if !busy {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return errors.New("route still has running work after the bounded drain window")
		case <-ticker.C:
		}
	}
}

func (m *Manager) routeStallQuarantined(targetID, model string, now time.Time) bool {
	w := &m.routeStallWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.counts[targetID+"\x00"+model].quarantineUntil.After(now)
}

func (m *Manager) routeStallQuarantines(targetID string, now time.Time) map[string]string {
	w := &m.routeStallWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	result := map[string]string{}
	for key, count := range w.counts {
		if count.quarantineUntil.After(now) && strings.HasPrefix(key, targetID+"\x00") {
			model := strings.TrimPrefix(key, targetID+"\x00")
			result[model] = fmt.Sprintf("route stall quarantine until %s: %s", count.quarantineUntil.UTC().Format(time.RFC3339), count.lastReason)
		}
	}
	return result
}
