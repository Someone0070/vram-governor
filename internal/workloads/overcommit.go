package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/domain"
)

// Context pool over-admission. A llama.cpp route's context pool is shared by
// its requests, and each request reserves its prompt plus its whole output
// limit; the pipeline's 27B jobs reserve prompt + 20,000 tokens but usually
// write 5,000, so the pool held two jobs while most of it stayed empty.
//
// When the reservations are full, a job is still admitted if the context in
// actual use plus its prompt and a growth margin fits, up to overcommitFactor
// times the pool in reservations. A watchdog follows actual use; when the
// pool would fill within parkHorizon at the current writing rate, it pauses
// the job that has written least (only jobs whose client is not streaming,
// so nothing was delivered yet): its run is cancelled, llama.cpp moves its
// KV to the RAM prompt cache (--cache-idle-slots), and the job returns to the
// queue. It starts again once another job on the route has finished, and its
// prompt then comes back from RAM instead of being read again.

var (
	overcommitFactor  = 3.0
	parkInterval      = time.Second
	parkHorizon       = 20 * time.Second
	parkMinFree       = 1536
	parkCooldown      = 3 * time.Second
	maxParksPerJob    = 8
	overcommitMargin0 = 2048 // free tokens kept beyond a new job's prompt
	overcommitMarginN = 1024 // and per job already running
)

const parkedMessage = "paused: the context pool is nearly full; the job resumes when another finishes (its KV is kept in RAM)"

// backendParked reports a run the LB paused to free context.
func backendParked(failure error) bool {
	var backend *BackendError
	return errors.As(failure, &backend) && backend.Message == parkedMessage
}

// runProgressSource reports a background run's progress by its external id.
type runProgressSource interface {
	RunProgress(runID string) (LiveProgressSnapshot, bool)
}

// runParker pauses a background run.
type runParker interface {
	ParkRun(runID string, target Target, model string) bool
}

type asyncRunRef struct {
	adapter Adapter
	runID   string
}

// parkHold closes over-admission on a route after a pause until a job other
// than the paused one finishes there, so a paused job is not let straight
// back in and paused again.
type parkHold struct {
	at     time.Time
	victim string
}

type parkWatch struct {
	mu       sync.Mutex
	rate     map[string]float64 // target -> smoothed tokens/s written
	total    map[string]int64   // target -> tokens written at the last tick
	at       map[string]time.Time
	lastPark map[string]time.Time
	parks    map[string]int // workload -> times paused
}

// rememberAsyncRun records a background run so its progress can be read and
// it can be paused.
func (m *Manager) rememberAsyncRun(workloadID string, adapter Adapter, handle *domain.ExecutionHandle) {
	if handle == nil || handle.ExternalID == "" {
		return
	}
	if _, ok := adapter.(runProgressSource); ok {
		m.asyncRuns.Store(workloadID, asyncRunRef{adapter: adapter, runID: handle.ExternalID})
	}
}

func (m *Manager) asyncProgress(workloadID string) (LiveProgressSnapshot, bool) {
	value, ok := m.asyncRuns.Load(workloadID)
	if !ok {
		return LiveProgressSnapshot{}, false
	}
	ref := value.(asyncRunRef)
	return ref.adapter.(runProgressSource).RunProgress(ref.runID)
}

// placementUsage is the context a placed request occupies now: its prompt
// (as llama.cpp reports it once reading starts, estimated before) plus what
// it has written.
func (m *Manager) placementUsage(p activePlacement) (used int, written int64) {
	prompt := p.contextTokens - p.outputTokens
	if prompt < 0 {
		prompt = 0
	}
	live, ok := m.LiveProgress(p.workloadID)
	if !ok {
		return prompt, 0
	}
	if live.PromptTotal > 0 {
		prompt = int(live.PromptTotal)
	}
	return prompt + int(live.Tokens), live.Tokens
}

// poolAdmitLocked decides whether a request needing need tokens (prompt
// tokens of it) fits target's pool for model. It reports whether the request
// is admitted on actual use rather than reservations, or why it does not
// fit; parkable says whether the request itself could be paused. Callers
// hold placementMu.
func (m *Manager) poolAdmitLocked(targetID string, pool ModelPool, need, prompt int, parkable bool) (bool, string) {
	reserved, used, running, pausable := 0, 0, 0, 0
	for _, active := range m.activePlacements {
		if active.targetID != targetID {
			continue
		}
		reserved += active.contextTokens
		u, _ := m.placementUsage(active)
		used += u
		running++
		if active.parkable {
			pausable++
		}
	}
	if reserved == 0 || reserved+need <= pool.PoolTokens {
		return false, ""
	}
	full := fmt.Sprintf("context pool is full: %d of %d tokens reserved, %d more needed", reserved, pool.PoolTokens, need)
	// A job that cannot be paused itself (its client streams) is still let
	// in when running jobs can be paused to make room for it.
	if overcommitFactor <= 1 || !parkable && pausable == 0 {
		return false, full
	}
	if hold, held := m.parkHolds[targetID]; held {
		return false, fmt.Sprintf("context pool is full: a job was paused at %s; new jobs wait until one finishes", hold.at.Format(time.TimeOnly))
	}
	if float64(reserved+need) > float64(pool.PoolTokens)*overcommitFactor {
		return false, full
	}
	if margin := overcommitMargin0 + overcommitMarginN*running; used+prompt+margin > pool.PoolTokens {
		return false, fmt.Sprintf("context pool is full: %d of %d tokens in use, %d more needed", used, pool.PoolTokens, prompt+margin)
	}
	return true, ""
}

// clearParkHoldLocked reopens over-admission on a route once a job other
// than the paused one has finished there. Callers hold placementMu.
func (m *Manager) clearParkHoldLocked(targetID, workloadID string) {
	if hold, held := m.parkHolds[targetID]; held && hold.victim != workloadID {
		delete(m.parkHolds, targetID)
	}
}

func (m *Manager) parkWatchdogLoop(ctx context.Context) {
	ticker := time.NewTicker(parkInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.checkOvercommittedPools(ctx, time.Now())
		}
	}
}

type parkCandidate struct {
	placement activePlacement
	written   int64
}

// checkOvercommittedPools pauses a job on every route whose pool would fill
// within parkHorizon.
func (m *Manager) checkOvercommittedPools(ctx context.Context, now time.Time) {
	type routeState struct {
		reserved, used int
		written        int64
		jobs           []parkCandidate
	}
	routes := make(map[string]*routeState)
	m.placementMu.Lock()
	for _, active := range m.activePlacements {
		if active.contextTokens <= 0 || active.model == "" {
			continue
		}
		state := routes[active.targetID]
		if state == nil {
			state = &routeState{}
			routes[active.targetID] = state
		}
		used, written := m.placementUsage(active)
		state.reserved += active.contextTokens
		state.used += used
		state.written += written
		state.jobs = append(state.jobs, parkCandidate{placement: active, written: written})
	}
	m.placementMu.Unlock()

	w := &m.parkWatch
	w.mu.Lock()
	if w.rate == nil {
		w.rate, w.total, w.at, w.lastPark, w.parks = map[string]float64{}, map[string]int64{}, map[string]time.Time{}, map[string]time.Time{}, map[string]int{}
	}
	for targetID := range w.total {
		if routes[targetID] == nil {
			delete(w.total, targetID)
			delete(w.rate, targetID)
			delete(w.at, targetID)
		}
	}
	type parkOrder struct {
		target Target
		victim activePlacement
		free   int
		rate   float64
	}
	var orders []parkOrder
	for targetID, state := range routes {
		// writing rate of the whole route, smoothed over a few ticks
		if last, ok := w.at[targetID]; ok && now.After(last) {
			delta := state.written - w.total[targetID]
			if delta >= 0 {
				sample := float64(delta) / now.Sub(last).Seconds()
				w.rate[targetID] = 0.7*w.rate[targetID] + 0.3*sample
			}
		}
		w.total[targetID], w.at[targetID] = state.written, now
		target := m.targetByID(targetID)
		pool, pooled := modelPool(target, state.jobs[0].placement.model)
		if !pooled || state.reserved <= pool.PoolTokens || len(state.jobs) < 2 || now.Sub(w.lastPark[targetID]) < parkCooldown {
			continue // reservations fit: nothing can overflow
		}
		free := pool.PoolTokens - state.used
		need := int(w.rate[targetID] * parkHorizon.Seconds())
		if need < parkMinFree {
			need = parkMinFree
		}
		if free >= need {
			continue
		}
		var victim *parkCandidate
		for i := range state.jobs {
			job := &state.jobs[i]
			if !job.placement.parkable || w.parks[job.placement.workloadID] >= maxParksPerJob {
				continue
			}
			if _, ok := m.asyncRuns.Load(job.placement.workloadID); !ok {
				continue
			}
			if victim == nil || job.written < victim.written {
				victim = job
			}
		}
		if victim == nil {
			continue
		}
		w.lastPark[targetID] = now
		w.parks[victim.placement.workloadID]++
		orders = append(orders, parkOrder{target: target, victim: victim.placement, free: free, rate: w.rate[targetID]})
	}
	for id := range w.parks {
		if _, running := m.asyncRuns.Load(id); !running && len(w.parks) > 1024 {
			delete(w.parks, id)
		}
	}
	w.mu.Unlock()

	for _, order := range orders {
		value, ok := m.asyncRuns.Load(order.victim.workloadID)
		if !ok {
			continue
		}
		ref := value.(asyncRunRef)
		parker, ok := ref.adapter.(runParker)
		if !ok {
			continue
		}
		m.placementMu.Lock()
		if m.parkHolds == nil {
			m.parkHolds = make(map[string]parkHold)
		}
		m.parkHolds[order.target.ID] = parkHold{at: now, victim: order.victim.workloadID}
		m.placementMu.Unlock()
		if !parker.ParkRun(ref.runID, order.target, order.victim.model) {
			m.placementMu.Lock()
			if hold := m.parkHolds[order.target.ID]; hold.victim == order.victim.workloadID {
				delete(m.parkHolds, order.target.ID)
			}
			m.placementMu.Unlock()
			continue
		}
		m.log.Info("context pool nearly full; pausing the job that has written least (its KV goes to RAM)",
			"target_id", order.target.ID, "workload_id", order.victim.workloadID, "free_tokens", order.free, "tokens_per_s", int(order.rate))
		m.audit(ctx, "", order.victim.workloadID, "workload.parked", "info", map[string]any{"target_id": order.target.ID, "free_tokens": order.free, "tokens_per_s": order.rate})
	}
}

// RunProgress reports a background llama.cpp run's progress.
func (a *HTTPAdapter) RunProgress(runID string) (LiveProgressSnapshot, bool) {
	a.runMu.Lock()
	run := a.runs[runID]
	a.runMu.Unlock()
	if run == nil || run.done || run.progress == nil {
		return LiveProgressSnapshot{}, false
	}
	p := run.progress
	return LiveProgressSnapshot{Tokens: p.tokens.Load(), MaxTokens: p.maxTokens, PromptProcessed: p.promptProcessed.Load(), PromptTotal: p.promptTotal.Load()}, true
}

// ParkRun cancels a background run so that it ends as paused, then sends
// the router a one-token request: starting any task makes llama.cpp move
// idle slots - the paused one now - to its RAM prompt cache and free their
// KV (otherwise a full pool purges them unsaved).
func (a *HTTPAdapter) ParkRun(runID string, target Target, model string) bool {
	a.runMu.Lock()
	run := a.runs[runID]
	if run == nil || run.done || run.cancel == nil {
		a.runMu.Unlock()
		return false
	}
	run.parked = true
	cancel := run.cancel
	a.runMu.Unlock()
	cancel()
	go func() {
		time.Sleep(time.Second) // llama.cpp notices the closed stream within a step
		body, _ := json.Marshal(map[string]any{"model": model, "prompt": " ", "n_predict": 1, "cache_prompt": false})
		ctx, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		_, _, _, _ = a.request(ctx, "POST", strings.TrimRight(target.Endpoint, "/")+"/completion", target.Authorization, body)
	}()
	return true
}
