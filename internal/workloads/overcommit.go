package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"sort"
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
// actual use plus its prompt and the growth expected before the LB could
// react fits. A watchdog follows actual use; when the pool would fill before
// a pause could free room (the route's measured writing rate times its
// measured pause time), it pauses the job with the least invested work at
// a safe delta boundary, including streams: its run is cancelled and the job
// returns to the queue. The runtime may retain its KV in RAM; if that cache is
// disabled or evicted, resume safely reads the prompt again. Nothing here is a fixed limit: the
// margins come from what each route is measured doing.
//
// A stream keeps its client attached: before output it replays, and after
// output it prefills the forwarded assistant text and sends only new deltas.
// Tool calls are never split; reasoning-only streams are the last resort.

var (
	parkInterval = time.Second     // how often actual use is sampled
	parkLatency0 = 5 * time.Second // pause time assumed until one is measured
)

const parkedMessage = "paused: the context pool is nearly full; the job resumes when another finishes"

// backendParked reports a run the LB paused to free context.
func backendParked(failure error) bool {
	var backend *BackendError
	return errors.As(failure, &backend) && backend.Message == parkedMessage
}

// runProgressSource reports a background run's progress by its external id.
type runProgressSource interface {
	RunProgress(runID string) (LiveProgressSnapshot, bool)
}

// runParker pauses a backend run.
type runParker interface {
	ParkRun(runID string, target Target, model string) bool
}

type asyncRunRef struct {
	adapter Adapter
	runID   string
	session *streamSession
}

// parkHold closes over-admission on a route after a pause until a job other
// than the paused one finishes there, so a paused job is not let straight
// back in and paused again.
type parkHold struct {
	at         time.Time
	victim     string
	victimGone bool // the paused run has ended and freed its context
}

type parkWatch struct {
	mu      sync.Mutex
	rate    map[string]float64 // target -> smoothed tokens/s written
	total   map[string]int64   // target -> tokens written at the last tick
	at      map[string]time.Time
	latency map[string]time.Duration // target -> measured pause-to-freed time
	parks   map[string]parkRecord    // workload -> its pauses
	// throughput curve (throughput.go)
	curves          map[string]map[int]*tpsStat // target -> job count -> combined tok/s
	prevTokens      map[string]int64            // workload -> tokens written at the last tick
	prevSet         map[string]string           // target -> its jobs at the last tick
	prevAt          map[string]time.Time
	answers         map[string][]answerSample // model -> recent finished output lengths
	peakConcurrency map[string]int
	persistCurve    func(string, string, int, float64, time.Time)
	shared          map[string]time.Time // workload -> last seen running beside another job
}

type parkRecord struct {
	count   int
	written int64 // tokens it had written, summed over its pauses
	last    time.Time
}

func (w *parkWatch) initLocked() {
	if w.rate == nil {
		w.rate, w.total, w.at = map[string]float64{}, map[string]int64{}, map[string]time.Time{}
		w.latency, w.parks = map[string]time.Duration{}, map[string]parkRecord{}
	}
}

// reactionLocked is how long the pool must last for a pause to free room:
// the route's measured pause time, plus one sampling period.
func (w *parkWatch) reactionLocked(targetID string) time.Duration {
	latency, ok := w.latency[targetID]
	if !ok {
		latency = parkLatency0
	}
	return latency + parkInterval
}

// rateLocked is target's measured writing rate; before the first sample,
// the calibrated speed of one stream per job.
func (w *parkWatch) rateLocked(targetID string, pool ModelPool, jobs int) float64 {
	if _, sampled := w.at[targetID]; sampled {
		return w.rate[targetID]
	}
	return pool.DecodeTPS * float64(jobs)
}

// growthLocked is how many tokens target's jobs write before the LB can
// react, with one more job writing alongside them. Callers hold placementMu.
func (m *Manager) growthLocked(targetID string, pool ModelPool, running int) int {
	w := &m.parkWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	w.initLocked()
	rate := w.rateLocked(targetID, pool, running)
	if running > 0 {
		rate = rate * float64(running+1) / float64(running)
	}
	return int(rate * w.reactionLocked(targetID).Seconds())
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
	if p.engineQueued {
		if _, alive := m.asyncProgress(p.workloadID); !alive {
			return 0, 0
		}
	}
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
		return prompt + int(max(int64(0), live.Tokens-live.PrefilledTokens)), live.Tokens
	}
	return prompt + int(live.Tokens), live.Tokens
}

// poolAdmitLocked decides whether a request needing need tokens (prompt
// tokens of it) fits target's pool for model. It reports whether the request
// is admitted on actual use rather than reservations, or why it does not
// fit. Streaming and background requests use the same admission rule.
// Callers hold placementMu.
func (m *Manager) poolAdmitLocked(targetID string, pool ModelPool, need, prompt int, _ bool, models ...string) (bool, string) {
	return m.poolAdmitForWorkloadLocked(targetID, pool, need, prompt, nil, models...)
}

func (m *Manager) poolAdmitForWorkloadLocked(targetID string, pool ModelPool, need, prompt int, workload *domain.Workload, models ...string) (bool, string) {
	reserved, used, running := 0, 0, 0
	model := ""
	for _, active := range m.activePlacements {
		if active.targetID != targetID {
			continue
		}
		if active.engineQueued {
			if _, alive := m.asyncProgress(active.workloadID); !alive {
				continue
			}
		}
		reserved += active.contextTokens
		u, _ := m.placementUsage(active)
		used += u
		running++
		model = active.model
	}
	used = m.runtimePoolUsageLocked(targetID, used)
	if reason := m.throughputAllowsLocked(targetID, running); reason != "" {
		model := ""
		if len(models) > 0 {
			model = models[0]
		}
		if workload == nil || !m.waitedFairShareLocked(targetID, running, model, workload, time.Now()) {
			return false, reason
		}
	}
	if reserved == 0 || reserved+need <= pool.PoolTokens {
		return false, ""
	}
	if hold, held := m.parkHolds[targetID]; held {
		return false, fmt.Sprintf("context pool is full: a job was paused at %s; new jobs wait until one finishes", hold.at.Format(time.TimeOnly))
	}
	if len(models) > 0 {
		model = models[0]
	}
	growth := m.answerGrowthLocked(targetID, model, pool, running, need-prompt)
	if used+prompt+growth > pool.PoolTokens {
		return false, fmt.Sprintf("context pool is full: %d of %d tokens in use, %d more needed", used, pool.PoolTokens, prompt+growth)
	}
	return true, ""
}

// waitedFairShareLocked lets a long-waiting request take a newly free slot
// after at least one measured job-duration of queueing. The route's observed
// aggregate curve supplies per-job throughput; active request bounds supply
// the workload duration. Unknown evidence never triggers aging admission.
func (m *Manager) waitedFairShareLocked(targetID string, running int, model string, waiting *domain.Workload, now time.Time) bool {
	if running < 1 || model == "" || waiting.CreatedAt.IsZero() {
		return false
	}
	var output float64
	for _, row := range m.activePlacements {
		if row.targetID == targetID && row.outputTokens > 0 {
			output += float64(row.outputTokens)
		}
	}
	w := &m.parkWatch
	w.mu.Lock()
	stat := w.curves[targetID][running]
	mean := 0.0
	if stat != nil && stat.trusted(now) {
		mean = stat.mean
	}
	w.mu.Unlock()
	if output <= 0 || mean <= 0 {
		return false
	}
	bound := output / mean
	if bound <= 0 {
		return false
	}
	return now.Sub(waiting.CreatedAt) >= time.Duration(bound*float64(time.Second))
}

func (m *Manager) workloadAgedForFairShare(waiting *domain.Workload) bool {
	if waiting == nil || (waiting.Status != domain.WorkloadWaiting && waiting.Status != domain.WorkloadQueued) {
		return false
	}
	model := workloadModel(waiting)
	if model == "" && strings.EqualFold(waiting.Request.Adapter, "comfy") {
		targets := m.Targets()
		m.placementMu.Lock()
		defer m.placementMu.Unlock()
		for _, target := range targets {
			if !target.Enabled || target.Cloud || !strings.EqualFold(target.Adapter, "comfy") || target.AcceleratorID == "" {
				continue
			}
			if m.waitedFairShareForAcceleratorLocked(target.AcceleratorID, waiting, time.Now()) {
				return true
			}
		}
		return false
	}
	if model == "" {
		return false
	}
	targets := m.Targets()
	m.placementMu.Lock()
	defer m.placementMu.Unlock()
	for _, target := range targets {
		if !target.Enabled || target.Cloud {
			continue
		}
		pool, ok := modelPool(target, model)
		if !ok || pool.Slots <= 0 {
			continue
		}
		running := 0
		for _, active := range m.activePlacements {
			if active.targetID == target.ID {
				running++
			}
		}
		if m.waitedFairShareLocked(target.ID, running, model, waiting, time.Now()) {
			return true
		}
	}
	return false
}

// Comfy jobs usually have no model identity, but still need a measured
// one-job turn on an LLM route that shares their physical accelerator.
func (m *Manager) waitedFairShareForAcceleratorLocked(acceleratorID string, waiting *domain.Workload, now time.Time) bool {
	byTarget := make(map[string]struct{ running, output int })
	for _, active := range m.activePlacements {
		if active.acceleratorID != acceleratorID {
			continue
		}
		row := byTarget[active.targetID]
		row.running++
		row.output += active.outputTokens
		byTarget[active.targetID] = row
	}
	for targetID, usage := range byTarget {
		if usage.output <= 0 || usage.running <= 0 {
			continue
		}
		w := &m.parkWatch
		w.mu.Lock()
		stat := w.curves[targetID][usage.running]
		mean := 0.0
		if stat != nil && stat.trusted(now) {
			mean = stat.mean
		}
		w.mu.Unlock()
		if mean > 0 && now.Sub(waiting.CreatedAt) >= time.Duration(float64(usage.output)/mean*float64(time.Second)) {
			return true
		}
	}
	return false
}

// clearParkHoldLocked notes a job leaving a route: the paused run ending
// measures the route's pause time, and any other job finishing reopens
// over-admission. Callers hold placementMu.
func (m *Manager) clearParkHoldLocked(targetID, workloadID string) {
	hold, held := m.parkHolds[targetID]
	if !held {
		return
	}
	if hold.victim != workloadID {
		delete(m.parkHolds, targetID)
		return
	}
	if hold.victimGone {
		return
	}
	hold.victimGone = true
	m.parkHolds[targetID] = hold
	took := time.Since(hold.at)
	w := &m.parkWatch
	w.mu.Lock()
	w.initLocked()
	if previous, ok := w.latency[targetID]; ok && previous > took {
		took = (previous*7 + took*3) / 10 // rise at once, fall slowly
	}
	w.latency[targetID] = took
	w.mu.Unlock()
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
			m.checkSimpleLLMOvercommittedPools(ctx, time.Now())
		}
	}
}

type parkCandidate struct {
	placement activePlacement
	written   int64
	writing   bool // past its prompt
	reasoning bool // reasoning-only streams are the last resort
}

// checkOvercommittedPools pauses a job on every route whose pool would fill
// before a pause could free room, or that runs measurably slower than it did
// with one job fewer.
func (m *Manager) checkOvercommittedPools(ctx context.Context, now time.Time) {
	type routeState struct {
		reserved, used int
		written        int64
		jobs           []parkCandidate
	}
	routes := make(map[string]*routeState)
	pausing := make(map[string]bool)
	m.placementMu.Lock()
	for _, active := range m.activePlacements {
		if active.contextTokens <= 0 || active.model == "" {
			continue
		}
		if active.engineQueued {
			if _, alive := m.asyncProgress(active.workloadID); !alive {
				continue
			}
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
		state.jobs = append(state.jobs, parkCandidate{placement: active, written: written, writing: written > 0})
	}
	for targetID, hold := range m.parkHolds {
		if !hold.victimGone {
			pausing[targetID] = true // a pause is still freeing room there
		}
	}
	m.placementMu.Unlock()

	w := &m.parkWatch
	w.mu.Lock()
	w.initLocked()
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
		reason string
	}
	running := make(map[string]bool)
	var orders []parkOrder
	for targetID, state := range routes {
		target := m.targetByID(targetID)
		pool, pooled := modelPool(target, state.jobs[0].placement.model)
		// writing rate of the whole route, smoothed over a few samples
		if last, ok := w.at[targetID]; ok && now.After(last) {
			if delta := state.written - w.total[targetID]; delta >= 0 {
				w.rate[targetID] = 0.7*w.rate[targetID] + 0.3*float64(delta)/now.Sub(last).Seconds()
			}
		} else {
			w.rate[targetID] = pool.DecodeTPS * float64(len(state.jobs))
		}
		w.total[targetID], w.at[targetID] = state.written, now
		jobs := make([]curveJob, 0, len(state.jobs))
		writing := 0
		for _, job := range state.jobs {
			jobs = append(jobs, curveJob{id: job.placement.workloadID, model: job.placement.model, written: job.written, writing: job.writing})
			running[job.placement.workloadID] = true
			if job.writing {
				writing++
			}
		}
		w.sampleCurveLocked(targetID, jobs, now)
		if w.peakConcurrency == nil {
			w.peakConcurrency = map[string]int{}
		}
		for _, job := range state.jobs {
			if len(state.jobs) > w.peakConcurrency[job.placement.workloadID] {
				w.peakConcurrency[job.placement.workloadID] = len(state.jobs)
			}
		}
		if len(state.jobs) > 1 {
			if w.shared == nil {
				w.shared = map[string]time.Time{}
			}
			for _, job := range state.jobs {
				w.shared[job.placement.workloadID] = now
			}
		}
		if !pooled || len(state.jobs) < 2 || pausing[targetID] {
			continue // nothing to choose from, or a pause is under way
		}
		free := pool.PoolTokens - state.used
		reason := ""
		if need := int(w.rateLocked(targetID, pool, len(state.jobs)) * w.reactionLocked(targetID).Seconds()); state.reserved > pool.PoolTokens && free <= need {
			reason = "context pool nearly full"
		} else if faster, current, fewer := w.fewerJobsFasterLocked(targetID, writing, now); faster {
			reason = fmt.Sprintf("%d jobs write %.0f tok/s together, %d wrote %.0f", writing, current, writing-1, fewer)
		}
		if reason == "" {
			continue
		}
		// The job with the least invested work: what it has written now plus
		// what earlier pauses already cost it, so the same job is not chosen
		// every time it comes back.
		invested := func(job *parkCandidate) int64 { return job.written + w.parks[job.placement.workloadID].written }
		var victim *parkCandidate
		for i := range state.jobs {
			job := &state.jobs[i]
			if !job.placement.parkable {
				continue
			}
			value, ok := m.asyncRuns.Load(job.placement.workloadID)
			if !ok {
				continue
			}
			ref := value.(asyncRunRef)
			safe, reasoning := ref.pauseState()
			if !safe {
				continue
			}
			job.reasoning = reasoning
			if victim == nil || victim.reasoning && !job.reasoning || victim.reasoning == job.reasoning && invested(job) < invested(victim) {
				victim = job
			}
		}
		if victim == nil {
			continue
		}
		record := w.parks[victim.placement.workloadID]
		record.count++
		record.written += victim.written + 1
		record.last = now
		w.parks[victim.placement.workloadID] = record
		orders = append(orders, parkOrder{target: target, victim: victim.placement, free: free, rate: w.rate[targetID], reason: reason})
	}
	for id, record := range w.parks {
		if now.Sub(record.last) > 24*time.Hour {
			delete(w.parks, id)
		}
	}
	w.forgetJobsLocked(running)
	for id, seen := range w.shared {
		if !running[id] && now.Sub(seen) > time.Hour {
			delete(w.shared, id)
			delete(w.peakConcurrency, id)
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
		if !ref.park(parker, order.target, order.victim.model) {
			m.placementMu.Lock()
			if hold := m.parkHolds[order.target.ID]; hold.victim == order.victim.workloadID {
				delete(m.parkHolds, order.target.ID)
			}
			m.placementMu.Unlock()
			continue
		}
		m.log.Info("pausing the job with the least invested work (its KV goes to RAM)", "reason", order.reason,
			"target_id", order.target.ID, "workload_id", order.victim.workloadID, "free_tokens", order.free, "tokens_per_s", int(order.rate))
		m.audit(ctx, "", order.victim.workloadID, "workload.parked", "info", map[string]any{"target_id": order.target.ID, "reason": order.reason, "free_tokens": order.free, "tokens_per_s": order.rate})
	}
}

// ranShared reports whether a job ran beside others on its route: its speed
// then says how fast the route is under load, not what one job gets.
func (m *Manager) ranShared(workloadID string) bool {
	m.parkWatch.mu.Lock()
	defer m.parkWatch.mu.Unlock()
	_, shared := m.parkWatch.shared[workloadID]
	return shared
}

// RunProgress reports a background llama.cpp run's progress.
func (a *HTTPAdapter) RunProgress(runID string) (LiveProgressSnapshot, bool) {
	a.runMu.Lock()
	run := a.runs[runID]
	defer a.runMu.Unlock()
	if run == nil || run.done || run.progress == nil {
		return LiveProgressSnapshot{}, false
	}
	p := run.progress
	return LiveProgressSnapshot{Tokens: p.tokens.Load(), MaxTokens: p.maxTokens, PromptProcessed: p.promptProcessed.Load(), PromptTotal: p.promptTotal.Load()}, true
}

// ParkRun cancels a backend run so that it ends as paused. Once llama.cpp
// has stopped the slot, a one-token request follows: starting any task makes
// llama.cpp move idle slots - the paused one now - to its RAM prompt cache
// and free their KV (a full pool would otherwise purge them unsaved).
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
	endpoint := strings.TrimRight(target.Endpoint, "/")
	busy := a.processingSlots(endpoint, target, model)
	cancel()
	go func() {
		ctx, done := context.WithTimeout(context.Background(), 30*time.Second)
		defer done()
		for busy > 0 && ctx.Err() == nil && a.processingSlots(endpoint, target, model) >= busy {
			time.Sleep(100 * time.Millisecond) // until llama.cpp drops the closed stream
		}
		body, _ := json.Marshal(map[string]any{"model": model, "prompt": " ", "n_predict": 1, "cache_prompt": false})
		_, _, _, _ = a.request(ctx, "POST", endpoint+"/completion", target.Authorization, body)
	}()
	return true
}

// processingSlots counts model's slots that are working, or -1 if unknown.
func (a *HTTPAdapter) processingSlots(endpoint string, target Target, model string) int {
	ctx, done := context.WithTimeout(context.Background(), 5*time.Second)
	defer done()
	body, status, _, err := a.request(ctx, "GET", endpoint+"/slots?model="+url.QueryEscape(model), target.Authorization, nil)
	if err != nil || status != 200 {
		return -1
	}
	var slots []struct {
		IsProcessing bool `json:"is_processing"`
	}
	if json.Unmarshal(body, &slots) != nil {
		return -1
	}
	n := 0
	for _, slot := range slots {
		if slot.IsProcessing {
			n++
		}
	}
	return n
}

// answerSample follows recent traffic rather than the caller's output ceiling.
type answerSample struct {
	tokens int
	at     time.Time
}

func (m *Manager) learnAnswer(workload *domain.Workload) {
	if workload == nil {
		return
	}
	tokens := int64(0)
	if workload.Execution != nil && workload.Execution.Performance != nil {
		tokens = workload.Execution.Performance.CompletionTokens
	}
	if live, ok := m.LiveProgress(workload.Request.ID); ok && live.Tokens > tokens {
		tokens = live.Tokens
	}
	if tokens <= 0 {
		return
	}
	model := workloadModel(workload)
	w := &m.parkWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.answers == nil {
		w.answers = map[string][]answerSample{}
	}
	now := time.Now()
	samples := w.answers[model]
	first := 0
	for first < len(samples) && now.Sub(samples[first].at) > curveStale {
		first++
	}
	w.answers[model] = append(append([]answerSample(nil), samples[first:]...), answerSample{int(tokens), now})
}

// answerGrowthLocked leaves reaction room for current jobs and uses the
// model's observed p90 for the newcomer, falling back to its writing rate.
func (m *Manager) answerGrowthLocked(targetID, model string, pool ModelPool, running, limit int) int {
	w := &m.parkWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	w.initLocked()
	rate := w.rateLocked(targetID, pool, running)
	reaction := w.reactionLocked(targetID).Seconds()
	perJob := pool.DecodeTPS * reaction
	if running > 0 {
		perJob = rate * reaction / float64(running)
	}
	var values []int
	for _, sample := range w.answers[model] {
		if time.Since(sample.at) <= curveStale {
			values = append(values, sample.tokens)
		}
	}
	if len(values) > 0 {
		sort.Ints(values)
		perJob = float64(values[int(math.Ceil(float64(len(values))*.9))-1])
	}
	if limit > 0 {
		perJob = math.Min(perJob, float64(limit))
	}
	return int(math.Ceil(rate*reaction + perJob))
}

func (r asyncRunRef) pauseState() (bool, bool) {
	if r.session == nil {
		return true, false
	}
	r.session.mu.Lock()
	defer r.session.mu.Unlock()
	return r.session.pauseStateLocked()
}

func (r asyncRunRef) park(parker runParker, target Target, model string) bool {
	if r.session == nil {
		return parker.ParkRun(r.runID, target, model)
	}
	s := r.session
	s.mu.Lock()
	defer s.mu.Unlock()
	safe, _ := s.pauseStateLocked()
	if !safe {
		return false
	}
	if !parker.ParkRun(r.runID, target, model) {
		return false
	}
	s.poolPaused = true
	return true
}
