package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/domain"
)

const (
	LLMSchedulerLegacy = "legacy"
	LLMSchedulerSimple = "simple"

	simpleLLMRouteCooldown  = 30 * time.Second
	simpleLLMRequestTimeout = 10 * time.Minute
	simpleLLMMaxAttempts    = 3
	simpleLLMGhostAfter     = 2 * time.Minute
	simpleLLMSwapDwell      = 8 * time.Minute
	simpleLLMGhostBlocker   = "lost after a controller/store outage; requeued"
	simpleLLMGhostCountKey  = "__simple_llm_ghost_requeue_count"
)

type simpleLLMRouteState struct {
	currentModel  string
	inFlight      int
	contextTokens int
	awaitingLoad  bool
	reservedAt    time.Time // when reservedFor was set (dwell against flip-flopping)
	lastSwap      time.Time
	swapDuration  time.Duration
	decision      string
	failedUntil   map[string]time.Time
	// reservedFor drains this route for a model no route holds: it takes no new
	// jobs for other models until it is idle and has swapped.
	reservedFor              string
	reservationUnloadAttempt time.Time
	parkedVictim             string
	parkedVictimGone         bool
	usedSlots                map[int]string
}

type simpleLLMAssignment struct {
	routeID      string
	model        string
	promptTokens int
	usedTokens   int
	outputTokens int64
	outputBase   int64
	maxOutput    int
	workload     *domain.Workload
	target       Target
	handle       *domain.ExecutionHandle
	adapter      *HTTPAdapter
	paused       bool
	slotID       int
	snapshot     string
	images       int // images in the prompt
	textPrompt   int // the text part of the prompt estimate
	actualPrompt int // prompt tokens llama.cpp reported
}

type simpleLLMState struct {
	mu      sync.Mutex
	routes  map[string]*simpleLLMRouteState
	running map[string]simpleLLMAssignment
	parked  map[string]simpleLLMAssignment
	// outputs holds recent finished output lengths per model. Admission
	// reserves their 75th percentile for every job (the 90th held the 3090 to
	// one ~6k-prompt job in its 19k pool; the median overflowed it, 2026-11-22).
	// A rare overflow is retried, not parked.
	outputs map[string][]int
	// images holds measured prompt tokens per image per model: llama.cpp's
	// prompt size minus the text estimate, divided by the image count.
	images map[string][]int
}

// imageTokensLocked is a model's learned prompt cost per image (90th
// percentile of recent jobs), or the prior until 3 jobs have been measured.
func (s *simpleLLMState) imageTokensLocked(model string) int {
	samples := s.images[model]
	if len(samples) < 3 {
		return imagePromptTokens
	}
	sorted := append([]int(nil), samples...)
	sort.Ints(sorted)
	return sorted[min(len(sorted)-1, len(sorted)*9/10)]
}

func (s *simpleLLMState) recordImageTokensLocked(model string, perImage int) {
	if model == "" || perImage <= 0 {
		return
	}
	if s.images == nil {
		s.images = make(map[string][]int)
	}
	samples := append(s.images[model], perImage)
	if len(samples) > simpleLLMOutputSamples {
		samples = samples[len(samples)-simpleLLMOutputSamples:]
	}
	s.images[model] = samples
}

const (
	simpleLLMOutputSamples  = 64
	simpleLLMDefaultOutput  = 2048 // reservation until a model has history
	simpleLLMMinOutputGuess = 256
	simpleLLMFitOutput      = 4096 // answer room a card must have for a request at all
)

func (s *simpleLLMState) expectedOutputLocked(model string, maxOutput int) int {
	expected := simpleLLMDefaultOutput
	if samples := s.outputs[model]; len(samples) >= 8 {
		sorted := append([]int(nil), samples...)
		sort.Ints(sorted)
		expected = sorted[len(sorted)*3/4]
	}
	expected = max(expected, simpleLLMMinOutputGuess)
	if maxOutput > 0 {
		expected = min(expected, maxOutput)
	}
	return expected
}

// outlierHeadroomLocked is room for one answer running long: the gap between
// the model's 95th- and 75th-percentile outputs. Every job reserving the
// 75th percentile left no slack, and six gemma-31b streams overflowed the
// pool ~1% of the time, fatally once output was sent (2026-11-22).
func (s *simpleLLMState) outlierHeadroomLocked(model string) int {
	samples := s.outputs[model]
	if len(samples) < 8 {
		return 0
	}
	sorted := append([]int(nil), samples...)
	sort.Ints(sorted)
	return max(0, sorted[min(len(sorted)-1, len(sorted)*19/20)]-sorted[len(sorted)*3/4])
}

func (s *simpleLLMState) recordOutputLocked(model string, tokens int) {
	if model == "" || tokens <= 0 {
		return
	}
	if s.outputs == nil {
		s.outputs = make(map[string][]int)
	}
	samples := append(s.outputs[model], tokens)
	if len(samples) > simpleLLMOutputSamples {
		samples = samples[len(samples)-simpleLLMOutputSamples:]
	}
	s.outputs[model] = samples
}

// reservedTokensLocked is what a route's running jobs will hold by the time
// they finish: what they use now, or prompt plus expected output if more.
func (s *simpleLLMState) reservedTokensLocked(routeID string) int {
	total := 0
	for _, a := range s.running {
		if a.routeID == routeID {
			total += max(a.usedTokens, a.promptTokens+s.expectedOutputLocked(a.model, a.maxOutput))
		}
	}
	return total
}

func newSimpleLLMState() simpleLLMState {
	return simpleLLMState{routes: make(map[string]*simpleLLMRouteState), running: make(map[string]simpleLLMAssignment), parked: make(map[string]simpleLLMAssignment)}
}

// SetLLMScheduler changes only llama.cpp admission. Every other adapter keeps
// using the legacy placement, residency, lease and execution path.
func (m *Manager) SetLLMScheduler(mode string) {
	if mode == "" {
		mode = LLMSchedulerLegacy
	}
	if mode != LLMSchedulerLegacy && mode != LLMSchedulerSimple {
		mode = LLMSchedulerLegacy
	}
	m.mu.Lock()
	m.llmScheduler = mode
	m.mu.Unlock()
	m.signal()
}

func (m *Manager) simpleLLMEnabled() bool {
	m.mu.RLock()
	enabled := m.llmScheduler == LLMSchedulerSimple
	m.mu.RUnlock()
	return enabled
}

func (m *Manager) simpleLLMWorkload(w *domain.Workload) bool {
	return w != nil && w.Request.Adapter == "llamacpp" && m.simpleLLMEnabled()
}

func advertisedSimpleModel(target Target) string {
	models := append([]string(nil), target.ResidentModels...)
	sort.Strings(models)
	if len(models) > 0 {
		return models[0]
	}
	return ""
}

func (m *Manager) observeSimpleLLMTarget(target Target) {
	if target.Adapter != "llamacpp" || !m.simpleLLMEnabled() {
		return
	}
	m.simpleLLM.mu.Lock()
	state := m.simpleLLM.routes[target.ID]
	if state == nil {
		state = &simpleLLMRouteState{failedUntil: make(map[string]time.Time)}
		m.simpleLLM.routes[target.ID] = state
	}
	if advertised := advertisedSimpleModel(target); advertised != "" {
		if state.awaitingLoad {
			if advertised == state.currentModel {
				state.awaitingLoad = false
			}
		} else if state.inFlight == 0 {
			state.currentModel = advertised
		}
	}
	m.simpleLLM.mu.Unlock()
}

func simpleLLMSlots(target Target, model string) int {
	if target.Cloud {
		return max(1, target.Slots)
	}
	if pool, ok := modelPool(target, model); ok && pool.Slots > 0 {
		return pool.Slots
	}
	return 1
}

func simpleLLMContextLimit(target Target, model string) int {
	if m, ok := target.CloudModels[model]; ok {
		return m.ContextLimit
	}
	if pool, ok := modelPool(target, model); ok {
		return pool.MaxRequestTokens
	}
	return target.ContextLimit
}

func simpleLLMTargetFits(target Target, req Requirements) bool {
	if model, ok := target.CloudModels[req.Model]; ok {
		return model.ContextLimit == 0 || req.ContextTokens <= model.ContextLimit
	}
	if pool, ok := modelPool(target, req.Model); ok {
		// A card fits a request when the prompt plus a realistic answer fits;
		// the 8000-token output cap is a ceiling, not a need. Prompt + cap
		// rejected 16k-prompt jobs that run fine alone on the Quadro
		// (2026-11-22). Beside other jobs, admission reserves the real need.
		need := max(0, req.ContextTokens-req.OutputTokens) + min(max(0, req.OutputTokens), simpleLLMFitOutput)
		if need > pool.MaxRequestTokens || need > pool.PoolTokens {
			return false
		}
		return !req.ImageInput || pool.Vision == nil || *pool.Vision
	}
	return target.ContextLimit > 0 && req.ContextTokens <= target.ContextLimit
}

// One reconcile pass reads the node list once: asking Postgres for every
// waiting job x route was 13% of all controller allocation (2026-11-18).
type simpleLLMNodesKey struct{}
type simpleLLMNodes struct {
	once  sync.Once
	nodes []*domain.Node
	err   error
}

func (m *Manager) simpleLLMNodeList(ctx context.Context) ([]*domain.Node, error) {
	memo, _ := ctx.Value(simpleLLMNodesKey{}).(*simpleLLMNodes)
	if memo == nil {
		return m.nodes.ListNodes(ctx)
	}
	memo.once.Do(func() { memo.nodes, memo.err = m.nodes.ListNodes(ctx) })
	return memo.nodes, memo.err
}

func (m *Manager) simpleLLMNodeConnected(ctx context.Context, target Target) bool {
	if target.Cloud {
		return true
	}
	if m.nodes == nil {
		return true
	}
	nodes, err := m.simpleLLMNodeList(ctx)
	if err != nil {
		return false
	}
	for _, node := range nodes {
		match := target.NodeID != "" && node.ID == target.NodeID
		if !match {
			for _, accelerator := range node.Accelerators {
				if target.AcceleratorID != "" && accelerator.ID == target.AcceleratorID {
					match = true
					break
				}
			}
		}
		if match {
			return node.Observed.Connectivity == domain.ConnectivityConnected
		}
	}
	return false
}

type simpleLLMCandidate struct {
	target        Target
	slots         int
	estimatedCost int64
}

func (m *Manager) simpleLLMCandidates(ctx context.Context, w *domain.Workload, req Requirements) ([]simpleLLMCandidate, bool) {
	m.mu.RLock()
	targets := make([]Target, 0, len(m.targets))
	for _, target := range m.targets {
		targets = append(targets, target)
	}
	m.mu.RUnlock()
	boundTarget := ""
	if w.Request.PlacementPolicy == domain.PlacementSticky {
		boundTarget = m.boundTarget(ctx, w.Request)
	}
	possible, contextFit := 0, 0
	candidates := make([]simpleLLMCandidate, 0, len(targets))
	for _, target := range targets {
		if target.Adapter != "llamacpp" || !target.Enabled || target.Quarantined || target.ModelQuarantines[req.Model] != "" {
			continue
		}
		if w.Request.PinnedTargetID != "" && target.ID != w.Request.PinnedTargetID || boundTarget != "" && target.ID != boundTarget {
			continue
		}
		if target.Cloud && w.Request.Egress == domain.EgressLocalOnly || req.RuntimeProtocol != "" && target.RuntimeProtocol != req.RuntimeProtocol {
			continue
		}
		if !containsString(target.Models, req.Model) || !m.simpleLLMNodeConnected(ctx, target) || !target.Cloud && m.CalibrationActive(target.NodeID) {
			continue
		}
		if serves, _ := m.targetServesModel(target, req.Model); !serves {
			continue // the card's "Serves" list excludes this model
		}
		if !target.Cloud && m.reservationBlocker(target, "llm") != "" {
			continue // the card is reserved for ComfyUI or mining
		}
		if target.CloudProviderID != "" {
			if w.CloudAttempts >= 2 || req.RuntimeProtocol != "" || w.Request.WorkloadType != "llm.chat" && w.Request.WorkloadType != "" {
				continue
			}
			if _, open := m.providerCircuitOpen(target.ID); open {
				continue
			}
		}
		// A route that reports no capacity for the model right now (its
		// router is restarting, e.g. after a crash) can't judge the request:
		// it is not "too small", so the job waits instead of failing as
		// "exceeds every eligible route" (qwen 9k prompt, 2026-11-24).
		if _, pooled := modelPool(target, req.Model); !pooled && target.CloudModels[req.Model].ContextLimit == 0 && target.ContextLimit <= 0 && target.CloudProviderID == "" {
			continue
		}
		possible++
		fitReq := req
		if target.CloudProviderID != "" {
			prompt, output := cloudEstimateTokens(w, req)
			fitReq.ContextTokens = int(prompt + output)
		}
		if !simpleLLMTargetFits(target, fitReq) {
			continue
		}
		contextFit++
		if target.CloudProviderID != "" {
			m.mu.RLock()
			service := m.cloudProviders
			m.mu.RUnlock()
			prompt, output := cloudEstimateTokens(w, req)
			if service == nil || !service.Available(ctx, target.CloudProviderID, req.Model, prompt, output) {
				continue
			}
		}
		cost := int64(0)
		if model, ok := target.CloudModels[req.Model]; ok {
			prompt, output := cloudEstimateTokens(w, req)
			var err error
			cost, err = domain.CloudCost(model, prompt, 0, output)
			if err != nil {
				continue
			}
		}
		slots := simpleLLMSlots(target, req.Model)
		if target.CloudProviderID != "" {
			slots = m.cloudConcurrency(target, req.Model)
		}
		candidates = append(candidates, simpleLLMCandidate{target: target, slots: slots, estimatedCost: cost})
	}
	return simpleLLMPreferKnownVision(candidates, req), possible > 0 && contextFit == 0
}

// simpleLLMPreferKnownVision: an image job goes only to cards that report
// vision for the model when any card does. A route that reports nothing may
// have no mmproj: two image jobs went to the 780M node, which serves gemma-26b
// without one, and failed "image input is not supported" while the 3090 has
// it (2026-11-29). With no card reporting vision, nothing is dropped.
func simpleLLMPreferKnownVision(candidates []simpleLLMCandidate, req Requirements) []simpleLLMCandidate {
	if !req.ImageInput {
		return candidates
	}
	known := func(c simpleLLMCandidate) bool {
		pool, ok := modelPool(c.target, req.Model)
		return ok && pool.Vision != nil && *pool.Vision
	}
	any := false
	for _, c := range candidates {
		if !c.target.Cloud && known(c) {
			any = true
			break
		}
	}
	if !any {
		return candidates
	}
	kept := candidates[:0:0]
	for _, c := range candidates {
		if c.target.Cloud || known(c) {
			kept = append(kept, c)
		}
	}
	return kept
}

func simpleLLMAccelerators(target Target) int { return 1 + len(target.CompanionAcceleratorIDs) }

func (m *Manager) claimSimpleLLMRoute(w *domain.Workload, req Requirements, candidates []simpleLLMCandidate, queued map[string]int, now time.Time) (Target, int, bool) {
	m.simpleLLM.mu.Lock()
	defer m.simpleLLM.mu.Unlock()
	if m.simpleLLM.parked == nil {
		m.simpleLLM.parked = make(map[string]simpleLLMAssignment)
	}
	if _, exists := m.simpleLLM.running[w.Request.ID]; exists {
		return Target{}, 0, false
	}
	promptTokens := max(0, req.ContextTokens-req.OutputTokens)
	textPrompt := promptTokens
	if req.ImageCount > 0 {
		textPrompt = max(0, promptTokens-req.ImageCount*imagePromptTokens)
		promptTokens = textPrompt + req.ImageCount*m.simpleLLM.imageTokensLocked(req.Model)
	}
	type ranked struct {
		candidate simpleLLMCandidate
		class     int
		orphaned  bool
		inFlight  int
	}
	eligible := make([]ranked, 0, len(candidates))
	for _, candidate := range candidates {
		state := m.simpleLLM.routes[candidate.target.ID]
		if state == nil {
			state = &simpleLLMRouteState{currentModel: advertisedSimpleModel(candidate.target), failedUntil: make(map[string]time.Time)}
			m.simpleLLM.routes[candidate.target.ID] = state
		}
		if until := state.failedUntil[req.Model]; candidate.target.CloudProviderID == "" && until.After(now) {
			continue
		}
		if !candidate.target.Cloud && state.reservedFor != "" && state.reservedFor != req.Model {
			continue
		}
		if !candidate.target.Cloud && state.inFlight > 0 && state.currentModel != req.Model {
			continue
		}
		if !candidate.target.Cloud && state.awaitingLoad && state.currentModel == req.Model && state.inFlight > 0 {
			continue // warm a newly swapped route with one request until load evidence arrives
		}
		// The warming request ended (failed, cancelled, or the router restarted)
		// before load evidence: without this the route refused that model
		// forever and the whole queue stalled (2026-11-22).
		if !candidate.target.Cloud && state.awaitingLoad && state.inFlight == 0 {
			state.awaitingLoad = false
		}
		if state.parkedVictim == w.Request.ID && state.parkedVictimGone {
			continue // a parked run resumes after another route job finishes
		}
		if !candidate.target.Cloud && state.usedSlots == nil {
			state.usedSlots = make(map[int]string)
		}
		pool, pooled := modelPool(candidate.target, req.Model)
		// Take a job only if it fits to the end beside the running ones; a
		// lone job always gets the card. A freed slot refills on the release
		// signal, with no parking and no hold.
		if pooled && state.currentModel == req.Model && state.inFlight > 0 {
			need := promptTokens + m.simpleLLM.expectedOutputLocked(req.Model, req.OutputTokens)
			if m.simpleLLM.reservedTokensLocked(candidate.target.ID)+need+m.simpleLLM.outlierHeadroomLocked(req.Model) > pool.PoolTokens {
				continue
			}
		}
		class := 0
		switch {
		case candidate.target.Cloud && state.inFlight < candidate.slots:
			class = 1
		case state.currentModel == req.Model && state.inFlight < candidate.slots:
			class = 1
		case state.inFlight == 0:
			if state.currentModel != "" && state.currentModel != req.Model && queued[state.currentModel] > 0 && state.reservedFor != req.Model {
				continue // keep draining an incumbent that still has queued work
			}
			class = 2
		default:
			continue
		}
		eligible = append(eligible, ranked{candidate: candidate, class: class, orphaned: state.currentModel == "" || queued[state.currentModel] == 0, inFlight: state.inFlight})
	}
	if len(eligible) == 0 {
		canDrain := false
		for _, candidate := range candidates {
			if candidate.target.Cloud {
				continue
			}
			state := m.simpleLLM.routes[candidate.target.ID]
			if state != nil && (state.inFlight > 0 || state.currentModel == "" || queued[state.currentModel] == 0) {
				canDrain = true
				break
			}
		}
		// Reserving here as well as in the queue policy made the worker's two
		// cards flip between gemma and qwen every ~30 s, each draining the other
		// so free slots stayed empty (2026-11-22). The queue policy
		// (simple_llm_queue.go) alone decides swaps now.
		_ = canDrain
		return Target{}, 0, false
	}
	sort.Slice(eligible, func(i, j int) bool {
		left, right := eligible[i], eligible[j]
		if left.candidate.target.Cloud != right.candidate.target.Cloud {
			return !left.candidate.target.Cloud
		}
		if left.candidate.target.Cloud && right.candidate.target.Cloud {
			if left.candidate.estimatedCost != right.candidate.estimatedCost {
				return left.candidate.estimatedCost < right.candidate.estimatedCost
			}
			if left.inFlight != right.inFlight {
				return left.inFlight < right.inFlight
			}
			return left.candidate.target.ID < right.candidate.target.ID
		}
		if left.class != right.class {
			return left.class < right.class
		}
		if left.class == 2 && left.orphaned != right.orphaned {
			return left.orphaned
		}
		if n, other := simpleLLMAccelerators(left.candidate.target), simpleLLMAccelerators(right.candidate.target); n != other {
			return n < other
		}
		if left.inFlight != right.inFlight {
			return left.inFlight < right.inFlight
		}
		return left.candidate.target.ID < right.candidate.target.ID
	})
	chosen := eligible[0].candidate
	state := m.simpleLLM.routes[chosen.target.ID]
	if !chosen.target.Cloud && state.currentModel != "" && state.currentModel != req.Model {
		state.awaitingLoad = true
		state.lastSwap = now
		state.swapDuration = m.simpleLLMLoadEstimate(context.Background(), chosen.target, req.Model)
		if state.swapDuration <= 0 {
			state.swapDuration = 30 * time.Second
		}
		state.decision = "swapped: demand/bound"
		m.log.Debug("simple llm route decision", "route", chosen.target.ID, "model", req.Model, "decision", state.decision, "outgoing_model", state.currentModel)
	} else if !chosen.target.Cloud {
		state.decision = "kept: queued work for loaded model"
		m.log.Debug("simple llm route decision", "route", chosen.target.ID, "model", req.Model, "decision", state.decision)
	}
	state.currentModel = req.Model
	if state.reservedFor == req.Model {
		state.reservedFor = ""
	}
	state.inFlight++
	slotID := -1
	if !chosen.target.Cloud {
		for i := 0; i < chosen.slots; i++ {
			if state.usedSlots[i] == "" {
				slotID = i
				break
			}
		}
		if slotID < 0 { // defensive: slot accounting and inFlight must agree
			state.inFlight--
			return Target{}, 0, false
		}
		state.usedSlots[slotID] = w.Request.ID
	}
	prompt := promptTokens
	parked := m.simpleLLM.parked[w.Request.ID]
	resumeSnapshot := ""
	resumeOutput := int64(0)
	if parked.routeID == chosen.target.ID && parked.model == req.Model {
		parked.target, parked.slotID = chosen.target, slotID
		parked.paused = false
		resumeSnapshot = parked.snapshot
		resumeOutput = parked.outputTokens
		delete(m.simpleLLM.parked, w.Request.ID)
	}
	state.contextTokens += prompt + int(resumeOutput)
	m.simpleLLM.running[w.Request.ID] = simpleLLMAssignment{routeID: chosen.target.ID, model: req.Model, promptTokens: prompt, usedTokens: prompt + int(resumeOutput), outputTokens: resumeOutput, outputBase: resumeOutput, maxOutput: req.OutputTokens, workload: w, target: chosen.target, slotID: slotID, snapshot: resumeSnapshot, images: req.ImageCount, textPrompt: textPrompt}
	return chosen.target, chosen.slots, true
}

func (m *Manager) simpleLLMRelease(id string) {
	m.releaseCloud(id)
	m.simpleLLM.mu.Lock()
	assignment, exists := m.simpleLLM.running[id]
	if exists {
		delete(m.simpleLLM.running, id)
		if !assignment.paused {
			m.simpleLLM.recordOutputLocked(assignment.model, int(assignment.outputTokens))
		}
		if assignment.images > 0 && assignment.actualPrompt > assignment.textPrompt {
			m.simpleLLM.recordImageTokensLocked(assignment.model, (assignment.actualPrompt-assignment.textPrompt)/assignment.images)
		}
		if state := m.simpleLLM.routes[assignment.routeID]; state != nil {
			state.inFlight = max(0, state.inFlight-1)
			state.contextTokens = max(0, state.contextTokens-assignment.usedTokens)
			if assignment.slotID >= 0 && state.usedSlots[assignment.slotID] == id {
				delete(state.usedSlots, assignment.slotID)
			}
			if state.parkedVictim != "" {
				if state.parkedVictim == id {
					state.parkedVictimGone = true
				} else {
					state.parkedVictim = ""
					state.parkedVictimGone = false
				}
			}
		}
	}
	m.simpleLLM.mu.Unlock()
	if exists {
		m.signal()
	}
}

func (m *Manager) simpleLLMCooldown(targetID, model string) {
	m.simpleLLM.mu.Lock()
	state := m.simpleLLM.routes[targetID]
	if state == nil {
		state = &simpleLLMRouteState{failedUntil: make(map[string]time.Time)}
		m.simpleLLM.routes[targetID] = state
	}
	if state.failedUntil == nil {
		state.failedUntil = make(map[string]time.Time)
	}
	state.failedUntil[model] = time.Now().Add(simpleLLMRouteCooldown)
	m.simpleLLM.mu.Unlock()
}

func (m *Manager) simpleLLMWaiting(ctx context.Context, w *domain.Workload, blocker string, permanent bool) {
	if permanent {
		m.fail(ctx, w, blocker)
		return
	}
	if w.Status == domain.WorkloadWaiting && w.Decision.Blocker == blocker {
		return
	}
	w.Status = domain.WorkloadWaiting
	w.Decision = domain.AdmissionDecision{Admitted: false, Blocker: blocker, Confidence: .9}
	w.UpdatedAt = time.Now().UTC()
	_, _ = m.replaceWorkloadCAS(ctx, w, workloadStatuses(domain.WorkloadQueued, domain.WorkloadWaiting), "")
}

func (m *Manager) reconcileSimpleLLM(ctx context.Context, rows []*domain.Workload) {
	if !m.simpleLLMEnabled() || m.draining.Load() {
		return
	}
	queue := make([]*domain.Workload, 0)
	queuedModels := make(map[string]int)
	m.mu.RLock()
	adapter := m.adapters["llamacpp"]
	m.mu.RUnlock()
	if adapter == nil {
		return
	}
	m.reconcileSimpleLLMGhosts(ctx, rows, time.Now().UTC())
	for _, w := range rows {
		if w == nil || w.Request.Adapter != "llamacpp" || w.CancellationOwner != "" || w.Status != domain.WorkloadQueued && w.Status != domain.WorkloadWaiting {
			continue
		}
		if m.principalPaused(w.Request.PrincipalID) {
			// Paused by the operator: stays queued, is not demand, and its
			// running jobs (not in this loop) finish normally.
			m.simpleLLMWaiting(ctx, w, pausedPrincipalBlocker, false)
			continue
		}
		queue = append(queue, w)
		if req, err := m.simpleLLMRequirements(ctx, adapter, w.Request); err == nil {
			queuedModels[req.Model]++
		}
	}
	running := make(map[string]int)
	for _, w := range rows {
		if w != nil && w.Request.Adapter == "llamacpp" && w.Status == domain.WorkloadRunning {
			running[simpleLLMClient(w)]++
		}
	}
	queue = fairSimpleLLMOrder(queue, running)
	queue = m.orderSimpleLLMModels(queue, adapter, running)
	m.publishSimpleLLMOrder(queue)
	m.clearStaleSimpleLLMReservations(queuedModels)
	m.preplanSimpleLLMSwaps(ctx, queue, adapter)
	ctx = context.WithValue(ctx, simpleLLMNodesKey{}, &simpleLLMNodes{})
	for _, w := range queue {
		// Simple mode intentionally adopts queued and waiting rows left by the
		// legacy scheduler. Their originating HTTP connection may predate this
		// controller process, so the legacy orphan cleanup must not discard them.
		if m.edgeAwaitingAttachment(w) {
			continue
		}
		if blocker, _ := m.dependencyBlocker(ctx, w); blocker != "" {
			m.simpleLLMWaiting(ctx, w, blocker, false)
			continue
		}
		if w.Request.Deadline != nil && !w.Request.Deadline.After(time.Now()) {
			m.simpleLLMWaiting(ctx, w, "deadline has expired", true)
			continue
		}
		if w.Request.ConcurrencyLimit > 0 && m.principalActiveCount(ctx, w.Request.PrincipalID, w.Request.ID) >= w.Request.ConcurrencyLimit {
			m.simpleLLMWaiting(ctx, w, fmt.Sprintf("principal concurrency limit %d reached", w.Request.ConcurrencyLimit), false)
			continue
		}
		req, err := m.simpleLLMRequirements(ctx, adapter, w.Request)
		if err != nil {
			m.fail(ctx, w, err.Error())
			continue
		}
		candidates, contextTooLarge := m.simpleLLMCandidates(ctx, w, req)
		target, slots, claimed := m.claimSimpleLLMRoute(w, req, candidates, queuedModels, time.Now())
		if !claimed {
			blocker := "no eligible simple llama.cpp route"
			if contextTooLarge && req.ImageInput && !m.simpleLLMModelTakesImages(req.Model) {
				blocker = fmt.Sprintf("%s does not accept images on any route (no vision projector); send it to a vision model", req.Model)
			} else if contextTooLarge {
				blocker = fmt.Sprintf("request context %d exceeds every eligible route for %s", req.ContextTokens, req.Model)
			} else {
				blocker = m.simpleLLMBlocker(req.Model, blocker, candidates...)
			}
			m.simpleLLMWaiting(ctx, w, blocker, contextTooLarge)
			continue
		}
		if !m.admitSimpleLLM(ctx, w, adapter, req, target, slots) {
			m.simpleLLMRelease(w.Request.ID)
		}
	}
}

// reconcileSimpleLLMGhosts repairs only local llama.cpp executions whose
// process-local ownership disappeared. Cloud attempts and cancellation-owned
// rows remain with their respective recovery protocols.
func (m *Manager) reconcileSimpleLLMGhosts(ctx context.Context, rows []*domain.Workload, now time.Time) {
	for _, w := range rows {
		if w == nil || w.Request.Adapter != "llamacpp" || w.Status != domain.WorkloadRunning || w.CancellationOwner != "" || w.Plan == nil || w.Plan.CloudProviderID != "" || now.Sub(w.UpdatedAt) < simpleLLMGhostAfter {
			continue
		}
		m.simpleLLM.mu.Lock()
		_, running := m.simpleLLM.running[w.Request.ID]
		m.simpleLLM.mu.Unlock()
		m.mu.RLock()
		cancel, cancelled := m.cancels[w.Request.ID]
		m.mu.RUnlock()
		if running || cancelled && cancel != nil || m.controllerExecutionLive(w.Request.ID) {
			continue
		}
		count := 0
		if marker, ok := w.TargetRetryAfter[simpleLLMGhostCountKey]; ok {
			count = int(marker.Unix())
		}
		if count >= 3 {
			m.fail(ctx, w, "lost after a controller/store outage; failed after 3 requeues")
			continue
		}
		count++
		if w.TargetRetryAfter == nil {
			w.TargetRetryAfter = make(map[string]time.Time)
		}
		w.TargetRetryAfter[simpleLLMGhostCountKey] = time.Unix(int64(count), 0).UTC()
		w.Status = domain.WorkloadWaiting
		w.Decision = domain.AdmissionDecision{Admitted: false, Blocker: simpleLLMGhostBlocker, Confidence: .9}
		w.Plan, w.Execution = nil, nil
		w.StartedAt, w.FinishedAt = nil, nil
		w.Error = fmt.Sprintf("%s (%d/3)", simpleLLMGhostBlocker, count)
		w.UpdatedAt = now
		if _, err := m.replaceWorkloadCAS(ctx, w, workloadStatuses(domain.WorkloadRunning), ""); err != nil {
			m.log.Warn("requeue lost simple llama.cpp execution", "workload_id", w.Request.ID, "error", err)
		}
	}
}

func (m *Manager) controllerExecutionLive(id string) bool {
	_, live := m.asyncRuns.Load(id)
	return live
}

func (m *Manager) admitSimpleLLM(ctx context.Context, w *domain.Workload, adapter Adapter, req Requirements, target Target, slots int) bool {
	estimate, allowed := m.reserveCloud(ctx, w, req, target)
	if !allowed {
		m.simpleLLMWaiting(ctx, w, "cloud daily spend cap reached or provider not ready", false)
		return false
	}
	plan, err := m.prepareExecutionPlan(adapter, w, target)
	if err != nil {
		m.fail(ctx, w, err.Error())
		return false
	}
	plan.Model = req.Model
	if target.CloudProviderID != "" {
		plan.CloudProviderID, plan.ProviderModel, plan.EstimatedCostMicros = target.CloudProviderID, target.CloudModels[req.Model].ProviderModel, estimate
		plan.ExecutionLocality = domain.ExecutionLocalityHosted
		plan.TargetContextLimit = simpleLLMContextLimit(target, req.Model)
	}
	plan.ResidencyTransitionIDs = nil
	plan.SessionCheckpointable = false
	now := time.Now().UTC()
	w.Status = domain.WorkloadRunning
	w.StartedAt = &now
	w.FinishedAt = nil
	w.ExecutionAttempts++
	if target.CloudProviderID != "" {
		w.CloudAttempts++
	}
	w.Plan = plan
	w.Execution = nil
	w.Error = ""
	w.Decision = domain.AdmissionDecision{Admitted: true, Confidence: .9, TargetID: target.ID, AcceleratorID: target.AcceleratorID, ContextLimit: simpleLLMContextLimit(target, req.Model), TargetSlots: slots, CapacitySource: target.CapacitySource, CapacityVerified: target.CapacityVerified, SessionCheckpointable: false}
	w.UpdatedAt = now
	updated, err := m.replaceWorkloadCAS(ctx, w, workloadStatuses(domain.WorkloadQueued, domain.WorkloadWaiting), "")
	if err != nil {
		return false
	}
	w = updated
	m.recordTraceAdmission(ctx, w, target)
	m.audit(ctx, w.Request.OwnerID, w.Request.ID, "workload.admitted", "info", w.Decision)
	if w.Request.Notifications.OnStart {
		m.enqueueNotification(ctx, w, "workload.started")
	}
	m.lifecycleMu.Lock()
	parent := m.managerCtx
	closed := m.lifecycleClosed
	m.lifecycleMu.Unlock()
	if closed {
		return false
	}
	if parent == nil {
		parent = context.Background()
	}
	runCtx, cancel := context.WithTimeout(parent, simpleLLMRequestTimeout)
	m.mu.Lock()
	m.cancels[w.Request.ID] = cancel
	if w.Request.InteractiveStream {
		if session := m.streamSessions[w.Request.ID]; session != nil {
			select {
			case session.segments <- streamSegment{ctx: runCtx, target: target}:
				m.mu.Unlock()
				return true
			default:
				m.mu.Unlock()
				cancel()
				return false
			}
		}
		pending := &pendingStream{ctx: runCtx, cancel: cancel, target: target, attached: make(chan struct{})}
		if client, ok := m.streamClients.Load(w.Request.ID); ok {
			pending.clientCtx = client.(*streamClient).ctx
		}
		m.pendingStreams[w.Request.ID] = pending
		if m.trackAsync() {
			pending.timer = time.AfterFunc(0, func() {
				defer pending.timerDone.Do(m.untrackAsync)
				if pending.waitForAbandonedClient() {
					m.expirePendingStream(w.Request.ID, pending)
				}
			})
		}
		m.mu.Unlock()
		return true
	}
	m.mu.Unlock()
	if !m.trackAsync() {
		cancel()
		return false
	}
	go func() {
		defer m.untrackAsync()
		m.executeSimpleLLM(runCtx, w.Request.ID, target)
	}()
	return true
}

func simpleLLMRetryable(err error) bool {
	var backend *BackendError
	return errors.As(err, &backend) && backend.Retryable
}

func (m *Manager) requeueSimpleLLM(ctx context.Context, w *domain.Workload, target Target, failure error) bool {
	if !simpleLLMCanRequeue(w, target, failure) {
		return false
	}
	retryAt := time.Now().UTC().Add(simpleLLMRouteCooldown)
	if target.CloudProviderID != "" {
		retryAt, _ = m.recordProviderFailure(target, failure)
		m.cloudConcurrencyFailed(target, workloadModel(w), failure)
		if backend, account := cloudAccountError(failure); account {
			m.pauseCloudProvider(target, backend.Message, retryAt)
		}
		// After its cloud attempts the job still has its local ones: it waits for
		// a local route instead of failing (candidates skip cloud from here on).
		localLeft := w.ExecutionAttempts-w.CloudAttempts < simpleLLMMaxAttempts
		m.noteCloudFailure(w.Request.ID, failure, w.CloudAttempts < 2 || localLeft)
	}
	if target.CloudProviderID == "" {
		m.simpleLLMCooldown(target.ID, workloadModel(w))
	}
	now := time.Now().UTC()
	w.Status = domain.WorkloadWaiting
	w.Decision = domain.AdmissionDecision{Admitted: false, Blocker: "simple llama.cpp route failed; retrying on another route", Confidence: .9}
	w.Plan = nil
	w.Execution = nil
	w.StartedAt = nil
	w.FinishedAt = nil
	w.Error = failure.Error()
	if w.TargetRetryAfter == nil {
		w.TargetRetryAfter = make(map[string]time.Time)
	}
	w.TargetRetryAfter[target.ID] = retryAt
	w.UpdatedAt = now
	return m.persistSimpleLLMRequeue(w)
}

func simpleLLMCanRequeue(w *domain.Workload, target Target, failure error) bool {
	if w == nil || !simpleLLMRetryable(failure) {
		return false
	}
	if target.CloudProviderID != "" {
		localLeft := w.ExecutionAttempts-w.CloudAttempts < simpleLLMMaxAttempts
		return w.CloudAttempts < 2 || localLeft
	}
	return w.ExecutionAttempts-w.CloudAttempts < simpleLLMMaxAttempts
}

func (m *Manager) persistSimpleLLMRequeue(desired *domain.Workload) bool {
	ctx := m.simpleLLMControllerContext()
	backoff := 250 * time.Millisecond
	for {
		current, err := m.store.GetWorkload(ctx, desired.Request.ID)
		if err == nil {
			if current.Status != domain.WorkloadRunning || current.CancellationOwner != "" {
				return true
			}
			copy := *desired
			copy.Revision, copy.InferenceRevision = current.Revision, current.InferenceRevision
			if _, writeErr := m.replaceWorkloadCAS(ctx, &copy, workloadStatuses(domain.WorkloadRunning), ""); writeErr == nil {
				return true
			} else {
				m.log.Warn("retry simple llama.cpp requeue write", "workload_id", desired.Request.ID, "error", writeErr)
			}
		} else {
			m.log.Warn("read simple llama.cpp requeue workload for retry", "workload_id", desired.Request.ID, "error", err)
		}
		if !m.waitSimpleLLMRetry(ctx, backoff) {
			return false
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

func (m *Manager) executeSimpleLLM(ctx context.Context, id string, target Target) {
	defer func() {
		m.mu.Lock()
		delete(m.cancels, id)
		m.mu.Unlock()
		m.simpleLLMRelease(id)
	}()
	w, err := m.store.GetWorkload(context.WithoutCancel(ctx), id)
	if err != nil {
		return
	}
	m.mu.RLock()
	adapter, ok := m.adapters[w.Request.Adapter].(*HTTPAdapter)
	m.mu.RUnlock()
	if !ok {
		m.fail(context.WithoutCancel(ctx), w, "simple llama.cpp scheduler requires the HTTP adapter")
		return
	}
	m.simpleLLM.mu.Lock()
	assignment := m.simpleLLM.running[id]
	m.simpleLLM.mu.Unlock()
	handle, err := adapter.StartSimpleAsync(ctx, w.Request, w.Plan, target, assignment.slotID)
	if err == nil {
		w.Execution = handle
		w.UpdatedAt = time.Now().UTC()
		w, err = m.replaceWorkloadCAS(context.WithoutCancel(ctx), w, workloadStatuses(domain.WorkloadRunning), "")
	}
	if err != nil {
		m.finishSimpleLLMFailure(w, target, err)
		return
	}
	m.simpleLLMSetHandle(id, adapter, target, handle)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		m.simpleLLMUpdateUsage(id, adapter, handle)
		obs, observeErr := adapter.Observe(ctx, w.Request, w.Plan, handle, target)
		if observeErr != nil {
			_, _, _ = adapter.CollectOutputs(context.WithoutCancel(ctx), w.Request, w.Plan, handle, target)
			m.finishSimpleLLMFailure(w, target, observeErr)
			return
		}
		latest, getErr := m.store.GetWorkload(context.WithoutCancel(ctx), id)
		if getErr != nil || latest.Status != domain.WorkloadRunning || latest.Plan == nil || w.Plan == nil || latest.Plan.ID != w.Plan.ID {
			return
		}
		w = latest
		if obs.Status == domain.WorkloadSucceeded {
			output, refs, collectErr := adapter.CollectOutputs(context.WithoutCancel(ctx), w.Request, w.Plan, handle, target)
			if collectErr != nil {
				m.finishSimpleLLMFailure(w, target, collectErr)
				return
			}
			now := time.Now().UTC()
			w.Status = domain.WorkloadSucceeded
			w.Progress = 1
			w.Execution = handle
			if err := m.settleCloud(context.WithoutCancel(ctx), w, target); err != nil {
				m.finishSimpleLLMFailure(w, target, err)
				return
			}
			w.InlineOutput = output
			w.OutputRefs = refs
			w.Error = ""
			w.UpdatedAt, w.FinishedAt = now, &now
			persisted := m.persistSimpleLLMTerminal(w)
			var persistErr error
			if persisted == nil {
				persistErr = errors.New("controller stopped before simple llama.cpp terminal state was persisted")
			}
			if persistErr == nil && persisted.Status == domain.WorkloadSucceeded {
				m.syncPromptMapping(context.Background(), persisted)
				m.settleWorkloadBudget(context.Background(), persisted)
				m.recordProviderSuccess(target)
				m.audit(context.Background(), persisted.Request.OwnerID, id, "workload.succeeded", "info", nil)
				m.exportResults(persisted)
				if persisted.Request.Notifications.OnFinish {
					m.enqueueNotification(context.Background(), persisted, "workload.succeeded")
				}
			}
			return
		}
		if obs.Status == domain.WorkloadFailed || obs.Status == domain.WorkloadCancelled {
			message := obs.Error
			if message == "" {
				message = "llama.cpp backend reported " + string(obs.Status)
			}
			m.finishSimpleLLMFailure(w, target, errors.New(message))
			return
		}
		select {
		case <-ctx.Done():
			if !m.isCancelling(id) {
				m.finishSimpleLLMFailure(w, target, ctx.Err())
			}
			return
		case <-ticker.C:
		}
	}
}

// persistSimpleLLMTerminal keeps retrying a completed local execution while
// this controller is alive. A request timeout must not cancel durable state
// repair after the backend has already finished.
func (m *Manager) persistSimpleLLMTerminal(terminal *domain.Workload) *domain.Workload {
	ctx := m.simpleLLMControllerContext()
	backoff := 250 * time.Millisecond
	for {
		current, err := m.store.GetWorkload(ctx, terminal.Request.ID)
		if err == nil {
			if current.Status != domain.WorkloadRunning || current.CancellationOwner != "" {
				return current
			}
			desired := *terminal
			desired.Revision, desired.InferenceRevision = current.Revision, current.InferenceRevision
			if current.Plan == nil || terminal.Plan == nil || current.Plan.ID != terminal.Plan.ID {
				return current
			}
			if persisted, writeErr := m.replaceWorkloadCAS(ctx, &desired, workloadStatuses(domain.WorkloadRunning), ""); writeErr == nil {
				return persisted
			} else {
				m.log.Warn("retry simple llama.cpp terminal workload write", "workload_id", terminal.Request.ID, "error", writeErr)
			}
		} else {
			m.log.Warn("read simple llama.cpp terminal workload for retry", "workload_id", terminal.Request.ID, "error", err)
		}
		if !m.waitSimpleLLMRetry(ctx, backoff) {
			return nil
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

func (m *Manager) simpleLLMControllerContext() context.Context {
	m.lifecycleMu.Lock()
	defer m.lifecycleMu.Unlock()
	if m.managerCtx != nil {
		return m.managerCtx
	}
	if m.lifecycleClosed {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		return ctx
	}
	return context.Background()
}

func (m *Manager) waitSimpleLLMRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (m *Manager) finishSimpleLLMFailure(w *domain.Workload, target Target, failure error) {
	if w == nil || failure == nil || m.isCancelling(w.Request.ID) {
		return
	}
	ctx := m.simpleLLMControllerContext()
	backoff := 250 * time.Millisecond
	for {
		latest, err := m.store.GetWorkload(ctx, w.Request.ID)
		if err == nil {
			if latest.Status != domain.WorkloadRunning || latest.CancellationOwner != "" {
				return
			}
			if simpleLLMCanRequeue(latest, target, failure) && m.requeueSimpleLLM(ctx, latest, target, failure) {
				m.signal()
				return
			}
			m.fail(ctx, latest, failure.Error())
			if stored, getErr := m.store.GetWorkload(ctx, w.Request.ID); getErr == nil && stored.Status != domain.WorkloadRunning {
				return
			}
		} else {
			m.log.Warn("read simple llama.cpp failed workload for retry", "workload_id", w.Request.ID, "error", err)
		}
		if !m.waitSimpleLLMRetry(ctx, backoff) {
			return
		}
		if backoff < 5*time.Second {
			backoff *= 2
		}
	}
}

func (m *Manager) executeSimpleLLMStream(ctx context.Context, id string, target Target, session *streamSession) (*domain.Workload, error) {
	defer func() {
		m.mu.Lock()
		delete(m.cancels, id)
		m.mu.Unlock()
		m.simpleLLMRelease(id)
	}()
	w, err := m.store.GetWorkload(context.WithoutCancel(ctx), id)
	if err != nil {
		err = cloudBackendError(target, err, 0)
		return nil, err
	}
	m.mu.RLock()
	adapter, ok := m.adapters[w.Request.Adapter].(*HTTPAdapter)
	m.mu.RUnlock()
	if !ok {
		return w, errors.New("simple llama.cpp scheduler requires the HTTP adapter")
	}
	emit := func(chunk []byte) error {
		if simpleLLMDeliveredChunk(chunk) {
			m.simpleLLMMarkLoaded(target.ID, w.Plan.Model)
		}
		session.mu.Lock()
		defer session.mu.Unlock()
		session.lastActivity = time.Now()
		if err := session.emit(chunk); err != nil {
			if !session.clientDisconnected {
				session.clientDisconnected = true
				close(session.clientDone)
			}
			return err
		}
		if simpleLLMDeliveredChunk(chunk) {
			session.delivered = true
			session.segmentDelivered = true
		}
		if len(chunk) > 0 {
			session.recordForwardedLocked(chunk)
			session.transcript = append(session.transcript, chunk...)
		}
		return nil
	}
	m.simpleLLM.mu.Lock()
	assignment := m.simpleLLM.running[id]
	m.simpleLLM.mu.Unlock()
	resumePlan := w.Plan
	restored := false
	if assignment.snapshot != "" {
		restoreCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if !restoreSimpleLLMKV(restoreCtx, adapter, target, w.Plan.Model, assignment.slotID, assignment.snapshot) {
			m.log.Debug("simple llama.cpp KV restore failed; replaying stream", "workload_id", id)
		} else {
			restored = true
			session.mu.Lock()
			session.poolPaused = true
			session.mu.Unlock()
		}
		cancel()
	}
	if plan, planErr := session.poolResumePlan(w.Request, w.Plan); planErr != nil {
		return w, planErr
	} else if plan != nil {
		resumePlan = plan
	}
	if restored && resumePlan != nil {
		var body map[string]any
		if json.Unmarshal(resumePlan.Material, &body) == nil {
			body["cache_prompt"] = true
			if material, marshalErr := json.Marshal(body); marshalErr == nil {
				copyPlan := *resumePlan
				copyPlan.Material = material
				resumePlan = &copyPlan
			}
		}
	}
	handle, err := adapter.StartSimpleStreamLive(ctx, w.Request, resumePlan, target, assignment.slotID, emit)
	if err == nil {
		w.Execution = handle
		m.simpleLLMSetHandle(id, adapter, target, handle)
		w.UpdatedAt = time.Now().UTC()
		w, err = m.replaceWorkloadCAS(context.WithoutCancel(ctx), w, workloadStatuses(domain.WorkloadRunning), "")
	}
	if err == nil {
		for {
			m.simpleLLMUpdateUsage(id, adapter, handle)
			obs, observeErr := adapter.Observe(ctx, w.Request, w.Plan, handle, target)
			if observeErr != nil {
				err = observeErr
				break
			}
			if obs.Status == domain.WorkloadSucceeded {
				break
			}
			if obs.Status == domain.WorkloadFailed || obs.Status == domain.WorkloadCancelled {
				err = errors.New(obs.Error)
				break
			}
			select {
			case <-ctx.Done():
				err = ctx.Err()
			case <-time.After(25 * time.Millisecond):
			}
			if err != nil {
				break
			}
		}
	}
	if err != nil {
		session.mu.Lock()
		delivered := session.delivered
		if backendParked(err) {
			session.poolPaused = true
		}
		session.mu.Unlock()
		err = cloudBackendError(target, err, 0)
		if backendParked(err) {
			if persistErr := m.persistStreamPrefix(context.Background(), id, session); persistErr != nil {
				return w, persistErr
			}
			if m.requeueSimpleLLM(context.Background(), w, target, err) {
				latest, _ := m.store.GetWorkload(context.Background(), id)
				m.signal()
				return latest, errStreamRetry
			}
		}
		if !delivered && m.requeueSimpleLLM(context.Background(), w, target, err) {
			latest, _ := m.store.GetWorkload(context.Background(), id)
			return latest, errStreamRetry
		}
		if !m.isCancelling(id) {
			m.fail(context.Background(), w, err.Error())
		}
		latest, _ := m.store.GetWorkload(context.Background(), id)
		return latest, err
	}
	latest, err := m.store.GetWorkload(context.Background(), id)
	if err != nil || latest.Status != domain.WorkloadRunning {
		return latest, err
	}
	now := time.Now().UTC()
	latest.Status = domain.WorkloadSucceeded
	latest.Progress = 1
	latest.Execution = handle
	if err := m.settleCloud(context.Background(), latest, target); err != nil {
		m.fail(context.Background(), latest, err.Error())
		return latest, err
	}
	latest.InlineOutput = []byte(`{"streamed":true}`)
	session.mu.Lock()
	latest.StreamOutput = append([]byte(nil), session.transcript...)
	if session.partial != nil {
		if answer, aggregateErr := session.partial.result(); aggregateErr == nil {
			latest.InlineOutput = answer
		}
	}
	if len(session.responseOutput) > 0 {
		latest.InlineOutput = combinedResponseOutput(session.responseOutput, session.partial)
	}
	session.mu.Unlock()
	latest.Error = ""
	latest.UpdatedAt, latest.FinishedAt = now, &now
	persisted, err := m.replaceWorkloadCAS(context.Background(), latest, workloadStatuses(domain.WorkloadRunning), "")
	if err == nil {
		m.syncPromptMapping(context.Background(), persisted)
		m.settleWorkloadBudget(context.Background(), persisted)
		m.recordProviderSuccess(target)
		m.audit(context.Background(), persisted.Request.OwnerID, id, "workload.succeeded", "info", map[string]bool{"streamed": true})
		if persisted.Request.Notifications.OnFinish {
			m.enqueueNotification(context.Background(), persisted, "workload.succeeded")
		}
	}
	return persisted, err
}

// simpleLLMClient is the fairness key: the owner, else the principal.
func simpleLLMClient(w *domain.Workload) string {
	if w.Request.OwnerID != "" {
		return w.Request.OwnerID
	}
	return w.Request.PrincipalID
}

// fairSimpleLLMOrder interleaves clients so a one-off request is not starved by
// another client's bulk backlog (a single calliope-farm request waited 15 min
// behind a busy client's queue for the same, already loaded model, 2026-11-14).
// The next position goes to the client with the fewest jobs running plus
// already placed earlier in this order; ties go to the higher-priority, then
// older, head job. Within one client, priority then age decide as before.
func fairSimpleLLMOrder(queue []*domain.Workload, running map[string]int) []*domain.Workload {
	byClient := make(map[string][]*domain.Workload)
	clients := make([]string, 0)
	for _, w := range queue {
		client := simpleLLMClient(w)
		if _, seen := byClient[client]; !seen {
			clients = append(clients, client)
		}
		byClient[client] = append(byClient[client], w)
	}
	for _, client := range clients {
		jobs := byClient[client]
		sort.SliceStable(jobs, func(i, j int) bool {
			left, right := effectiveWorkloadPriority(jobs[i]), effectiveWorkloadPriority(jobs[j])
			if left != right {
				return left > right
			}
			return jobs[i].CreatedAt.Before(jobs[j].CreatedAt)
		})
	}
	load := make(map[string]int, len(clients))
	for _, client := range clients {
		load[client] = running[client]
	}
	ordered := make([]*domain.Workload, 0, len(queue))
	for len(ordered) < len(queue) {
		best := ""
		for _, client := range clients {
			if len(byClient[client]) == 0 {
				continue
			}
			if best == "" {
				best = client
				continue
			}
			if load[client] != load[best] {
				if load[client] < load[best] {
					best = client
				}
				continue
			}
			head, bestHead := byClient[client][0], byClient[best][0]
			if p, q := effectiveWorkloadPriority(head), effectiveWorkloadPriority(bestHead); p != q {
				if p > q {
					best = client
				}
				continue
			}
			if head.CreatedAt.Before(bestHead.CreatedAt) {
				best = client
			}
		}
		ordered = append(ordered, byClient[best][0])
		byClient[best] = byClient[best][1:]
		load[best]++
	}
	return ordered
}

// reserveSimpleLLMRouteLocked drains one route for a model that no route holds
// and no idle route can take: busy cards are refilled with their current model
// the moment a slot frees, so without a reservation they never go idle and the
// other model waits forever (a qwen3.8 request starved behind 50+ gemma jobs on
// both cards, 2026-11-15). Prefers a route whose model is also on another route,
// then the fewest jobs in flight. Caller holds m.simpleLLM.mu.
func (m *Manager) reserveSimpleLLMRouteLocked(model string, candidates []simpleLLMCandidate, now time.Time, waiting map[string]int) {
	current := make(map[string]int)
	for _, candidate := range candidates {
		if candidate.target.Cloud {
			continue
		}
		state := m.simpleLLM.routes[candidate.target.ID]
		if state == nil {
			continue
		}
		current[state.currentModel]++
	}
	best, bestState, bestShared := "", (*simpleLLMRouteState)(nil), false
	for _, candidate := range candidates {
		if candidate.target.Cloud {
			continue
		}
		// only a card that can run the model: the worker's only LLM card was
		// reserved for qwen3.8-9b (served by the 780M node alone) and sat idle
		// with 600 jobs queued, while gemma-31b reserved the 780M (2026-11-29)
		if !containsString(candidate.target.Models, model) {
			continue
		}
		state := m.simpleLLM.routes[candidate.target.ID]
		if state == nil || state.currentModel == model || state.reservedFor != "" || state.failedUntil[model].After(now) {
			continue
		}
		// a busy card that just switched (or was just reserved) keeps its model
		// for a dwell: 8x its load time, at least 8 minutes, so a swap's drain
		// and load (~1-2 min) are a small share of the card's time. The old
		// 2 min let three backlogged models trade the worker's two cards every
		// ~2 min (13 swaps in 29 min, 2026-11-22). An idle card swaps at once
		// only when its model has nothing queued: a card that just swapped runs
		// one warming job, and between that job and the next it looked idle, so
		// the 3090 ran one qwen3-vl job of 98 and went to gemma-26b (2026-11-29).
		dwell := max(simpleLLMSwapDwell, 8*state.swapDuration)
		if state.inFlight == 0 && waiting[state.currentModel] == 0 {
			dwell = 0
		}
		if !state.lastSwap.IsZero() && now.Sub(state.lastSwap) < dwell || !state.reservedAt.IsZero() && now.Sub(state.reservedAt) < dwell {
			continue
		}
		// never a card the owner reserved for mining or ComfyUI
		if m.reservationBlocker(candidate.target, "llm") != "" {
			continue
		}
		shared := current[state.currentModel] > 1
		if best == "" || shared && !bestShared || shared == bestShared && (state.inFlight < bestState.inFlight || state.inFlight == bestState.inFlight && candidate.target.ID < best) {
			best, bestState, bestShared = candidate.target.ID, state, shared
		}
	}
	if bestState != nil {
		bestState.reservedFor = model
		bestState.reservedAt = now
		m.log.Info("simple llm route reserved", "route", best, "model", model, "draining", bestState.currentModel, "in_flight", bestState.inFlight)
	}
}

// clearStaleSimpleLLMReservations releases routes reserved for a model nobody waits for any more.
func (m *Manager) clearStaleSimpleLLMReservations(queued map[string]int) {
	m.simpleLLM.mu.Lock()
	defer m.simpleLLM.mu.Unlock()
	for _, state := range m.simpleLLM.routes {
		if state.reservedFor != "" && queued[state.reservedFor] == 0 {
			state.reservedFor = ""
		}
	}
}

// publishSimpleLLMOrder records the dispatch order of this pass (grouped by
// model, swap-minimizing) so the console lists the queue as it will run,
// not by arrival time (owner, 2026-11-22: "the queue isn't getting
// reordered by model").
func (m *Manager) publishSimpleLLMOrder(queue []*domain.Workload) {
	order := make(map[string]int, len(queue))
	for i, w := range queue {
		order[w.Request.ID] = i + 1
	}
	m.simpleLLMOrder.Store(&order)
}

// QueueOrder is each waiting LLM job's 1-based place in the dispatch order.
func (m *Manager) QueueOrder() map[string]int {
	if order := m.simpleLLMOrder.Load(); order != nil {
		return *order
	}
	return map[string]int{}
}

// pausedPrincipalBlocker is the waiting reason of a paused client's jobs.
const pausedPrincipalBlocker = "paused by operator: this client's queued jobs wait until it is resumed"

// SetPausedPrincipals pauses the queued LLM jobs of these principals (from
// workloads.paused_principals): they stay queued and leave the cards to other
// clients; running jobs finish (owner, 2026-11-28: let a bulk client's
// backlog wait while vision models are tried).
func (m *Manager) SetPausedPrincipals(ids []string) {
	paused := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id = strings.TrimSpace(id); id != "" {
			paused[id] = true
		}
	}
	m.pausedPrincipals.Store(&paused)
	m.signal()
}

func (m *Manager) principalPaused(id string) bool {
	paused := m.pausedPrincipals.Load()
	return paused != nil && (*paused)[id]
}

// simpleLLMModelTakesImages: some llama.cpp route may take images for the
// model (vision reported or unknown). An image job for a text-only model
// said "request context 2464 exceeds every eligible route" (2026-11-29).
func (m *Manager) simpleLLMModelTakesImages(model string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, target := range m.targets {
		if target.Adapter != "llamacpp" || target.Cloud || !containsString(target.Models, model) {
			continue
		}
		if pool, ok := modelPool(target, model); !ok || pool.Vision == nil || *pool.Vision {
			return true
		}
	}
	return false
}
