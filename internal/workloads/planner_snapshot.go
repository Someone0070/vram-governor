package workloads

import (
	"context"
	"math"
	"reflect"
	"sort"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
)

// PlannerSnapshot reads facts only. It never resolves instances through node
// commands, acquires a lease, or calls admission/lifecycle adapters.
func (m *Manager) PlannerSnapshot(ctx context.Context) (planner.Snapshot, error) {
	releaseMemory := planner.EnterPlanning()
	defer releaseMemory()
	s := planner.Snapshot{Objective: m.PlannerRuntime().Objective.Effective(), ArrivalRates: map[string]capability.Distribution{}}
	// Only open work matters, and this runs on every admission signal: never
	// read the whole workloads table here.
	rows, facts, err := m.controllerFacts(ctx)
	if err != nil {
		return s, err
	}
	diskUnavailable := map[string]bool{}
	nodes := m.nodes
	if nodes == nil {
		nodes, _ = m.store.(store.NodeStore)
	}
	// A nil store pointer inside the interface is not a node store.
	if v := reflect.ValueOf(nodes); nodes != nil && v.Kind() == reflect.Pointer && v.IsNil() {
		nodes = nil
	}
	if nodes != nil {
		inventory, err := nodes.ListNodes(ctx)
		if err != nil {
			return s, err
		}
		for _, n := range inventory {
			diskUnavailable[n.ID] = n.Observed.Connectivity != "" && n.Observed.Connectivity != domain.ConnectivityConnected
			pn := planner.Node{ID: n.ID}
			for _, c := range n.Accelerators {
				card := planner.Card{ID: c.ID, TotalMiB: float64(c.VRAMTotalMB), FreeMiB: float64(c.VRAMFreeMB)}
				lease, err := m.store.GetAcceleratorLease(ctx, c.ID)
				if err != nil && err != store.ErrNotFound {
					return s, err
				}
				if lease != nil && lease.ExpiresAt.After(time.Now()) {
					card.Holder = lease.WorkloadID
				}
				pn.Cards = append(pn.Cards, card)
			}
			s.Nodes = append(s.Nodes, pn)
		}
	}
	now := time.Now()
	history, err := m.plannerHistory(ctx, facts)
	if err != nil {
		return s, err
	}
	outputSamples := map[string][]float64{}
	bytesSamples := map[string][]float64{}
	arrivals := map[string][]time.Time{}
	for _, r := range history {
		if r.Model == "" {
			continue
		}
		arrivals[r.Model] = append(arrivals[r.Model], r.Arrival)
		if r.CompletionTokens > 0 {
			outputSamples[r.Model] = append(outputSamples[r.Model], float64(r.CompletionTokens))
		}
		if r.PromptTokens > 0 && r.Shape.PromptBytes > 0 {
			bytesSamples[r.Model] = append(bytesSamples[r.Model], float64(r.PromptTokens)/float64(r.Shape.PromptBytes))
		}
	}
	var arrivalGaps []float64
	for model, times := range arrivals {
		sort.Slice(times, func(i, j int) bool { return times[i].Before(times[j]) })
		var rates []float64
		for i := 1; i < len(times); i++ {
			if gap := times[i].Sub(times[i-1]).Seconds(); gap > 0 {
				rates = append(rates, 1/gap)
				arrivalGaps = append(arrivalGaps, gap)
			}
		}
		s.ArrivalRates[model] = planner.ArrivalRate(now, times)
	}
	for _, w := range rows {
		if w.CancellationOwner != "" || m.queuedClientPaused(w) {
			continue
		}
		if w.Status != domain.WorkloadQueued && w.Status != domain.WorkloadWaiting && w.Status != domain.WorkloadRunning {
			continue
		}
		if runtimeClass(w.Request.Adapter) != "" {
			continue
		}
		r := facts[w.Request.ID]
		if r.Model == "" {
			continue
		}
		output := float64(r.MaxOutput)
		if output <= 0 {
			output = capability.Measure(outputSamples[r.Model]).Mean
		}
		m.parkWatch.mu.Lock()
		sum, count := 0.0, 0
		for _, v := range m.parkWatch.answers[r.Model] {
			if !v.at.After(now) {
				sum += float64(v.tokens)
				count++
			}
		}
		m.parkWatch.mu.Unlock()
		if count > 0 {
			output = math.Min(output, sum/float64(count))
		}
		prompt := float64(r.PromptTokens)
		if prompt <= 0 {
			prompt = math.Max(0, float64(r.ContextTokens-r.MaxOutput))
			if prompt == 0 {
				prompt = math.Ceil(float64(r.Shape.PromptBytes) * capability.Measure(bytesSamples[r.Model]).Mean)
			}
		}
		j := planner.Job{OutputSize: capability.Measure(outputSamples[r.Model]), PromptSize: capability.Measure(bytesSamples[r.Model]).Scale(float64(r.Shape.PromptBytes)), WorkUnknown: prompt == 0 && r.Shape.PromptBytes > 0, ID: r.ID, Model: r.Model, PromptTokens: prompt, OutputTokens: output, Context: int(math.Ceil(prompt + output)), Priority: r.Priority, Running: w.Status == domain.WorkloadRunning, PlacementID: r.TargetID, QueuedAt: w.CreatedAt}
		if j.Running {
			live, ok := m.LiveProgress(r.ID)
			if !ok {
				if value, found := m.asyncRuns.Load(r.ID); found {
					ref := value.(asyncRunRef)
					if source, yes := ref.adapter.(runProgressSource); yes {
						live, ok = source.RunProgress(ref.runID)
					}
				}
			}
			if ok {
				j.OutputTokens = math.Max(0, output-float64(live.Tokens))
				j.Context = max(j.Context, int(math.Ceil(math.Max(prompt, float64(live.PromptTotal))+float64(live.Tokens)+j.OutputTokens)))
				if live.PromptTotal > 0 {
					j.WorkUnknown = false
					j.PromptTokens = math.Max(0, float64(live.PromptTotal-live.PromptProcessed))
				} else {
					j.PromptTokens = 0
				}
			}
		}
		s.Jobs = append(s.Jobs, j)
	}
	m.planner.mu.Lock()
	after := m.planner.capAfter
	m.planner.mu.Unlock()

	capacity := m.plannerEvidenceCapacity()
	var fresh []capability.Record
	if backing, ok := m.store.(store.CapabilityStore); ok {
		if err := store.WalkCapability(ctx, backing, store.CapabilityQuery{After: after}, func(r capability.Record) {
			fresh = retainPlannerEvidence(append(fresh, r), capacity)
		}); err != nil {
			return s, err
		}
	}
	sort.Slice(fresh, func(i, j int) bool { return fresh[i].Sequence < fresh[j].Sequence })
	// Deferred unlock: a panic in speed repair once left planner.mu held and
	// stalled every later planning pass.
	var views []planner.CapabilityView
	var records []capability.Record
	var residencies []*domain.ModelResidency
	var transitions []*domain.ResidencyTransition
	func() {
		m.planner.mu.Lock()
		defer m.planner.mu.Unlock()
		for _, r := range fresh {
			if r.Sequence > m.planner.capAfter {
				m.planner.capRecords = append(m.planner.capRecords, r)
				m.planner.capAfter = r.Sequence
			}
		}
		if len(m.planner.capRecords) > capacity {
			m.planner.capViews = nil
			sort.Slice(m.planner.capRecords, func(i, j int) bool {
				a, b := m.planner.capRecords[i], m.planner.capRecords[j]
				if a.At.Equal(b.At) {
					return a.Sequence < b.Sequence
				}
				return a.At.Before(b.At)
			})
			m.planner.capRecords = retainPlannerEvidence(m.planner.capRecords, capacity)
		}
		records = m.repairedPlannerSpeedsLocked(m.planner.capRecords, history)
		views = m.planner.capViews
		if len(fresh) > 0 || views == nil {
			views = planner.Views(records)
			m.planner.capViews = views
		}
		residencies, transitions = m.planner.residencies, m.planner.transitions
	}()
	stale := true
	if stale {
		var err error
		if residencies, err = m.store.ListModelResidencies(ctx); err != nil {
			return s, err
		}
		if transitions, err = m.store.ListResidencyTransitions(ctx, capacity); err != nil {
			return s, err
		}
		m.planner.mu.Lock()
		m.planner.residencies, m.planner.transitions, m.planner.factsAt = residencies, transitions, time.Now()
		m.planner.mu.Unlock()
	}
	warm := map[string]bool{}
	targets := m.Targets()
	if budget := planner.BudgetFromContext(ctx); budget != nil && budget.Deadline().IsZero() {
		budget.LimitWindow(max(time.Since(m.planner.passStarted), planner.ClockResolution()) * time.Duration(max(1, len(targets)+len(rows)+len(records))))
	}
	var instances []*domain.ModelInstance
	if backing, ok := m.store.(store.InstanceStore); ok {
		instances, err = backing.ListInstances(ctx)
		if err != nil {
			return s, err
		}
	}
	scatter, err := m.plannerPredictionScatter(ctx)
	if err != nil {
		return s, err
	}
	s.PredictionScatter = scatter
	m.addPlannerCacheAffinity(&s, rows, now)
	sort.Slice(s.Jobs, func(i, j int) bool { return s.Jobs[i].ID < s.Jobs[j].ID })
	sort.Slice(s.Nodes, func(i, j int) bool { return s.Nodes[i].ID < s.Nodes[j].ID })
	for i := range s.Nodes {
		sort.Slice(s.Nodes[i].Cards, func(a, b int) bool { return s.Nodes[i].Cards[a].ID < s.Nodes[i].Cards[b].ID })
	}
	sort.Slice(instances, func(i, j int) bool { return instances[i].ID < instances[j].ID })
	sort.Slice(residencies, func(i, j int) bool { return residencies[i].ID < residencies[j].ID })
	sort.Slice(transitions, func(i, j int) bool { return transitions[i].ID < transitions[j].ID })
	var key string
	var cached planner.Snapshot
	var hit bool
	func() {
		m.planner.mu.Lock()
		defer m.planner.mu.Unlock()
		revisions := make(map[string]uint64, len(rows))
		for _, w := range rows {
			revisions[w.Request.ID] = w.Revision
		}
		key = plannerFactDigest(struct {
			WorkloadRevisions map[string]uint64
			Processes         plannerProcessMemorySnapshot
			Unavailable       map[string]bool
			Nodes             []planner.Node
			Jobs              []planner.Job
			Targets           []Target
			Instances         []*domain.ModelInstance
			Residencies       []*domain.ModelResidency
			Transitions       []*domain.ResidencyTransition
			Capability        int64
			Disks             map[string]planner.DiskInventory
			Invalid           map[string]bool
			Runtimes          map[string]runtimePlacementState
			Objective         planner.Objective
			DiskMode          string
			Scatter           capability.Distribution
		}{revisions, m.plannerProcessMemory(), diskUnavailable, s.Nodes, plannerAdmissionJobs(s.Jobs), targets, instances, residencies, transitions, m.planner.capAfter, m.planner.disks, m.planner.diskInvalid, m.planner.runtimes, s.Objective, m.planner.diskMode, scatter})
		cached = m.planner.snapshotCache
		hit = key == m.planner.snapshotKey
		for _, tr := range transitions {
			if tr.FinishedAt == nil {
				hit = false
			}
		}
		for _, v := range instances {
			if v.State != "ready" && v.State != "stopped" && v.State != "failed" {
				hit = false
			}
		}
		if hit {
			cached.EvaluationCost = m.planner.evaluationSamples
			cached.QueueChange = m.planner.queueIntervals
		}
	}()
	if hit {
		// Candidate generation is independent of streaming counters. Return fresh
		// remaining token work while reusing the placement/capability snapshot.
		jobs := make(map[string]planner.Job, len(s.Jobs))
		for _, j := range s.Jobs {
			jobs[j.ID] = j
		}
		cached.Jobs = append([]planner.Job(nil), cached.Jobs...)
		for i, j := range cached.Jobs {
			if live, ok := jobs[j.ID]; ok && j.Running {
				cached.Jobs[i].PromptTokens = live.PromptTokens
				cached.Jobs[i].OutputTokens = live.OutputTokens
				cached.Jobs[i].Context = live.Context
				cached.Jobs[i].WorkUnknown = live.WorkUnknown
			}
		}
		return planner.Canonical(cached), nil
	}
	byTarget := map[string]Target{}
	for _, t := range targets {
		byTarget[t.ID] = t
	}
	for _, r := range residencies {
		if r.ObservedTier == domain.ResidencyWarmRAM {
			if t, ok := byTarget[r.TargetID]; ok {
				warm[t.NodeID+"/"+r.Model] = true
			}
		}
	}
	unloads := map[string][]float64{}
	for _, t := range transitions {
		if t.StartedAt != nil && t.FinishedAt != nil && t.Status == domain.ResidencyTransitionSucceeded && t.FromTier == domain.ResidencyHotVRAM && t.ToTier != domain.ResidencyHotVRAM {
			unloads[t.TargetID] = append(unloads[t.TargetID], t.FinishedAt.Sub(*t.StartedAt).Seconds())
		}
	}
	for _, t := range targets {
		if planner.BudgetFromContext(ctx).Check() {
			break
		}
		if !t.Enabled || t.Cloud || t.Quarantined || len(targetAccelerators(t)) == 0 {
			continue
		}
		if runtimeClass(t.Adapter) != "" {
			continue
		}
		models := append([]string(nil), t.Models...)
		for model := range t.ModelPools {
			if !containsString(models, model) {
				models = append(models, model)
			}
		}
		for _, model := range models {
			if model == "*" || model == "" {
				continue
			}
			pool, ok := modelPool(t, model)
			if !ok {
				pool = ModelPool{Slots: t.Slots, PoolTokens: t.ContextLimit * t.Slots, MaxRequestTokens: t.ContextLimit}
			}
			p := planner.Placement{ID: t.ID, NodeID: t.NodeID, Model: model, Cards: targetAccelerators(t), Slots: pool.Slots, Context: pool.PoolTokens, MaxContext: pool.MaxRequestTokens, DecodeTPS: pool.DecodeTPS, PromptTPS: pool.PromptTPS, Efficiency: 0}
			tier := "disk"
			if warm[t.NodeID+"/"+model] {
				tier = "ram"
			}
			p = m.plannerEstimates(p, views, records, tier)
			var pooledUnloads []float64
			for _, samples := range unloads {
				pooledUnloads = append(pooledUnloads, samples...)
			}
			p = planner.SwitchCosts(p, pooledUnloads, nil)
			if values := unloads[t.ID]; len(values) > 0 {
				p.Unload = capability.Measure(values)
				p.UnloadSeconds = p.Unload.Mean
			}
			m.parkWatch.mu.Lock()
			if n, ok := m.parkWatch.latency[t.ID]; ok {
				p.ParkSeconds = n.Seconds()
				p.Park = capability.Measure([]float64{n.Seconds()})
				p.ResumeSeconds = n.Seconds()
				p.Resume = p.Park
			}
			m.parkWatch.mu.Unlock()
			s.Candidates = append(s.Candidates, p)
			resident := containsString(t.ResidentModels, model)
			// Running work is authoritative evidence that this target currently
			// hosts the model. Residency projections can lag admission/runtime
			// state, and omitting this placement makes Keep model a cold reload.
			for _, job := range s.Jobs {
				if job.Running && job.PlacementID == t.ID && job.Model == model {
					resident = true
					break
				}
			}
			for _, r := range residencies {
				if r.TargetID == t.ID && r.Model == model && r.ObservedTier == domain.ResidencyHotVRAM {
					resident = true
				}
			}
			for _, tr := range transitions {
				if tr.TargetID == t.ID && tr.Model == model && tr.ToTier == domain.ResidencyHotVRAM && tr.FinishedAt == nil {
					resident = true
					elapsed := 0.0
					if tr.StartedAt != nil {
						elapsed = now.Sub(*tr.StartedAt).Seconds()
					}
					p.LoadingSeconds = math.Max(0, p.LoadSeconds-elapsed)
					if p.LoadSeconds < 0 {
						p.LoadingSeconds = -1
					}
					break
				}
			}
			if resident {
				s.Placements = append(s.Placements, p)
			}
		}
	}
	if err := m.addRuntimeSnapshot(ctx, &s, rows, records, transitions); err != nil {
		return s, err
	}
	s = m.plannerBackgroundSnapshot(s)
	for ni := range s.Nodes {
		for ci := range s.Nodes[ni].Cards {
			c := &s.Nodes[ni].Cards[ci]
			if c.Holder == "" {
				for _, p := range s.Placements {
					if containsString(p.Cards, c.ID) {
						c.Holder = p.ID
						break
					}
				}
				continue
			}
			recognized := false
			for _, j := range s.Jobs {
				if j.Running && j.ID == c.Holder {
					recognized = true
				}
			}
			for _, p := range s.Placements {
				if c.Holder == companionOwner(p.ID) || c.Holder == p.ID {
					recognized = true
				}
			}
			c.Blocked = !recognized
		}
	}
	m.planner.mu.Lock()
	s.QueueChange = m.planner.queueIntervals
	m.planner.mu.Unlock()
	if s.QueueChange.Count == 0 {
		s.QueueChange = capability.Measure(arrivalGaps)
	}
	window := s.QueueChange.Mean
	if window <= 0 {
		for _, w := range rows {
			window = math.Max(window, now.Sub(w.CreatedAt).Seconds())
		}
	}
	deadline := time.Time{}
	if window > 0 {
		deadline = time.Now().Add(time.Duration(window * float64(time.Second)))
	}
	// Make transition timing available before generation filters unknown loads.
	views = plannerLoadViews(views, records, transitions, s.Jobs)
	var generated []planner.Placement
	if budget := planner.BudgetFromContext(ctx); budget != nil {
		generated = planner.CandidatesWithin(s.Nodes, views, s.Jobs, warm, budget)
	} else {
		generated = planner.CandidatesUntil(s.Nodes, views, s.Jobs, warm, deadline)
	}
	for i := range generated {
		p := &generated[i]
		var values []float64
		for _, observed := range unloads {
			values = append(values, observed...)
		}
		*p = planner.SwitchCosts(*p, values, nil)
	}
	for _, p := range generated {
		covered := false
		for _, t := range targets {
			if t.NodeID == p.NodeID && cardsEqual(targetAccelerators(t), p.Cards) && (containsString(t.Models, p.Model) || t.ModelPools[p.Model].PoolTokens > 0) {
				pool, ok := modelPool(t, p.Model)
				// An advertised router does not cover a different measured shape.
				if ok && pool.Slots == p.Slots && pool.PoolTokens == p.Context {
					covered = true
					break
				}
			}
		}
		if !covered {
			s.Candidates = append(s.Candidates, p)
		}
	}
	// Durable instances can be starting before their first target advertisement.
	// Include their exact spec without resolving or starting anything on a node.
	{
		for _, instance := range instances {
			if instance.Spec.Probe || instance.State == "stopped" || instance.State == "failed" {
				continue
			}
			found := false
			for _, p := range s.Placements {
				if p.ID == instance.TargetID && p.Model == instance.Spec.ModelID {
					found = true
				}
			}
			if found {
				continue
			}
			p := plannerPlacementFromInstance(instance)
			p = m.plannerEstimates(p, views, records, "disk")
			var pooled []float64
			for _, samples := range unloads {
				pooled = append(pooled, samples...)
			}
			p = planner.SwitchCosts(p, pooled, nil)
			if instance.State != "ready" {
				p.LoadingSeconds = math.Max(0, p.LoadSeconds-now.Sub(instance.UpdatedAt).Seconds())
				if p.LoadSeconds < 0 {
					p.LoadingSeconds = -1
				}
			}
			s.Placements = append(s.Placements, p)
			if p.DecodeTPS > 0 {
				s.Candidates = append(s.Candidates, p)
			}
			for ni := range s.Nodes {
				if s.Nodes[ni].ID != p.NodeID {
					continue
				}
				for ci := range s.Nodes[ni].Cards {
					c := &s.Nodes[ni].Cards[ci]
					if containsString(p.Cards, c.ID) && c.Holder == "" {
						c.Holder = p.ID
					}
				}
			}
		}
	}
	staleDisk := map[string]bool{}
	m.planner.mu.Lock()
	for _, inv := range m.planner.disks {
		// Inventory is fenced by the current controller session and node
		// liveness, rather than an unrelated optimization TTL.
		if !inv.At.Before(m.startedAt) && !diskUnavailable[inv.NodeID] && !m.planner.diskInvalid[inv.NodeID] {
			s.Disks = append(s.Disks, inv)
		} else {
			staleDisk[inv.NodeID] = true
			if m.planner.diskInvalid == nil {
				m.planner.diskInvalid = map[string]bool{}
			}
			m.planner.diskInvalid[inv.NodeID] = true
		}
	}
	diskMode := m.planner.diskMode
	m.planner.mu.Unlock()
	for i := range s.Candidates {
		p := &s.Candidates[i]
		for _, inv := range s.Disks {
			if inv.NodeID == p.NodeID && !inv.InstanceGateway && m.targetByID(p.ID).ID == "" {
				p.ControlUnavailable = "node cannot start instances: no instance gateway configured"
			}
		}
	}
	s = planner.AttachDisk(s)
	freshCandidates := s.Candidates[:0]
	for _, p := range s.Candidates {
		resident := false
		for _, old := range s.Placements {
			resident = resident || planner.Same(old, p)
		}
		if !staleDisk[p.NodeID] || resident || p.RuntimeClass != "" {
			freshCandidates = append(freshCandidates, p)
		} else {
			s.Removed = append(s.Removed, planner.CandidateRemoval{ID: p.ID, Model: p.Model, Reason: "node disk inventory is stale"})
		}
	}
	s.Candidates = freshCandidates
	if diskMode == "off" {
		filtered := s.Candidates[:0]
		for _, p := range s.Candidates {
			if p.Fetch == nil {
				filtered = append(filtered, p)
			} else {
				s.Removed = append(s.Removed, planner.CandidateRemoval{ID: p.ID, Model: p.Model, Reason: "disk fetch disabled"})
			}
		}
		s.Candidates = filtered
	}
	m.planner.mu.Lock()
	s.EvaluationCost = m.planner.evaluationSamples
	digestSnapshot := s
	digestSnapshot.EvaluationCost = capability.Distribution{}
	digestSnapshot.QueueChange = capability.Distribution{}
	digest := plannerAdmissionDigest(digestSnapshot)
	if digest != m.planner.observedDigest {
		if !m.planner.queueChangedAt.IsZero() {
			m.planner.queueIntervals = capability.Pool(m.planner.queueIntervals, capability.Distribution{Mean: now.Sub(m.planner.queueChangedAt).Seconds(), Count: 1})
		}
		m.planner.observedDigest = digest
		m.planner.queueChangedAt = now
	}
	if m.planner.queueIntervals.Count > 0 {
		s.QueueChange = m.planner.queueIntervals
	}
	m.planner.mu.Unlock()
	s = planner.Canonical(s)
	s = filterPlannerDemand(s)
	m.planner.mu.Lock()
	if cachedOnly, _ := ctx.Value(plannerCachedHistoryKey{}).(bool); !cachedOnly {
		m.planner.snapshotCache = s
		m.planner.snapshotKey = key
		m.planner.passSnapshot, m.planner.passSnapshotAt = s, time.Now()
	}
	m.planner.mu.Unlock()
	return planner.Canonical(s), nil

}

// recentPlannerSnapshot is the last full snapshot when at most maxAge old.
func (m *Manager) recentPlannerSnapshot(maxAge time.Duration) (planner.Snapshot, bool) {
	m.planner.mu.Lock()
	defer m.planner.mu.Unlock()
	if m.planner.passSnapshotAt.IsZero() || time.Since(m.planner.passSnapshotAt) > maxAge {
		return planner.Snapshot{}, false
	}
	return planner.Canonical(m.planner.passSnapshot), true
}
