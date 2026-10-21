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
	"vram-governor/internal/trace"
)

// PlannerSnapshot reads facts only. It never resolves instances through node
// commands, acquires a lease, or calls admission/lifecycle adapters.
func (m *Manager) PlannerSnapshot(ctx context.Context) (planner.Snapshot, error) {
	s := planner.Snapshot{Objective: m.PlannerRuntime().Objective.Effective(), ArrivalRates: map[string]capability.Distribution{}}
	// Only open work matters, and this runs on every admission signal: never
	// read the whole workloads table here.
	rows, err := m.store.ListControllerWorkloads(ctx)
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
	history, err := m.store.ListRecentWorkloads(ctx, time.Time{})
	if err != nil {
		return s, err
	}
	outputSamples := map[string][]float64{}
	bytesSamples := map[string][]float64{}
	arrivals := map[string][]time.Time{}
	for _, w := range history {
		r := trace.FromRow(store.TraceRow{Workload: w})
		if r.Model == "" {
			continue
		}
		arrivals[r.Model] = append(arrivals[r.Model], w.CreatedAt)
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
		if w.CancellationOwner != "" {
			continue
		}
		if w.Status != domain.WorkloadQueued && w.Status != domain.WorkloadWaiting && w.Status != domain.WorkloadRunning {
			continue
		}
		if runtimeClass(w.Request.Adapter) != "" {
			continue
		}
		r := trace.FromRow(store.TraceRow{Workload: w})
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
		j := planner.Job{OutputSize: capability.Measure(outputSamples[r.Model]), PromptSize: capability.Measure(bytesSamples[r.Model]).Scale(float64(r.Shape.PromptBytes)), WorkUnknown: prompt == 0 && r.Shape.PromptBytes > 0, ID: r.ID, Model: r.Model, PromptTokens: prompt, OutputTokens: output, Context: int(math.Ceil(prompt + output)), Priority: r.Priority, Running: w.Status == domain.WorkloadRunning, PlacementID: r.TargetID}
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
	var fresh []capability.Record
	if backing, ok := m.store.(store.CapabilityStore); ok {
		if err := store.WalkCapability(ctx, backing, store.CapabilityQuery{After: after}, func(r capability.Record) { fresh = append(fresh, r) }); err != nil {
			return s, err
		}
	}
	m.planner.mu.Lock()
	for _, r := range fresh {
		if r.Sequence > m.planner.capAfter {
			m.planner.capRecords = append(m.planner.capRecords, r)
			m.planner.capAfter = r.Sequence
		}
	}
	records := m.planner.capRecords
	stale := true
	residencies, transitions := m.planner.residencies, m.planner.transitions
	m.planner.mu.Unlock()
	if stale {
		var err error
		if residencies, err = m.store.ListModelResidencies(ctx); err != nil {
			return s, err
		}
		if transitions, err = m.store.ListResidencyTransitions(ctx, -1); err != nil {
			return s, err
		}
		m.planner.mu.Lock()
		m.planner.residencies, m.planner.transitions, m.planner.factsAt = residencies, transitions, time.Now()
		m.planner.mu.Unlock()
	}
	views := planner.Views(records)
	warm := map[string]bool{}
	targets := m.Targets()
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
	s.QueueChange = capability.Measure(m.planner.queueIntervals)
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
	generated := planner.CandidatesUntil(s.Nodes, views, s.Jobs, warm, deadline)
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
				covered = true
				break
			}
		}
		if !covered {
			s.Candidates = append(s.Candidates, p)
		}
	}
	// Durable instances can be starting before their first target advertisement.
	// Include their exact spec without resolving or starting anything on a node.
	if backing, ok := m.store.(store.InstanceStore); ok {
		instances, err := backing.ListInstances(ctx)
		if err != nil {
			return s, err
		}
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
			p := planner.Placement{ID: instance.TargetID, NodeID: instance.NodeID, Model: instance.Spec.ModelID, Cards: append([]string(nil), instance.Spec.Cards...), Slots: instance.Spec.Slots, Context: instance.Spec.Context, MaxContext: instance.Spec.Context, Efficiency: 1}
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
		}
	}
	s.Candidates = freshCandidates
	if diskMode == "off" {
		filtered := s.Candidates[:0]
		for _, p := range s.Candidates {
			if p.Fetch == nil {
				filtered = append(filtered, p)
			}
		}
		s.Candidates = filtered
	}
	m.planner.mu.Lock()
	s.EvaluationCost = capability.Measure(m.planner.evaluationSamples)
	digestSnapshot := s
	digestSnapshot.EvaluationCost = capability.Distribution{}
	digest := planner.Digest(digestSnapshot)
	if digest != m.planner.observedDigest {
		if !m.planner.queueChangedAt.IsZero() {
			m.planner.queueIntervals = append(m.planner.queueIntervals, now.Sub(m.planner.queueChangedAt).Seconds())
		}
		m.planner.observedDigest = digest
		m.planner.queueChangedAt = now
	}
	if len(m.planner.queueIntervals) > 0 {
		s.QueueChange = capability.Measure(m.planner.queueIntervals)
	}
	m.planner.mu.Unlock()
	scatter, e := m.plannerPredictionScatter(ctx)
	if e != nil {
		return s, e
	}
	s.PredictionScatter = scatter
	m.addPlannerCacheAffinity(&s, rows, now)
	return planner.Canonical(s), nil
}
