package workloads

import (
	"context"
	"math"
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
	s := planner.Snapshot{}
	// Only open work matters, and this runs on every admission signal: never
	// read the whole workloads table here.
	rows, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return s, err
	}
	nodes := m.nodes
	if nodes == nil {
		nodes, _ = m.store.(store.NodeStore)
	}
	if nodes != nil {
		inventory, err := nodes.ListNodes(ctx)
		if err != nil {
			return s, err
		}
		for _, n := range inventory {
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
	for _, w := range rows {
		if w.Status != domain.WorkloadQueued && w.Status != domain.WorkloadWaiting && w.Status != domain.WorkloadRunning {
			continue
		}
		r := trace.FromRow(store.TraceRow{Workload: w})
		if r.Model == "" {
			continue
		}
		output := float64(r.MaxOutput)
		if output <= 0 {
			output = defaultReservedOutputTokens
		}
		m.parkWatch.mu.Lock()
		sum, count := 0.0, 0
		for _, v := range m.parkWatch.answers[r.Model] {
			if now.Sub(v.at) <= curveStale {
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
				prompt = math.Ceil(float64(r.Shape.PromptBytes) / 4)
			}
		}
		j := planner.Job{ID: r.ID, Model: r.Model, PromptTokens: prompt, OutputTokens: output, Context: int(math.Ceil(prompt + output)), Priority: r.Priority, Running: w.Status == domain.WorkloadRunning, PlacementID: r.TargetID}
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
				j.OutputTokens = math.Max(1, output-float64(live.Tokens))
				j.Context = max(j.Context, int(math.Ceil(math.Max(prompt, float64(live.PromptTotal))+float64(live.Tokens)+j.OutputTokens)))
				if live.PromptTotal > 0 {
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
	stale := time.Since(m.planner.factsAt) > plannerFactsTTL
	residencies, transitions := m.planner.residencies, m.planner.transitions
	m.planner.mu.Unlock()
	if stale {
		var err error
		if residencies, err = m.store.ListModelResidencies(ctx); err != nil {
			return s, err
		}
		if transitions, err = m.store.ListResidencyTransitions(ctx, 1000); err != nil {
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
			st := m.withLearnedSpeeds(t, model)
			pool, ok := modelPool(st, model)
			if !ok {
				pool = ModelPool{Slots: max(1, t.Slots), PoolTokens: t.ContextLimit * max(1, t.Slots), MaxRequestTokens: t.ContextLimit}
				for _, v := range views {
					if v.Model == model && capability.CardKey(v.Cards) == capability.CardKey(targetAccelerators(t)) {
						for _, sp := range v.SpeedCurve {
							if sp.TargetID == t.ID && sp.Concurrency == 1 {
								pool.DecodeTPS = sp.DecodeTPS
								pool.PromptTPS = sp.PromptTPS
							}
						}
					}
				}
			}
			if pool.DecodeTPS <= 0 || pool.PoolTokens <= 0 {
				continue
			}
			p := planner.Placement{ID: t.ID, NodeID: t.NodeID, Model: model, Cards: targetAccelerators(t), Slots: pool.Slots, Context: pool.PoolTokens, MaxContext: pool.MaxRequestTokens, DecodeTPS: pool.DecodeTPS, PromptTPS: pool.PromptTPS, Efficiency: 1, LoadSeconds: 30, UnloadSeconds: 1, ParkSeconds: parkLatency0.Seconds(), ResumeSeconds: parkLatency0.Seconds()}
			for _, v := range views {
				if v.Model == model && capability.CardKey(v.Cards) == capability.CardKey(p.Cards) {
					if n := v.LoadTime["disk"]; n > 0 {
						p.LoadSeconds = n
					}
					if warm[t.NodeID+"/"+model] {
						if n := v.LoadTime["ram"]; n > 0 {
							p.LoadSeconds = n
						}
					}
				}
			}
			if values := unloads[t.ID]; len(values) > 0 {
				sort.Float64s(values)
				p.UnloadSeconds = values[len(values)/2]
			}
			m.parkWatch.mu.Lock()
			if n, ok := m.parkWatch.latency[t.ID]; ok {
				p.ParkSeconds = n.Seconds()
				p.ResumeSeconds = n.Seconds()
			}
			for n, point := range m.parkWatch.curves[t.ID] {
				if point.trusted(now) {
					p.Curve = append(p.Curve, planner.Speed{Concurrency: n, DecodeTPS: point.mean})
					if n > 1 {
						p.Efficiency = point.mean / (p.DecodeTPS * float64(n))
					}
				}
			}
			m.parkWatch.mu.Unlock()
			sort.Slice(p.Curve, func(i, j int) bool { return p.Curve[i].Concurrency < p.Curve[j].Concurrency })
			if len(p.Curve) > 0 {
				v := p.Curve[len(p.Curve)-1]
				p.Efficiency = v.DecodeTPS / (p.DecodeTPS * float64(v.Concurrency))
			}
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
					break
				}
			}
			if resident {
				s.Placements = append(s.Placements, p)
			}
		}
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
	generated := planner.Candidates(s.Nodes, views, s.Jobs, warm)
	for i := range generated {
		p := &generated[i]
		p.UnloadSeconds = 1
		p.ParkSeconds = parkLatency0.Seconds()
		p.ResumeSeconds = parkLatency0.Seconds()
		if p.LoadSeconds <= 0 {
			p.LoadSeconds = 30
		}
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
			p := planner.Placement{ID: instance.TargetID, NodeID: instance.NodeID, Model: instance.Spec.ModelID, Cards: append([]string(nil), instance.Spec.Cards...), Slots: instance.Spec.Slots, Context: instance.Spec.Context, MaxContext: instance.Spec.Context, LoadSeconds: 30, UnloadSeconds: 1, ParkSeconds: parkLatency0.Seconds(), ResumeSeconds: parkLatency0.Seconds(), Efficiency: 1}
			for _, v := range views {
				if v.Model != p.Model || capability.CardKey(v.Cards) != capability.CardKey(p.Cards) {
					continue
				}
				if seconds := v.LoadTime["disk"]; seconds > 0 {
					p.LoadSeconds = seconds
				}
				for _, speed := range v.SpeedCurve {
					if speed.Concurrency == 1 {
						p.DecodeTPS = speed.DecodeTPS
						p.PromptTPS = speed.PromptTPS
					}
				}
			}
			if instance.State != "ready" {
				p.LoadingSeconds = math.Max(0, p.LoadSeconds-now.Sub(instance.UpdatedAt).Seconds())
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
	return planner.Canonical(s), nil
}
