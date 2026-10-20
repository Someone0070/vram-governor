package workloads

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type ProbeCandidate struct {
	Spec       domain.InstanceSpec   `json:"spec"`
	Prediction capability.Prediction `json:"prediction"`
	Demand     int                   `json:"recent_demand"`
	IdleFor    time.Duration         `json:"idle_for_ns"`
}
type ProbeResult struct {
	ID    string              `json:"id"`
	Spec  domain.InstanceSpec `json:"spec"`
	State string              `json:"state"`
	Error string              `json:"error,omitempty"`
	At    time.Time           `json:"at"`
}
type probeControlState struct {
	leases     map[string][]*domain.AcceleratorLease
	enabled    atomic.Bool
	busy       atomic.Bool
	mu         sync.Mutex
	candidates []ProbeCandidate
	results    []ProbeResult
	active     map[string]context.CancelFunc
	next       time.Time
	// recovered is set once the store has been checked for probes left by
	// an earlier controller; until then every admission looks.
	recovered atomic.Bool
}

func (m *Manager) Probes(now time.Time) map[string]any {
	m.probes.mu.Lock()
	results := append([]ProbeResult{}, m.probes.results...)
	candidates := append([]ProbeCandidate{}, m.probes.candidates...)
	m.probes.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if rows, err := m.ListInstances(ctx); err == nil {
		seen := map[string]bool{}
		for _, r := range results {
			seen[r.ID] = true
		}
		for _, v := range rows {
			if v.Spec.Probe && !seen[v.ID] && (v.State == "stopped" || v.State == "failed") {
				results = append(results, ProbeResult{ID: v.ID, Spec: v.Spec, State: v.State, Error: v.LastError, At: v.UpdatedAt})
			}
		}
	}
	sort.Slice(results, func(i, j int) bool { return results[i].At.After(results[j].At) })
	if len(results) > 50 {
		results = results[:50]
	}
	return map[string]any{"enabled": m.probes.enabled.Load(), "candidates": candidates, "recent_results": results}
}
func queuedWork(w *domain.Workload) bool {
	return w != nil && (w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting)
}
func requestCouldUseTarget(w *domain.Workload, t Target) bool {
	if w == nil || (w.Request.PinnedTargetID != "" && w.Request.PinnedTargetID != t.ID) || w.Request.Adapter != t.Adapter {
		return false
	}
	model := workloadModel(w)
	return model == "" || containsString(t.Models, model)
}
func (m *Manager) queuedForCards(rows []*domain.Workload, cards []string) bool {
	for _, t := range m.Targets() {
		if !cardsOverlap(cards, targetAccelerators(t)) {
			continue
		}
		for _, w := range rows {
			if queuedWork(w) && requestCouldUseTarget(w, t) {
				return true
			}
		}
	}
	return false
}

// The node's median idle gap adapts probes to its measured job cadence.
func measuredProbeGap(rows []*domain.Workload, node string, targets map[string]string) (time.Duration, time.Time) {
	jobs := []*domain.Workload{}
	var latest time.Time
	for _, w := range rows {
		target := w.Decision.TargetID
		if w.Plan != nil {
			target = w.Plan.TargetID
		}
		belongs := targets[target] == node
		if w.Plan != nil {
			if index, err := strconv.Atoi(strings.TrimPrefix(w.Plan.AcceleratorID, node+"-gpu")); err == nil && index >= 0 && strings.HasPrefix(w.Plan.AcceleratorID, node+"-gpu") {
				belongs = true
			}
		}
		if !belongs {
			continue
		}
		if w.UpdatedAt.After(latest) {
			latest = w.UpdatedAt
		}
		if w.StartedAt != nil && w.FinishedAt != nil {
			jobs = append(jobs, w)
		}
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].StartedAt.Before(*jobs[j].StartedAt) })
	gaps := []time.Duration{}
	var end time.Time
	for _, w := range jobs {
		if !end.IsZero() && w.StartedAt.After(end) {
			gaps = append(gaps, w.StartedAt.Sub(end))
		}
		if w.FinishedAt.After(end) {
			end = *w.FinishedAt
		}
	}
	if len(gaps) < 20 {
		return 60 * time.Second, latest
	}
	sort.Slice(gaps, func(i, j int) bool { return gaps[i] < gaps[j] })
	return gaps[len(gaps)/2], latest
}
func (m *Manager) probePass(ctx context.Context) {
	if !m.probes.enabled.Load() {
		return
	}
	m.probes.mu.Lock()
	due := !time.Now().Before(m.probes.next)
	if due {
		m.probes.next = time.Now().Add(5 * time.Second)
	}
	m.probes.mu.Unlock()
	if !due || !m.probes.busy.CompareAndSwap(false, true) {
		return
	}
	go func() { defer m.probes.busy.Store(false); m.selectAndRunProbe(ctx) }()
}
func (m *Manager) selectAndRunProbe(ctx context.Context) {
	rows, err := m.store.ListRecentWorkloads(ctx, time.Now().Add(-7*24*time.Hour))
	if err != nil {
		return
	}
	queued, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return
	}
	all := append(rows, queued...)
	targets := m.Targets()
	targetNodes := map[string]string{}
	for _, t := range targets {
		targetNodes[t.ID] = t.NodeID
	}
	records, err := m.ListInstances(ctx)
	if err != nil {
		return
	}
	// A stopped controller adopts probe cleanup before exploring another candidate.
	for _, v := range records {
		if v.Spec.Probe && v.State != "stopped" && v.State != "failed" {
			_ = m.stopProbe(ctx, v, "controller reconciled probe")
			return
		}
	}
	candidates := []ProbeCandidate{}
	seen := map[string]bool{}
	for _, t := range probeInventory(targets) {
		if t.Cloud || t.Adapter != "llamacpp" || t.NodeID == "" {
			continue
		}
		if _, held := m.calibrationHolds.Load(t.NodeID); held {
			continue
		}
		cards := targetAccelerators(t)
		if len(cards) == 0 || m.instanceCardsBusy(domain.InstanceSpec{Cards: cards}) || m.queuedForCards(all, cards) {
			continue
		}
		blocked := false
		for _, v := range records {
			if !v.Spec.Probe && v.State != "stopped" && v.State != "failed" && cardsOverlap(v.Spec.Cards, cards) {
				blocked = true
			}
		}
		if blocked {
			continue
		}
		gap, last := measuredProbeGap(rows, t.NodeID, targetNodes)
		if last.IsZero() {
			last = m.startedAt
		}
		if time.Since(last) < gap {
			continue
		}
		for _, model := range t.Models {
			if model == "*" {
				continue
			}
			demand := 0
			for _, w := range rows {
				if workloadModel(w) == model {
					demand++
				}
			}
			for _, mtp := range []bool{false, true} {
				key := t.NodeID + "|" + model + "|" + capability.CardKey(cards) + fmt.Sprint(mtp)
				if seen[key] {
					continue
				}
				seen[key] = true
				spec := domain.InstanceSpec{NodeID: t.NodeID, ModelID: model, Cards: cards, Context: 1, Slots: 1, MTP: mtp, Probe: true}
				// Resolve trained context from the model, never from a router's current pool.
				resolveCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
				resolved, err := m.ResolveInstance(resolveCtx, spec, "probe-resolve:"+key+fmt.Sprint(time.Now().UnixNano()))
				cancel()
				if err != nil || resolved.TrainedContext <= 0 {
					continue
				}
				resolved.Spec.Context = resolved.TrainedContext
				resolved.Spec.MaxRequestTokens = resolved.Spec.Context
				backing, ok := m.store.(store.CapabilityStore)
				if !ok {
					return
				}
				observations := []capability.LoadObservation{}
				err = store.WalkCapability(ctx, backing, store.CapabilityQuery{Identity: resolved.Identity.Key(), CardSet: capability.CardKey(cards), Kind: "load"}, func(r capability.Record) {
					if r.Load != nil {
						observations = append(observations, *r.Load)
					}
				})
				if err != nil {
					return
				}
				resolved.Spec = stableProbeSplit(resolved.Spec, observations)
				for _, slots := range []int{1, 2, 4, 8} {
					candidate := resolved.Spec
					candidate.Slots = slots
					if slots > candidate.Context {
						continue
					}
					c := candidate.CapabilityConfig()
					fit := capability.Fit(observations, resolved.Identity, cards, c)
					max := fit.MaxContext(slots, c, resolved.FreeMiB, 0)
					if max > 0 && max < candidate.Context {
						candidate.Context = max
					}
					for _, o := range observations {
						if o.Config.FlagKey() == c.FlagKey() && o.Outcome == "failed" && o.OOM && o.Config.Slots <= slots && o.Config.Context <= candidate.Context {
							candidate.Context = o.Config.Context / 2
						}
					}
					if candidate.Context < slots {
						continue
					}
					for _, contextSize := range []int{candidate.Context, candidate.Context / 2} {
						if contextSize < slots {
							continue
						}
						candidate.Context = contextSize
						candidate.MaxRequestTokens = contextSize
						c = candidate.CapabilityConfig()
						prediction := fit.Fits(c, resolved.FreeMiB, 0)
						if prediction.Known && (!prediction.Fits || prediction.Confidence >= .75) {
							continue
						}
						measured := false
						for _, o := range observations {
							if o.Config.FlagKey() == c.FlagKey() && o.Config.Context == c.Context && o.Config.Slots == c.Slots && (o.Outcome == "loaded" || o.OOM) {
								measured = true
							}
						}
						if measured {
							continue
						}
						candidates = append(candidates, ProbeCandidate{Spec: candidate, Prediction: prediction, Demand: demand, IdleFor: time.Since(last)})
					}
				}
			}
		}
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if a.Demand != b.Demand {
			return a.Demand > b.Demand
		}
		if a.Spec.Context != b.Spec.Context {
			return a.Spec.Context > b.Spec.Context
		}
		if a.Prediction.Known != b.Prediction.Known {
			return !a.Prediction.Known
		}
		return a.Spec.Hash() < b.Spec.Hash()
	})
	m.probes.mu.Lock()
	m.probes.candidates = candidates
	m.probes.mu.Unlock()
	if len(candidates) > 0 {
		m.runProbe(ctx, candidates[0].Spec)
	}
}
func (m *Manager) runProbe(ctx context.Context, spec domain.InstanceSpec) {
	opCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	backing, err := m.instanceStore()
	if err != nil {
		return
	}
	// Admission sees the durable probe before a start can cross the node boundary.
	m.residencyAdmissionMu.Lock()
	rows, err := m.store.ListControllerWorkloads(opCtx)
	if err != nil || m.queuedForCards(rows, spec.Cards) || m.instanceCardsBusy(spec) {
		m.residencyAdmissionMu.Unlock()
		return
	}
	v, err := backing.CreateInstance(opCtx, spec)
	if err == nil {
		m.probes.mu.Lock()
		if m.probes.active == nil {
			m.probes.active = map[string]context.CancelFunc{}
		}
		m.probes.active[v.ID] = cancel
		m.probes.mu.Unlock()
	}
	m.residencyAdmissionMu.Unlock()
	if err != nil {
		return
	}
	defer func() {
		cleanupCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer done()
		_ = m.stopProbe(cleanupCtx, v, "probe completed")
		m.probes.mu.Lock()
		delete(m.probes.active, v.ID)
		m.probes.mu.Unlock()
	}()
	leases, err := m.claimProbeCards(opCtx, v)
	if err != nil {
		return
	}
	for _, lease := range leases {
		go func(l *domain.AcceleratorLease) {
			tick := time.NewTicker(m.leaseTTL / 3)
			defer tick.Stop()
			for {
				select {
				case <-opCtx.Done():
					return
				case <-tick.C:
					if err := m.store.RenewAcceleratorLease(opCtx, l.AcceleratorID, l.WorkloadID, l.FencingToken, m.leaseTTL); err != nil {
						cancel()
						return
					}
				}
			}
		}(lease)
	}
	if err = m.unloadInstanceCards(opCtx, v, leases); err != nil {
		return
	}
	latest, err := backing.GetInstance(opCtx, v.ID)
	if err != nil || latest.DesiredState == "stopped" {
		return
	}
	result, err := m.instanceCommand(opCtx, v.NodeID, "start_instance", map[string]any{"spec": v.Spec, "instance_id": v.ID, "generation": v.Generation}, "instance-start:"+v.ID)
	if err != nil {
		_ = m.updateInstance(context.WithoutCancel(ctx), v.ID, func(v *domain.ModelInstance) { v.LastError = err.Error() })
		return
	}
	var report domain.InstanceReport
	if instanceDecode(result, &report) == nil {
		_ = m.ObserveInstances(opCtx, v.NodeID, []domain.InstanceReport{report})
	}
	timer := time.NewTimer(10 * time.Minute)
	defer timer.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-opCtx.Done():
			return
		case <-timer.C:
			return
		case <-tick.C:
			current, err := backing.GetInstance(opCtx, v.ID)
			if err != nil {
				return
			}
			if current.State == "ready" || current.State == "failed" || current.State == "stopped" {
				m.probes.mu.Lock()
				m.probes.results = append(m.probes.results, ProbeResult{ID: current.ID, Spec: current.Spec, State: current.State, Error: current.LastError, At: time.Now().UTC()})
				if len(m.probes.results) > 50 {
					m.probes.results = m.probes.results[len(m.probes.results)-50:]
				}
				m.probes.mu.Unlock()
				return
			}
			queued, err := m.store.ListControllerWorkloads(opCtx)
			if err != nil || m.queuedForCards(queued, spec.Cards) {
				return
			}
		}
	}
}
func (m *Manager) stopProbe(ctx context.Context, v *domain.ModelInstance, reason string) error {
	if err := m.updateInstance(ctx, v.ID, func(v *domain.ModelInstance) {
		v.DesiredState = "stopped"
		if v.State != "stopped" {
			v.State = "stopping"
		}
	}); err != nil {
		return err
	}
	m.probes.mu.Lock()
	cancel := m.probes.active[v.ID]
	m.probes.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	_, err := m.instanceCommand(ctx, v.NodeID, "stop_instance", map[string]any{"instance_id": v.ID, "spec": v.Spec, "generation": v.Generation}, "instance-stop:"+v.ID)
	if err != nil {
		return err
	}
	if err := m.releaseProbeCards(ctx, v.ID); err != nil {
		return err
	}
	return m.updateInstance(ctx, v.ID, func(v *domain.ModelInstance) { v.State = "stopped" })
}
func (m *Manager) preemptProbes(ctx context.Context, w *domain.Workload) error {
	// Admission runs this for every queued job on every pass: without a live
	// probe it must not touch the store.
	if m.probes.recovered.Load() {
		m.probes.mu.Lock()
		live := len(m.probes.active)
		m.probes.mu.Unlock()
		if live == 0 {
			return nil
		}
	}
	records, err := m.ListInstances(ctx)
	if err != nil {
		return nil
	}
	defer func() {
		for _, v := range records {
			if v.Spec.Probe && v.State != "stopped" && v.State != "failed" {
				return
			}
		}
		m.probes.recovered.Store(true)
	}()
	targets := m.Targets()
	for _, v := range records {
		if !v.Spec.Probe || v.State == "stopped" || v.State == "failed" {
			continue
		}
		wanted := w.Request.Adapter == "llamacpp" && (workloadModel(w) == "" || workloadModel(w) == v.Spec.ModelID)
		for _, t := range targets {
			if cardsOverlap(v.Spec.Cards, targetAccelerators(t)) && requestCouldUseTarget(w, t) {
				wanted = true
			}
		}
		if wanted {
			if err = m.stopProbe(ctx, v, "admission preempted probe"); err != nil {
				return err
			}
		}
	}
	return nil
}

// Small nodes explore every subset; larger inventories keep the search bounded.
func probeCardSets(cards []string) [][]string {
	cards = append([]string(nil), cards...)
	sort.Strings(cards)
	if len(cards) == 0 {
		return nil
	}
	out := [][]string{append([]string(nil), cards...)}
	if len(cards) <= 8 {
		for mask := 1; mask < (1<<len(cards))-1; mask++ {
			set := []string{}
			for i, c := range cards {
				if mask&(1<<i) != 0 {
					set = append(set, c)
				}
			}
			out = append(out, set)
		}
		return out
	}
	for _, c := range cards {
		out = append(out, []string{c})
	}
	for i := 0; i < len(cards) && len(out) < len(cards)+257; i++ {
		for j := i + 1; j < len(cards) && len(out) < len(cards)+257; j++ {
			out = append(out, []string{cards[i], cards[j]})
		}
	}
	return out
}
func probeInventory(targets []Target) []Target {
	out := append([]Target(nil), targets...)
	type inventory struct{ cards, models map[string]bool }
	nodes := map[string]*inventory{}
	for _, t := range targets {
		if t.Adapter != "llamacpp" || t.Cloud || t.NodeID == "" {
			continue
		}
		n := nodes[t.NodeID]
		if n == nil {
			n = &inventory{cards: map[string]bool{}, models: map[string]bool{}}
			nodes[t.NodeID] = n
		}
		for _, c := range targetAccelerators(t) {
			n.cards[c] = true
		}
		for _, model := range t.Models {
			if model != "*" {
				n.models[model] = true
			}
		}
	}
	for node, n := range nodes {
		cards, models := []string{}, []string{}
		for c := range n.cards {
			cards = append(cards, c)
		}
		for model := range n.models {
			models = append(models, model)
		}
		sort.Strings(models)
		for _, set := range probeCardSets(cards) {
			out = append(out, Target{NodeID: node, Adapter: "llamacpp", AcceleratorID: set[0], CompanionAcceleratorIDs: set[1:], Models: models})
		}
	}
	return out
}

func (m *Manager) claimProbeCards(ctx context.Context, v *domain.ModelInstance) ([]*domain.AcceleratorLease, error) {
	m.probes.mu.Lock()
	defer m.probes.mu.Unlock()
	if m.probes.leases == nil {
		m.probes.leases = map[string][]*domain.AcceleratorLease{}
	}
	for _, card := range v.Spec.Cards {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		lease, ok, err := m.store.AcquireAcceleratorLease(ctx, card, "probe:"+v.ID, m.leaseTTL)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("probe card %s is busy", card)
		}
		m.probes.leases[v.ID] = append(m.probes.leases[v.ID], lease)
	}
	return append([]*domain.AcceleratorLease(nil), m.probes.leases[v.ID]...), nil
}
func (m *Manager) releaseProbeCards(ctx context.Context, id string) error {
	m.probes.mu.Lock()
	defer m.probes.mu.Unlock()
	backing, err := m.instanceStore()
	if err != nil {
		return err
	}
	v, err := backing.GetInstance(ctx, id)
	if err != nil {
		return err
	}
	if err = m.releaseOwnedInstanceLeases(ctx, v.Spec, "probe:"+id); err != nil {
		return err
	}
	delete(m.probes.leases, id)
	return nil
}

// Keep a measured split fixed while varying context and slots; telemetry noise
// must not turn each probe into a different capability family.
func stableProbeSplit(spec domain.InstanceSpec, observations []capability.LoadObservation) domain.InstanceSpec {
	for i := len(observations) - 1; i >= 0; i-- {
		o := observations[i]
		if o.Source != "instance" || o.Model != spec.ModelID || o.NodeID != spec.NodeID {
			continue
		}
		split := []float64{}
		valid := true
		for _, value := range strings.Split(o.Config.TensorSplit, ",") {
			v, err := strconv.ParseFloat(value, 64)
			if err != nil {
				valid = false
				break
			}
			split = append(split, v)
		}
		candidate := spec
		candidate.TensorSplit = split
		if !valid || candidate.Validate(true) != nil || candidate.CapabilityConfig().FlagKey() != o.Config.FlagKey() {
			continue
		}
		return candidate
	}
	return spec
}
