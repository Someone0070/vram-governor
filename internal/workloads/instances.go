package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type instanceControlState struct {
	epoch    uint64
	workers  sync.Map
	once     sync.Once
	cards    map[string]string // guarded by Manager.mu
	draining map[string]bool   // guarded by Manager.mu
}
type InstanceFitError struct{ Prediction capability.Prediction }

func (e *InstanceFitError) Error() string { return "instance is predicted not to fit" }
func (m *Manager) instanceStore() (store.InstanceStore, error) {
	s, ok := m.store.(store.InstanceStore)
	if !ok {
		return nil, fmt.Errorf("instance store unavailable")
	}
	return s, nil
}
func (m *Manager) instanceCommand(ctx context.Context, node, command string, args map[string]any, key string) (map[string]any, error) {
	m.mu.RLock()
	control := m.nodeControl
	m.mu.RUnlock()
	if control == nil {
		return nil, fmt.Errorf("node control unavailable")
	}
	// Send the args as plain JSON values: a struct inside them marshals with
	// different field order than the same args read back from PostgreSQL,
	// and the command replay check then refuses its own command.
	var plain map[string]any
	if err := instanceDecode(args, &plain); err != nil {
		return nil, err
	}
	return control(ctx, node, command, plain, key)
}
func instanceDecode(v any, out any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}
func (m *Manager) ResolveInstance(ctx context.Context, s domain.InstanceSpec, key string) (domain.ResolvedInstance, error) {
	var out domain.ResolvedInstance
	if err := s.Validate(false); err != nil {
		return out, err
	}
	s, freed, err := m.freedInstanceParameters(ctx, s)
	if err != nil {
		return out, err
	}
	result, err := m.instanceCommand(ctx, s.NodeID, "resolve_instance", map[string]any{"spec": s}, key)
	if err != nil {
		return out, err
	}
	if err = instanceDecode(result, &out); err != nil {
		return out, err
	}
	if len(freed) > 0 {
		out.FreeMiB = freed
	}
	if err = out.Spec.Validate(true); err != nil {
		return out, err
	}
	if out.Spec.NodeID != s.NodeID || out.Spec.ModelID != s.ModelID || !slices.Equal(out.Spec.Cards, s.Cards) || out.Spec.Context != s.Context || out.Spec.Slots != s.Slots || out.Spec.MTP != s.MTP || out.Identity.GGUF.Path != out.Spec.ModelPath || out.Identity.GGUF.Size <= 0 {
		return out, fmt.Errorf("resolved instance identity mismatch")
	}
	// Select only a measured fit. Existing routers/instances are never restarted.
	if backing, ok := m.store.(store.CapabilityStore); ok {
		var rows []capability.LoadObservation
		err := store.WalkCapability(ctx, backing, store.CapabilityQuery{Identity: out.Identity.Key(), CardSet: capability.CardKey(out.Spec.Cards), Kind: "load"}, func(r capability.Record) {
			if r.Load != nil {
				rows = append(rows, *r.Load)
			}
		})
		if err != nil {
			return out, err
		}
		choice := capability.ChoosePrefixReuse(rows, out.Identity, out.Spec.Cards, out.Spec.CapabilityConfig(), out.FreeMiB)
		if _, explicit := s.ExtraArgs["swa-full"]; !explicit && choice.SWAFull {
			args := map[string]string{}
			for k, v := range out.Spec.ExtraArgs {
				args[k] = v
			}
			args["swa-full"] = "true"
			out.Spec.ExtraArgs = args
		}
	}
	return out, nil
}
func (m *Manager) PredictInstance(ctx context.Context, r domain.ResolvedInstance) (capability.Prediction, error) {
	s, ok := m.store.(store.CapabilityStore)
	if !ok {
		return capability.Prediction{}, fmt.Errorf("capability store unavailable")
	}
	var rows []capability.LoadObservation
	err := store.WalkCapability(ctx, s, store.CapabilityQuery{Identity: r.Identity.Key(), CardSet: capability.CardKey(r.Spec.Cards), Kind: "load"}, func(r capability.Record) {
		if r.Load != nil {
			rows = append(rows, *r.Load)
		}
	})
	c := r.Spec.CapabilityConfig()
	return capability.Fit(rows, r.Identity, r.Spec.Cards, c).Fits(c, r.FreeMiB, 0), err
}
func (m *Manager) CreateInstance(ctx context.Context, r domain.ResolvedInstance, force bool) (*domain.ModelInstance, error) {
	p, err := m.PredictInstance(ctx, r)
	if err != nil {
		return nil, err
	}
	if p.Known && !p.Fits && !force {
		return nil, &InstanceFitError{p}
	}
	backing, err := m.instanceStore()
	if err != nil {
		return nil, err
	}
	// The admission fence covers creation and publication of the card hold.
	m.residencyAdmissionMu.Lock()
	defer m.residencyAdmissionMu.Unlock()
	existing, err := backing.ListInstances(ctx)
	if err != nil {
		return nil, err
	}
	for _, v := range existing {
		if v.State == "stopped" || v.State == "failed" {
			continue
		}
		for _, c := range v.Spec.Cards {
			if containsString(r.Spec.Cards, c) {
				return nil, fmt.Errorf("card %s belongs to instance %s", c, v.ID)
			}
		}
	}
	v, err := backing.CreateInstance(ctx, r.Spec)
	if err != nil {
		return nil, err
	}
	m.setInstanceHolds(existingWithInstance(existing, v))
	m.signal()
	return v, nil
}
func existingWithInstance(rows []*domain.ModelInstance, v *domain.ModelInstance) []*domain.ModelInstance {
	return append(rows, v)
}
func (m *Manager) setInstanceHolds(rows []*domain.ModelInstance) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cards := map[string]string{}
	draining := map[string]bool{}
	for _, v := range rows {
		if v.State == "stopped" || v.State == "failed" || v.Spec.Probe {
			continue
		}
		owner := v.TargetID
		if v.State != "ready" || v.DesiredState == "stopped" {
			draining[owner] = true
		}
		for _, c := range v.Spec.Cards {
			cards[c] = owner
		}
	}
	m.instances.epoch++
	m.instances.cards = cards
	m.instances.draining = draining
}
func (m *Manager) instanceTargetBlockerLocked(t Target) string {
	if m.instances.draining[t.ID] {
		return "instance is draining or starting"
	}
	for _, card := range targetAccelerators(t) {
		if owner := m.instances.cards[card]; owner != "" && owner != t.ID {
			return "accelerator is owned by instance " + owner
		}
	}
	return ""
}
func (m *Manager) ListInstances(ctx context.Context) ([]*domain.ModelInstance, error) {
	s, err := m.instanceStore()
	if err != nil {
		return nil, err
	}
	return s.ListInstances(ctx)
}
func (m *Manager) StopInstance(ctx context.Context, id string) (*domain.ModelInstance, error) {
	s, err := m.instanceStore()
	if err != nil {
		return nil, err
	}
	m.residencyAdmissionMu.Lock()
	defer m.residencyAdmissionMu.Unlock()
	v, err := s.GetInstance(ctx, id)
	if err != nil {
		return nil, err
	}
	if v.State == "stopped" {
		return v, nil
	}
	v.DesiredState = "stopped"
	v.State = "draining"
	if err = s.UpdateInstance(ctx, v, v.Revision); err != nil {
		return nil, err
	}
	rows, err := s.ListInstances(ctx)
	if err != nil {
		return nil, err
	}
	m.setInstanceHolds(rows)
	m.signal()
	return v, nil
}
func (m *Manager) ConfigureInstances(ctx context.Context, probes bool) {
	m.probes.enabled.Store(probes)
	m.instances.once.Do(func() {
		// Restore holds before the first target advertisement can admit work.
		if rows, err := m.ListInstances(ctx); err == nil {
			m.residencyAdmissionMu.Lock()
			m.setInstanceHolds(rows)
			m.residencyAdmissionMu.Unlock()
		}
		go func() {
			ticker := time.NewTicker(250 * time.Millisecond)
			defer ticker.Stop()
			for {
				m.instancePass(ctx)
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	})
}
func (m *Manager) instancePass(ctx context.Context) {
	rows, err := m.refreshInstanceHolds(ctx)
	if err != nil {
		return
	}
	for _, v := range rows {
		if v.Spec.Probe {
			if v.State != "stopped" && v.State != "failed" {
				m.probes.mu.Lock()
				active := m.probes.active[v.ID] != nil
				m.probes.mu.Unlock()
				if !active || !m.probes.enabled.Load() {
					if _, loaded := m.instances.workers.LoadOrStore(v.ID, true); !loaded {
						id := v.ID
						go func() {
							defer m.instances.workers.Delete(id)
							cleanupCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
							defer cancel()
							_ = m.stopProbe(cleanupCtx, v, "probe recovery")
						}()
					}
				}
			}
			continue
		}
		if v.State != "draining_cards" && v.State != "draining" && v.State != "stopping" && v.State != "starting" {
			continue
		}
		if _, loaded := m.instances.workers.LoadOrStore(v.ID, true); loaded {
			continue
		}
		id := v.ID
		go func() {
			defer m.instances.workers.Delete(id)
			opCtx, cancel := context.WithTimeout(ctx, 10*time.Minute)
			defer cancel()
			if err := m.advanceInstance(opCtx, id); err != nil && ctx.Err() == nil {
				_ = m.updateInstance(context.WithoutCancel(opCtx), id, func(v *domain.ModelInstance) { v.LastError = err.Error() })
				m.log.Warn("instance transition pending", "instance", id, "error", err)
			}
		}()
	}
	m.probePass(ctx)
}
func (m *Manager) instanceCardsBusy(s domain.InstanceSpec) bool {
	targets := m.Targets()
	m.mu.RLock()
	for _, t := range m.retiredTargets {
		targets = append(targets, t)
	}
	m.mu.RUnlock()
	m.placementMu.Lock()
	defer m.placementMu.Unlock()
	for _, t := range targets {
		if !cardsOverlap(s.Cards, targetAccelerators(t)) {
			continue
		}
		if m.targetActive[t.ID] > 0 {
			return true
		}
		for _, p := range m.activePlacements {
			if p.targetID == t.ID {
				return true
			}
		}
	}
	return false
}
func cardsOverlap(a, b []string) bool {
	for _, x := range a {
		if containsString(b, x) {
			return true
		}
	}
	return false
}
func (m *Manager) updateInstance(ctx context.Context, id string, mutate func(*domain.ModelInstance)) error {
	s, err := m.instanceStore()
	if err != nil {
		return err
	}
	for i := 0; i < 8; i++ {
		v, err := s.GetInstance(ctx, id)
		if err != nil {
			return err
		}
		rev := v.Revision
		mutate(v)
		if err = s.UpdateInstance(ctx, v, rev); err == nil {
			return nil
		}
	}
	return fmt.Errorf("instance changed during update")
}
func (m *Manager) advanceInstance(ctx context.Context, id string) error {
	backing, err := m.instanceStore()
	if err != nil {
		return err
	}
	v, err := backing.GetInstance(ctx, id)
	if err != nil {
		return err
	}
	if v.DesiredState == "stopped" {
		if m.instanceCardsBusy(v.Spec) {
			return nil
		}
		if err = m.updateInstance(ctx, id, func(v *domain.ModelInstance) { v.State = "stopping" }); err != nil {
			return err
		}
		_, err = m.instanceCommand(ctx, v.NodeID, "stop_instance", map[string]any{"instance_id": v.ID, "spec": v.Spec, "generation": v.Generation}, "instance-stop:"+v.ID)
		if err != nil {
			return err
		}
		return m.updateInstance(ctx, id, func(v *domain.ModelInstance) { v.State = "stopped" })
	}
	if v.State == "starting" {
		if time.Since(v.UpdatedAt) < 2*time.Second {
			return nil
		}
		result, err := m.instanceCommand(ctx, v.NodeID, "query_instances", map[string]any{"instance_id": v.ID}, fmt.Sprintf("instance-query:%s:%d", id, time.Now().UnixNano()))
		if err != nil {
			return err
		}
		var payload struct {
			Instances []domain.InstanceReport `json:"instances"`
		}
		if err = instanceDecode(result, &payload); err != nil {
			return err
		}
		found := false
		for _, report := range payload.Instances {
			found = found || report.ID == v.ID
		}
		if !found {
			return fmt.Errorf("query_instances: node %s has no instance %s after start_instance; gateway route is unregistered", v.NodeID, v.ID)
		}
		return m.ObserveInstances(ctx, v.NodeID, payload.Instances)
	}
	if m.instanceCardsBusy(v.Spec) {
		return nil
	}
	// Durable leases exclude other placement authorities while routers unload.
	var leases []*domain.AcceleratorLease
	defer func() {
		for _, l := range leases {
			_ = m.store.ReleaseAcceleratorLease(context.WithoutCancel(ctx), l.AcceleratorID, l.WorkloadID, l.FencingToken)
		}
	}()
	for _, card := range v.Spec.Cards {
		l, ok, err := m.store.AcquireAcceleratorLease(ctx, card, "instance-start:"+id, m.leaseTTL)
		if err != nil {
			return err
		}
		if !ok {
			holder, e := m.store.GetAcceleratorLease(ctx, card)
			if e != nil {
				return e
			}
			reason := fmt.Sprintf("start_instance not issued: card %s lease is held", card)
			if holder != nil {
				reason += fmt.Sprintf(" by %s until %s", holder.WorkloadID, holder.ExpiresAt)
			}
			return m.updateInstance(ctx, id, func(v *domain.ModelInstance) { v.LastError = reason })
		}
		leases = append(leases, l)
	}
	leaseCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, l := range leases {
		go func(l *domain.AcceleratorLease) {
			ticker := time.NewTicker(m.leaseTTL / 3)
			defer ticker.Stop()
			for {
				select {
				case <-leaseCtx.Done():
					return
				case <-ticker.C:
					if err := m.store.RenewAcceleratorLease(leaseCtx, l.AcceleratorID, l.WorkloadID, l.FencingToken, m.leaseTTL); err != nil {
						cancel()
						return
					}
				}
			}
		}(l)
	}
	if err = m.unloadInstanceCards(leaseCtx, v, leases); err != nil {
		return err
	}
	latest, err := backing.GetInstance(ctx, id)
	if err != nil {
		return err
	}
	if latest.DesiredState == "stopped" {
		return nil
	}
	if err = m.updateInstance(ctx, id, func(v *domain.ModelInstance) {
		if v.DesiredState != "stopped" {
			v.State = "starting"
		}
	}); err != nil {
		return err
	}
	result, err := m.instanceCommand(leaseCtx, v.NodeID, "start_instance", map[string]any{"spec": v.Spec, "instance_id": v.ID, "generation": v.Generation}, "instance-start:"+v.ID)
	if err != nil {
		// Definite node failures release only this instance's cards.
		if isDefiniteNodeCommandError(err) {
			_ = m.updateInstance(ctx, id, func(v *domain.ModelInstance) { v.State = "failed"; v.LastError = err.Error() })
		}
		return err
	}
	var report domain.InstanceReport
	if err = instanceDecode(result, &report); err != nil {
		return err
	}
	return m.ObserveInstances(ctx, v.NodeID, []domain.InstanceReport{report})
}
func isDefiniteNodeCommandError(err error) bool { return errors.Is(err, ErrNodeCommandFailed) }
func (m *Manager) unloadInstanceCards(ctx context.Context, v *domain.ModelInstance, leases []*domain.AcceleratorLease) error {
	for _, t := range m.Targets() {
		if t.NodeID != v.NodeID || !cardsOverlap(v.Spec.Cards, targetAccelerators(t)) || t.ID == v.TargetID {
			continue
		}
		if runtimeClass(t.Adapter) != "" && m.runtimePaused(t.ID) {
			continue
		}
		if len(t.ResidentModels) == 0 {
			continue
		}
		lifecycle, ok := m.adapterLifecycle(t.Adapter)
		if !ok {
			m.mu.RLock()
			lifecycle = m.controllerResidency
			m.mu.RUnlock()
		}
		if lifecycle == nil {
			return fmt.Errorf("target %s cannot unload models", t.ID)
		}
		var lease *domain.AcceleratorLease
		for _, l := range leases {
			if l.AcceleratorID == t.AcceleratorID {
				lease = l
			}
		}
		if lease == nil {
			for _, l := range leases {
				if containsString(targetAccelerators(t), l.AcceleratorID) {
					lease = l
					break
				}
			}
		}
		for _, model := range t.ResidentModels {
			if _, err := m.transitionModel(ctx, lifecycle, t, model, domain.ResidencyColdDisk, "instance card allocation", "controller", "", "instance-unload:"+v.ID+":"+t.ID+":"+model, lease); err != nil {
				return err
			}
		}
	}
	return nil
}
func (m *Manager) ObserveInstances(ctx context.Context, node string, reports []domain.InstanceReport) error {
	backing, err := m.instanceStore()
	if err != nil {
		return err
	}
	for _, r := range reports {
		v, err := backing.GetInstance(ctx, r.ID)
		if err != nil {
			continue
		}
		if v.NodeID != node || r.Spec.Hash() != v.Spec.Hash() || r.Generation != v.Generation || r.ID != r.Spec.InstanceID(r.Generation) {
			return fmt.Errorf("reported instance does not match durable spec")
		}
		switch r.State {
		case "starting", "ready", "stopping", "stopped", "failed":
		default:
			return fmt.Errorf("invalid instance state")
		}
		report := r
		if r.Revision < v.AgentRevision {
			continue
		}
		if err = m.updateInstance(ctx, r.ID, func(v *domain.ModelInstance) {
			if report.Revision < v.AgentRevision {
				return
			}
			v.AgentRevision = report.Revision
			if v.DesiredState != "stopped" || report.State == "stopped" || report.State == "failed" {
				v.State = report.State
			}
			v.Port = report.Port
			v.MemoryMiB = report.MemoryMiB
			v.LastError = report.LastError
		}); err != nil {
			return err
		}
		if r.State == "ready" || r.State == "failed" || r.State == "stopped" {
			if err = m.releaseOwnedInstanceLeases(ctx, r.Spec, "instance-start:"+r.ID); err != nil {
				return err
			}
		}
	}
	_, err = m.refreshInstanceHolds(ctx)
	if err != nil {
		return err
	}
	m.signal()
	return nil
}

func (m *Manager) refreshInstanceHolds(ctx context.Context) ([]*domain.ModelInstance, error) {
	m.mu.RLock()
	epoch := m.instances.epoch
	m.mu.RUnlock()
	rows, err := m.ListInstances(ctx)
	if err != nil {
		return nil, err
	}
	m.residencyAdmissionMu.Lock()
	defer m.residencyAdmissionMu.Unlock()
	m.mu.RLock()
	current := m.instances.epoch
	m.mu.RUnlock()
	if epoch == current {
		if err := m.releaseIdleContestedInstancesLocked(ctx, rows); err != nil {
			return nil, err
		}
		m.setInstanceHolds(rows)
	}
	return rows, nil
}

func (m *Manager) releaseOwnedInstanceLeases(ctx context.Context, spec domain.InstanceSpec, owner string) error {
	for _, card := range spec.Cards {
		lease, err := m.store.GetAcceleratorLease(ctx, card)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if lease != nil && lease.WorkloadID == owner {
			if err := m.store.ReleaseAcceleratorLease(ctx, card, owner, lease.FencingToken); err != nil {
				return err
			}
		}
	}
	return nil
}

// Admission owns this rule, independently of planner mode and health. The
// admission fence remains held from fresh demand through the durable drain CAS.
// Card holds remain until the node confirms stop; running work is never evicted.
func (m *Manager) releaseIdleContestedInstancesLocked(ctx context.Context, instances []*domain.ModelInstance) error {
	work, facts, err := m.controllerFacts(ctx)
	if err != nil {
		return err
	}
	targets := m.Targets()
	demand := map[string]bool{}
	for _, w := range work {
		if w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting || w.Status == domain.WorkloadRunning {
			demand[facts[w.Request.ID].Model] = true
		}
	}
	backing, err := m.instanceStore()
	if err != nil {
		return err
	}
	for _, v := range instances {
		if v.Spec.Probe || v.State == "stopped" || v.State == "failed" || v.DesiredState == "stopped" || demand[v.Spec.ModelID] {
			continue
		}
		if m.instanceCardsBusy(v.Spec) {
			continue
		}
		wanted := false
		for _, w := range work {
			if w.CancellationOwner != "" || (w.Status != domain.WorkloadQueued && w.Status != domain.WorkloadWaiting) {
				continue
			}
			r := facts[w.Request.ID]
			if r.Model == "" || r.Model == v.Spec.ModelID {
				continue
			}
			for _, t := range targets {
				if !t.Enabled || t.Cloud || t.Quarantined || t.NodeID != v.NodeID || t.Adapter != w.Request.Adapter || !cardsOverlap(v.Spec.Cards, targetAccelerators(t)) {
					continue
				}
				if w.Request.PinnedTargetID != "" && w.Request.PinnedTargetID != t.ID {
					continue
				}
				if !containsString(t.Models, r.Model) && !containsString(t.Models, "*") && t.ModelPools[r.Model].PoolTokens <= 0 {
					continue
				}
				need := max(r.ContextTokens, int(r.PromptTokens)+r.MaxOutput)
				if pool, ok := modelPool(t, r.Model); ok {
					if pool.MaxRequestTokens > 0 && need > pool.MaxRequestTokens {
						continue
					}
					if pool.PoolTokens > 0 && need > pool.PoolTokens {
						continue
					}
				} else if t.ContextLimit > 0 && need > t.ContextLimit {
					continue
				}
				wanted = true
				break
			}
			if wanted {
				break
			}
		}
		if !wanted {
			continue
		}
		revision := v.Revision
		v.DesiredState = "stopped"
		v.State = "draining"
		if err := backing.UpdateInstance(ctx, v, revision); err != nil {
			return err
		}
		m.log.Info("release idle instance for queued model", "instance", v.ID, "model", v.Spec.ModelID)
		m.signal()
	}
	return nil
}
