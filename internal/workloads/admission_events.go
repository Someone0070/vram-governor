package workloads

import (
	"context"
	"fmt"
	"strings"
	"time"

	"vram-governor/internal/domain"
)

// residencyRecoveryBusyLocked is checked at both placement publication phases.
// Recovery owns only its physical GPUs, never the manager-wide operation fence.
func (m *Manager) residencyRecoveryBusyLocked(target Target) bool {
	for _, recovering := range m.residencyRecoveryTargets {
		if recovering.ID == target.ID || targetsShareAccelerator(recovering, target) {
			return true
		}
	}
	return false
}

func (m *Manager) beginTargetResidencyRecovery(target Target, readOnly ...bool) (func(), bool) {
	m.mu.RLock()
	targets := make(map[string]Target, len(m.targets)+len(m.retiredTargets))
	for id, active := range m.retiredTargets {
		targets[id] = active
	}
	for id, active := range m.targets {
		targets[id] = active
	}
	m.mu.RUnlock()
	m.placementMu.Lock()
	defer m.placementMu.Unlock()
	if m.residencyRecoveryBusyLocked(target) {
		return nil, false
	}
	for _, placement := range m.activePlacements {
		if len(readOnly) > 0 && readOnly[0] {
			continue
		}
		active := targets[placement.targetID]
		if placement.targetID == target.ID || hasExact(targetAccelerators(target), placement.acceleratorID) || targetsShareAccelerator(active, target) {
			return nil, false
		}
	}
	if m.residencyRecoveryTargets == nil {
		m.residencyRecoveryTargets = make(map[string]Target)
	}
	m.residencyRecoveryTargets[target.ID] = target
	return func() {
		m.placementMu.Lock()
		delete(m.residencyRecoveryTargets, target.ID)
		m.placementMu.Unlock()
		m.signal()
	}, true
}

// unresolvedResidencyBlocker keeps an uncertain mutation fenced between query
// attempts. A failed load is terminal and cannot fence another target or model.
func (m *Manager) unresolvedResidencyBlocker(ctx context.Context, target Target, servingModel ...string) string {
	m.mu.RLock()
	ids := make([]string, 0, len(m.recoveryTransitions))
	for id := range m.recoveryTransitions {
		ids = append(ids, id)
	}
	m.mu.RUnlock()
	for _, id := range ids {
		row, err := m.store.GetResidencyTransition(ctx, id)
		if err != nil {
			return "residency recovery observation unavailable"
		}
		if !recoverableResidencyTransition(row) {
			m.mu.Lock()
			delete(m.recoveryTransitions, id)
			m.mu.Unlock()
			continue
		}
		affected := m.targetByID(row.TargetID)
		if affected.ID == "" && m.routeRemovedFromLiveCard(row.TargetID, row.AcceleratorID) {
			// The route was removed from its node (its router no longer exists),
			// so its pending repair can never complete and holds no card. A removed
			// split route's leftover row fenced the Quadro forever (2026-11-14).
			continue
		}
		if affected.ID == "" {
			affected = Target{ID: row.TargetID, AcceleratorID: row.AcceleratorID}
		}
		if len(servingModel) > 0 && residentServing(target, servingModel[0]) {
			// A pending load for another model is not evidence that this resident
			// disappeared. Only an actual transition unloading this model fences it.
			if row.Model != servingModel[0] || row.ToTier == domain.ResidencyHotVRAM {
				continue
			}
		}
		if affected.ID == target.ID || targetsShareAccelerator(affected, target) {
			return fmt.Sprintf("accelerator residency transition %s awaits authoritative recovery", id)
		}
	}
	return ""
}

// targetRetryCoolingDown treats a local release as new evidence for admission.
// Provider rate limits remain authoritative for cloud routes; a local hint must
// not hide a newly free slot from a workload that was waiting for capacity.
func (m *Manager) targetRetryCoolingDown(w *domain.Workload, target Target) bool {
	if m.progressWorkloadSafe(w) {
		return false
	}
	retryAt := w.TargetRetryAfter[target.ID]
	if !retryAt.After(time.Now()) {
		return false
	}
	if !target.Cloud {
		m.placementMu.Lock()
		released := m.targetCapacityReleasedAt[target.ID]
		m.placementMu.Unlock()
		if !released.IsZero() && !released.Before(w.UpdatedAt) {
			delete(w.TargetRetryAfter, target.ID)
			return false
		}
	}
	return true
}

// residencyRecoveryRequestKey reuses the original command key, not the hashed
// adapter journal key. Hashing the journal key again strands its pending row.
func residencyRecoveryRequestKey(transition *domain.ResidencyTransition) string {
	if strings.HasPrefix(transition.Reason, "controller-adapter runtime=") {
		if marker := strings.LastIndex(transition.Reason, " request="); marker >= 0 {
			return transition.Reason[marker+len(" request="):]
		}
	}
	return transition.IdempotencyKey
}

// noteTargetCapacityReleasedLocked records real run/slot completion separately
// from speculative admission rollback, which must not erase retry backoff.
func (m *Manager) noteTargetCapacityReleasedLocked(targetID string) {
	if m.targetCapacityReleasedAt == nil {
		m.targetCapacityReleasedAt = make(map[string]time.Time)
	}
	m.targetCapacityReleasedAt[targetID] = time.Now().UTC()
}

// noteTargetCapacityAvailable also invalidates local retry hints when a fenced
// residency command has made capacity available without a run ending.
func (m *Manager) noteTargetCapacityAvailable(targetID string) {
	m.placementMu.Lock()
	m.noteTargetCapacityReleasedLocked(targetID)
	m.placementMu.Unlock()
	m.signal()
}

// routeRemovedFromLiveCard reports a route that is no longer registered while
// its card is: the node is up and advertises other routes on that accelerator,
// just not this one (or the route was retired in this process). Its leftover
// residency rows can never be repaired and must not fence the card.
func (m *Manager) routeRemovedFromLiveCard(targetID, acceleratorID string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if _, registered := m.targets[targetID]; registered {
		return false
	}
	if m.retiredTargets[targetID].ID != "" {
		return true
	}
	if acceleratorID == "" {
		return false
	}
	for _, target := range m.targets {
		for _, id := range targetAccelerators(target) {
			if id == acceleratorID {
				return true
			}
		}
	}
	return false
}
