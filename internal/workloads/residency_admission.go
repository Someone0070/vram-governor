package workloads

import (
	"context"
	"fmt"

	"vram-governor/internal/domain"
)

// This is a final dispatch guard, including planner and rollback callers which
// do not go through demand admission's foreign-target reclaim path. Reclaim
// must finish authoritatively before a load can cross the node boundary.
func (m *Manager) checkLoadCards(ctx context.Context, target Target, model string) error {
	if target.Cloud || target.AcceleratorID == "" {
		return nil
	}
	rows, err := m.store.ListModelResidencies(ctx)
	if err != nil {
		return err
	}
	targets := m.Targets()
	for _, t := range targets {
		if t.ID != target.ID && !targetsShareAccelerator(t, target) {
			continue
		}
		// Other runtimes (speech, ComfyUI) advertise models they may hold only
		// on CPU or lazily, and demand reclaim cannot evict them; their real
		// VRAM use is covered by measured free memory, as before this guard.
		if t.Adapter != target.Adapter {
			continue
		}
		models := append([]string(nil), t.ResidentModels...)
		for _, row := range rows {
			if row.TargetID == t.ID && row.ObservedTier == domain.ResidencyHotVRAM && !hasExact(models, row.Model) {
				models = append(models, row.Model)
			}
		}
		for _, resident := range models {
			if t.ID == target.ID && resident == model {
				continue
			}
			if t.ID == target.ID && multiResidentAdmissionConfigured(target) {
				if err := m.checkResidentCapacity(ctx, target, model); err != nil {
					return err
				}
				continue
			}
			return fmt.Errorf("load %s on %s requires reclaim of resident %s on %s first", model, target.ID, resident, t.ID)
		}
	}
	return nil
}

// Keep the verified RAM copy across GPU reclaim when that tier is supported.
// The node's warm manager remains responsible for measured memory admission.
func reclaimResidencyTier(target Target) domain.ResidencyTier {
	if targetWarmCapabilityAvailable(target) {
		return domain.ResidencyWarmRAM
	}
	return domain.ResidencyColdDisk
}

func residentServing(target Target, model string) bool {
	return model != "" && hasExact(target.ResidentModels, model)
}

// A node's legacy availability snapshot is card-scoped. Permit an existing
// resident only when every relevant advertised fence is accounted for by exact
// durable residency rows; unknown command/profile/warm fences remain blocking.
func (m *Manager) residentUnderResidencyFence(ctx context.Context, target Target, model string) bool {
	if !residentServing(target, model) {
		return false
	}
	nodeID := target.NodeID
	if nodeID == "" {
		nodeID = mustNodeID(target)
	}
	value, ok := m.commandBlocks.Load(nodeID)
	if !ok {
		return false
	}
	blocked := value.(nodeCommandBlocks)
	rows, err := m.store.ListRecoverableResidencyTransitions(ctx, "")
	if err != nil {
		return false
	}
	coveredTargets := map[string]bool{}
	coveredCards := map[string]bool{}
	for _, row := range rows {
		affected := m.targetByID(row.TargetID)
		if affected.ID == "" || (affected.ID != target.ID && !targetsShareAccelerator(affected, target)) {
			continue
		}
		if row.Model == model && row.ToTier != domain.ResidencyHotVRAM {
			return false
		}
		coveredTargets[affected.ID] = true
		for _, card := range targetAccelerators(affected) {
			coveredCards[card] = true
		}
	}
	accounted := false
	for id := range blocked.targets {
		affected := m.targetByID(id)
		if affected.ID == "" {
			return false
		}
		if id != target.ID && !targetsShareAccelerator(affected, target) {
			continue
		}
		if !coveredTargets[id] {
			return false
		}
		accounted = true
	}
	for _, card := range targetAccelerators(target) {
		if blocked.accelerators[card] {
			if !coveredCards[card] {
				return false
			}
			accounted = true
		}
	}
	return accounted
}

// Read-only recovery remains possible when a pending command has made the
// agent unready. Readiness gates mutations, not inspection of durable truth.
func (m *Manager) nodeRecoveryConnected(ctx context.Context, nodeID string) bool {
	if m.nodes == nil || nodeID == "" {
		return false
	}
	node, err := m.nodes.GetNode(ctx, nodeID)
	return err == nil && node != nil && node.Observed.Connectivity == domain.ConnectivityConnected
}

// ValidateModelLoadCards also protects the raw signed node-command API, so it
// cannot bypass the same final physical occupancy guard used by the scheduler.
func (m *Manager) ValidateModelLoadCards(ctx context.Context, targetID, model string) error {
	target := m.targetByID(targetID)
	if target.ID == "" {
		return nil
	}
	return m.checkLoadCards(ctx, target, model)
}
