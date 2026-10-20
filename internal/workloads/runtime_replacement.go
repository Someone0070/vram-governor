package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// ReconcileReplacedRuntimeCommand retires the original runtime's correlated
// transition journals after the controller has durably accepted the node's
// observation. Replacement discovery owns its projection; an old generation
// must never project capacity or residency onto the replacement.
func (m *Manager) ReconcileReplacedRuntimeCommand(ctx context.Context, command *domain.NodeCommand) error {
	if command == nil || command.Uncertain || command.EvidenceKind != "authoritative_observation" || (command.Command != "load_model" && command.Command != "unload_model") || (command.Status != domain.NodeCommandSucceeded && command.Status != domain.NodeCommandFailed) {
		return nil
	}
	var result map[string]any
	if err := json.Unmarshal(command.Result, &result); err != nil {
		return err
	}
	prior, replaced := result["original_runtime_identity"].(string)
	if !replaced {
		return nil
	}
	identity, ok := result["runtime_identity"].(string)
	if !ok || identity == "" || identity == prior || prior != command.Args["runtime_identity"] || result["reconciled"] != true {
		return fmt.Errorf("replacement observation lacks its original runtime binding")
	}
	target, _ := command.Args["target_id"].(string)
	model, _ := command.Args["model"].(string)
	tier, _ := result["tier"].(string)
	if result["target_id"] != target || result["model"] != model || (tier != "hot_vram" && tier != "cold_disk") {
		return fmt.Errorf("replacement observation resource or tier drifted")
	}
	fence, ok := exactResultUint(command.Args["fencing_token"])
	observedFence, observedOK := exactResultUint(result["observed_after_fence"])
	if !ok || !observedOK || observedFence != fence {
		return fmt.Errorf("replacement observation fence drifted")
	}
	var settledIDs []string
	for _, key := range []string{command.IdempotencyKey, durableRequestKey(command.IdempotencyKey)} {
		row, err := m.store.GetResidencyTransitionByIdempotency(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if row.TargetID != target || row.Model != model || string(row.ToTier) != command.Args["expected_tier"] {
			return fmt.Errorf("replacement transition correlation drifted")
		}
		if key != command.IdempotencyKey && row.FencingToken != int64(fence) {
			return fmt.Errorf("replacement adapter transition fence drifted")
		}
		if row.Status == domain.ResidencyTransitionPlanned || row.Status == domain.ResidencyTransitionRunning {
			expectedRevision, expectedStatus := row.Revision, row.Status
			now := time.Now().UTC()
			row.Status = domain.ResidencyTransitionSucceeded
			if string(row.ToTier) != tier {
				row.Status = domain.ResidencyTransitionFailed
			}
			row.ObservedTier = domain.ResidencyTier(tier)
			row.RuntimeIdentity = identity
			row.ObservedFence = int64(observedFence)
			row.FinishedAt = &now
			row.ProjectionRepairPending = false
			row.Error = fmt.Sprintf("runtime replaced; observed tier=%s runtime=%s fence=%d; current discovery owns the projection", tier, identity, observedFence)
			if _, err := m.store.CompareAndSwapResidencyTransition(ctx, row, expectedRevision, expectedStatus, row.FencingToken); err != nil {
				return err
			}
		}
		settledIDs = append(settledIDs, row.ID)
	}
	m.mu.Lock()
	for _, id := range settledIDs {
		delete(m.recoveryTransitions, id)
	}
	adapter := m.controllerResidency
	m.mu.Unlock()
	if adapter != nil {
		adapter.clearPending(command.IdempotencyKey)
	}
	m.noteTargetCapacityAvailable(target)
	m.NotifyResidencyRecovery()
	return nil
}
