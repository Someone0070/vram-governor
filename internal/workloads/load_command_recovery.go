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

// ReconcileLoadCommandTransitions projects a durable, exact runtime observation
// onto both the manager and controller-adapter journals. No residency is inferred
// from age or transport failure. Successful projections are repaired by the
// normal residency worker before being published to scheduling.
func ReconcileLoadCommandTransitions(ctx context.Context, backing store.WorkloadStore, command *domain.NodeCommand) error {
	if command.Command != "load_model" || command.Uncertain || (command.Status != domain.NodeCommandSucceeded && command.Status != domain.NodeCommandFailed) {
		return nil
	}
	var result map[string]any
	if err := json.Unmarshal(command.Result, &result); err != nil {
		return err
	}
	if result["reconciled"] != true {
		return nil
	}
	targetID, _ := command.Args["target_id"].(string)
	model, _ := command.Args["model"].(string)
	identity, _ := command.Args["runtime_identity"].(string)
	version, _ := command.Args["capability_version"].(string)
	revision, _ := command.Args["capability_revision"].(string)
	tier, _ := result["tier"].(string)
	fence, ok := exactResultUint(command.Args["fencing_token"])
	if !ok || result["original_command_id"] != command.ID || result["original_idempotency_key"] != command.IdempotencyKey || (tier != "hot_vram" && tier != "cold_disk") || (command.Status == domain.NodeCommandSucceeded) != (tier == "hot_vram") {
		return fmt.Errorf("settled load observation correlation drifted")
	}
	target := Target{ID: targetID, CapabilityVersion: version, CapabilityRevision: revision}
	observation, err := observeResidencyResult(result, target, model, identity, domain.ResidencyTier(tier), command.Command, fence, command.IdempotencyKey)
	if err != nil {
		return err
	}
	adapter := &ControllerResidencyAdapter{store: backing}
	for _, key := range []string{command.IdempotencyKey, durableRequestKey(command.IdempotencyKey)} {
		transition, err := backing.GetResidencyTransitionByIdempotency(ctx, key)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		if transition.TargetID != targetID || transition.Model != model || transition.ToTier != domain.ResidencyHotVRAM || (key != command.IdempotencyKey && transition.FencingToken != int64(fence)) {
			return fmt.Errorf("settled load transition correlation drifted")
		}
		if err := adapter.casTransition(ctx, transition, func(current *domain.ResidencyTransition) {
			if current.Status != domain.ResidencyTransitionPlanned && current.Status != domain.ResidencyTransitionRunning {
				return
			}
			finished := time.Now().UTC()
			current.FinishedAt = &finished
			current.ObservedTier = observation.Tier
			current.RuntimeIdentity = observation.RuntimeIdentity
			current.ObservedFence = int64(observation.FencingToken)
			current.Status = domain.ResidencyTransitionFailed
			current.ProjectionRepairPending = false
			current.Error = command.Error
			if command.Status == domain.NodeCommandSucceeded {
				current.Status = domain.ResidencyTransitionSucceeded
				current.ProjectionRepairPending = true
				current.Error = fmt.Sprintf("observed tier=%s warm_model_bytes=%d locked_bytes=%d released_vram=%t runtime=%s fence=%d", observation.Tier, observation.WarmModelBytes, observation.LockedBytes, observation.VRAMReleased, observation.RuntimeIdentity, observation.FencingToken)
			}
		}); err != nil {
			return err
		}
	}
	return nil
}
