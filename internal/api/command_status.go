package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
	"vram-governor/internal/wsproto"
)

func residencyMutation(command string) bool {
	switch command {
	case "load_model", "unload_model", "warm_model", "offload_model", "demote_model", "protect_warm_model", "cleanup_warm_model", "reverify_warm_model":
		return true
	}
	return false
}

// Use the latest store.DurationEvidenceSamples successful completions on this
// node. The longest
// measured duration permits known slow commands without inventing a grace time.
// With no samples, retain the configured signed command window.
func (s *Server) measuredNodeCommandDuration(ctx context.Context, command *domain.NodeCommand) time.Duration {
	rows, err := s.workloadStore.ListNodeCommandDurationSamples(ctx, command.NodeID, command.Command)
	if err != nil {
		return 0
	}
	var duration time.Duration
	for _, row := range rows {
		// A runtime observation proves state at recovery time, not when the
		// original load completed. Never train duration bounds on outage age.
		if row.EvidenceKind == "authoritative_observation" {
			continue
		}
		var result map[string]any
		if json.Unmarshal(row.Result, &result) == nil && result["reconciled"] == true {
			continue
		}
		if row.Command == command.Command && row.Status == domain.NodeCommandSucceeded && !row.Uncertain && row.SentAt != nil && row.CompletedAt != nil {
			duration = max(duration, row.CompletedAt.Sub(*row.SentAt))
		}
	}
	return duration
}

func (s *Server) promoteResidencyCommand(ctx context.Context, command *domain.NodeCommand) (*domain.NodeCommand, error) {
	for {
		current, err := s.workloadStore.GetNodeCommand(ctx, command.ID)
		if err != nil {
			return nil, err
		}
		if current.Uncertain || current.Status == domain.NodeCommandSucceeded || current.Status == domain.NodeCommandFailed {
			if current.Uncertain {
				s.scheduleNodeRecovery(current.ID)
			}
			return current, nil
		}
		revision, uncertain := current.Revision, current.Uncertain
		current.Status = domain.NodeCommandSent
		current.Uncertain = true
		current.Error = "unresolved: command result missing; querying node ledger"
		current.UpdatedAt = time.Now().UTC()
		promoted, err := s.workloadStore.CompareAndSwapNodeCommandRevision(ctx, current, revision, current.Attempts, uncertain, domain.NodeCommandQueued, domain.NodeCommandSent, domain.NodeCommandExpired)
		if errors.Is(err, store.ErrNodeCommandConflict) && ctx.Err() == nil {
			continue
		}
		if err == nil && promoted != nil && promoted.Uncertain {
			s.scheduleNodeRecovery(promoted.ID)
		}
		return promoted, err
	}
}

// Each lookup has a fresh signed read-only window. Expiry of the mutation
// prevents replay, not inspection of its durable result after a restart.
func (s *Server) recoverCommandLedger(ctx context.Context, original *domain.NodeCommand) (map[string]any, bool, error) {
	originalBody, _ := json.Marshal(nodeCommandPayload(original))
	var originalWire map[string]any
	_ = json.Unmarshal(originalBody, &originalWire)
	args := map[string]any{"original_command_id": original.ID, "original_idempotency_key": original.IdempotencyKey}
	// The signed original authorizes an unknown-ledger runtime observation and
	// tombstone. Withhold it while a fresh load can still be in progress.
	if original.Command != "load_model" || s.nodeCommandOverdue(ctx, original) {
		args["original_command"] = originalWire
	}
	result, err := s.executeNodeCommand(ctx, original.NodeID, wsproto.CommandStatus, args, "command-status:"+original.ID+":"+newCommandID())
	if err != nil {
		return nil, false, err
	}
	body, _ := json.Marshal(result)
	var status wsproto.CommandStatusResult
	if json.Unmarshal(body, &status) != nil || status.CommandID != original.ID || status.IdempotencyKey != original.IdempotencyKey {
		return nil, false, fmt.Errorf("unresolved: node ledger identity mismatch")
	}
	switch status.Status {
	case "running":
		if residencyMutation(original.Command) && s.nodeCommandOverdue(ctx, original) {
			// A ledger activity flag cannot veto a measured runtime check forever.
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("unresolved: node command %s is still running", original.ID)
	case "unknown":
		if original.Command == "load_model" && !s.nodeCommandOverdue(ctx, original) {
			return nil, false, fmt.Errorf("unresolved: load %s remains within its measured recovery bound", original.ID)
		}
		if status.Observation != nil {
			status.Result = status.Observation
			status.Status = "failed"
			if status.Result.OK {
				status.Status = "succeeded"
			}
			return s.settleCommandLedger(ctx, original, status)
		}
		if status.Result != nil && status.Result.Error != "" {
			if promoted, err := s.workloadStore.PromoteNodeCommandUncertain(ctx, original.ID, original.NodeID, nil, status.Result.Error); err == nil && promoted != nil {
				*original = *promoted
			}
		}
		// A pending intent surviving an agent restart is not a running process.
		// Ask the runtime for actual state through the normal correlated query.
		return nil, false, nil
	case "succeeded", "failed":
		return s.settleCommandLedger(ctx, original, status)
	default:
		return nil, false, fmt.Errorf("unresolved: invalid node command status %q", status.Status)
	}
}

func (s *Server) settleCommandLedger(ctx context.Context, original *domain.NodeCommand, status wsproto.CommandStatusResult) (map[string]any, bool, error) {
	result := status.Result
	if result == nil || result.ID != original.ID || result.NodeID != original.NodeID || result.Uncertain || result.OK != (status.Status == "succeeded") {
		return nil, false, fmt.Errorf("unresolved: invalid ledger result")
	}
	// Residency mutations carry an additional semantic binding. Other command
	// kinds are correlated by the authenticated ledger's exact ID/key pair and
	// their own projection validator (runtime profiles retain their CAS claim).
	if result.OK && residencyMutation(original.Command) {
		fingerprint := wsproto.ResidencyCommandFingerprint(original.NodeID, original.Command, original.IdempotencyKey, original.Args)
		if result.Result["command_fingerprint"] != fingerprint || result.Result["command_id"] != original.ID || result.Result["idempotency_key"] != original.IdempotencyKey {
			return nil, false, fmt.Errorf("unresolved: ledger result binding mismatch")
		}
	}
	var profileClaim *workloads.RuntimeProfileResultClaim
	if result.OK && original.Command == "switch_runtime_profile" {
		if s.workloads == nil {
			return nil, false, fmt.Errorf("runtime profile manager unavailable")
		}
		var err error
		profileClaim, err = s.workloads.ClaimRuntimeProfileResult(original.IdempotencyKey, original.NodeID, result.Result)
		if err != nil {
			return nil, false, err
		}
		defer profileClaim.Release()
	}
	for {
		current, err := s.workloadStore.GetNodeCommand(ctx, original.ID)
		if err != nil {
			return nil, false, err
		}
		if current.Status == domain.NodeCommandSucceeded || current.Status == domain.NodeCommandFailed {
			var observed map[string]any
			_ = json.Unmarshal(current.Result, &observed)
			if current.Status == domain.NodeCommandFailed {
				return observed, true, nodeCommandFailure{message: current.Error}
			}
			return observed, true, nil
		}
		original = current
		revision, uncertain := original.Revision, original.Uncertain
		original.Result, _ = json.Marshal(result.Result)
		original.Uncertain = false
		original.EvidenceKind = "node_command_ledger"
		if result.Result["reconciled"] == true && residencyMutation(original.Command) {
			if err := validateResidencyMutationEvidence(current, result.Result); err != nil {
				return nil, false, err
			}
			original.EvidenceKind = "authoritative_observation"
		}
		original.Error = result.Error
		original.CompletedAt = &result.CompletedAt
		original.UpdatedAt = time.Now().UTC()
		original.Status = domain.NodeCommandFailed
		if result.OK {
			original.Status = domain.NodeCommandSucceeded
		}
		_, err = s.workloadStore.CompareAndSwapNodeCommandRevision(ctx, original, revision, original.Attempts, uncertain, domain.NodeCommandQueued, domain.NodeCommandSent, domain.NodeCommandExpired)
		if errors.Is(err, store.ErrNodeCommandConflict) && ctx.Err() == nil {
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if profileClaim != nil {
			if err := profileClaim.Project(result.Result); err != nil {
				return nil, false, err
			}
		}
		if result.OK && original.Command == "refresh_capabilities" {
			body, _ := json.Marshal(result.Result)
			var capabilities wsproto.CapabilitiesPayload
			if json.Unmarshal(body, &capabilities) == nil {
				s.registerAdapterAdvertisements(original.NodeID, capabilities.Adapters)
			}
		}
		if original.Command == "load_model" {
			if err := workloads.ReconcileLoadCommandTransitions(ctx, s.workloadStore, original); err != nil {
				return nil, false, err
			}
		}
		if s.workloads != nil {
			s.workloads.NotifyResidencyRecovery()
		}
		if !result.OK {
			return result.Result, true, nodeCommandFailure{message: result.Error}
		}
		return result.Result, true, nil
	}
}

// Runtime truth is consulted after the measured command envelope, or the
// signed command window when this node has no successful samples yet.
func (s *Server) nodeCommandOverdue(ctx context.Context, command *domain.NodeCommand) bool {
	bound := s.measuredNodeCommandDuration(ctx, command)
	if bound <= 0 {
		bound = command.ExpiresAt.Sub(command.CreatedAt)
	}
	at := command.CreatedAt
	if command.SentAt != nil {
		at = *command.SentAt
	}
	return bound > 0 && time.Since(at) >= bound+s.nodeRecoveryDelay(ctx, command)
}
