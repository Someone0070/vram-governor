package api

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/wsproto"
)

// Reconciliation is an observation of the original mutation, never authority to
// execute against a replacement. The authenticated node must join its durable
// observation to the exact signed command, fingerprint and fence.
func (s *Server) acceptReconciledLifecycleResult(ctx context.Context, command *domain.NodeCommand, result wsproto.CommandResultPayload) bool {
	if command.Command != "load_model" && command.Command != "unload_model" {
		return false
	}
	if result.Result["reconciled"] != true || result.Uncertain {
		return false
	}
	if command.Status == domain.NodeCommandSucceeded || command.Status == domain.NodeCommandFailed {
		return true
	}
	if !wsproto.VerifyCommand(nodeCommandPayload(command), s.commandSecret) {
		return true
	}
	fingerprint := wsproto.ResidencyCommandFingerprint(command.NodeID, command.Command, command.IdempotencyKey, command.Args)
	for key, expected := range map[string]string{"node_id": command.NodeID, "command_id": command.ID, "idempotency_key": command.IdempotencyKey, "command_fingerprint": fingerprint, "fingerprint": fingerprint} {
		if result.Result[key] != expected {
			return true
		}
	}
	observed := make(map[string]any, len(result.Result))
	for key, value := range result.Result {
		observed[key] = value
	}
	if prior, replaced := observed["original_runtime_identity"]; replaced {
		identity, ok := observed["runtime_identity"].(string)
		if prior != command.Args["runtime_identity"] || !ok || strings.TrimSpace(identity) == "" || identity == prior {
			return true
		}
		delete(observed, "original_runtime_identity")
		observed["runtime_identity"] = prior
	}
	if err := validateResidencyMutationEvidence(command, observed); err != nil {
		s.log.Warn("reconciled runtime observation rejected", "command_id", command.ID, "target", command.Args["target_id"], "error", err)
		return true
	}
	expectedRevision, expectedUncertain := command.Revision, command.Uncertain
	command.Result, _ = json.Marshal(result.Result)
	command.Uncertain = false
	command.EvidenceKind = "authoritative_observation"
	if observed["tier"] == command.Args["expected_tier"] {
		command.Status = domain.NodeCommandSucceeded
		command.Error = ""
	} else {
		command.Status = domain.NodeCommandFailed
		command.Error = fmt.Sprintf("runtime reconciliation observed tier=%v; expected tier=%v", observed["tier"], command.Args["expected_tier"])
	}
	now := time.Now().UTC()
	command.CompletedAt, command.UpdatedAt = &now, now
	if _, err := s.workloadStore.CompareAndSwapNodeCommandRevision(ctx, command, expectedRevision, command.Attempts, expectedUncertain, domain.NodeCommandQueued, domain.NodeCommandSent, domain.NodeCommandExpired); err != nil {
		s.log.Warn("reconciled runtime result was not durably accepted", "command_id", command.ID, "error", err)
		return true
	}
	if s.workloads != nil {
		s.workloads.NotifyResidencyRecovery()
	}
	return true
}
