package nodeagent

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	"vram-governor/internal/wsproto"
)

// The ledger is loaded and verified at startup and saved before results leave
// Handle. Do not wait behind a runtime mutation to answer a status query.
func (p *commandProcessor) commandStatus(ctx context.Context, command wsproto.CommandPayload) wsproto.CommandResultPayload {
	id, _ := command.Args["original_command_id"].(string)
	key, _ := command.Args["original_idempotency_key"].(string)
	reply := wsproto.CommandResultPayload{ID: command.ID, NodeID: p.cfg.NodeID, CompletedAt: time.Now().UTC()}
	if id == "" || key == "" {
		reply.Error = "original command identity is required"
		return reply
	}
	status := wsproto.CommandStatusResult{CommandID: id, IdempotencyKey: key, Status: "unknown"}
	if active, ok := p.activeCommands.Load(id); ok && active == key {
		if !p.runtimeLoadInactive(ctx, id, key) {
			status.Status = "running"
		}
	} else if p.mu.TryLock() {
		if p.initError == nil && (!p.stateBlocked || p.stateBlockReason == blockReasonWarmTransient) {
			if result, ok := p.results[id]; ok {
				alias, linked := p.results["key:"+key]
				if linked && reflect.DeepEqual(alias, result) && alias.ID == id && result.ID == id && result.NodeID == p.cfg.NodeID {
					status.Result = &result
					if !result.Uncertain {
						if result.OK {
							status.Status = "succeeded"
						} else {
							status.Status = "failed"
						}
					}
				}
			}
		}
		if status.Status == "unknown" && status.Result == nil && !p.stateBlocked && p.initError == nil && p.handleMu.TryLock() {
			status.Observation = p.observeUnknownCommand(ctx, command, id, key)
			p.handleMu.Unlock()
		}
		p.mu.Unlock()
	}
	body, _ := json.Marshal(status)
	_ = json.Unmarshal(body, &reply.Result)
	reply.OK = true
	return reply
}

// A command that never reached durable intent still needs a runtime read, not
// a retry of the mutation. The signed original is authority only for its exact
// resource. Journal the read outcome as a tombstone before allowing a delayed
// delivery of the original to run. No GPU or warm-RAM mutation is performed.
// Both handleMu and mu are held by the caller.
func (p *commandProcessor) observeUnknownCommand(ctx context.Context, query wsproto.CommandPayload, id, key string) *wsproto.CommandResultPayload {
	body, err := json.Marshal(query.Args["original_command"])
	if err != nil {
		return nil
	}
	var original wsproto.CommandPayload
	if json.Unmarshal(body, &original) != nil || original.ID != id || original.IdempotencyKey != key || original.NodeID != p.cfg.NodeID || !wsproto.VerifyCommand(original, []byte(p.cfg.CommandSigningSecret)) {
		return nil
	}
	if expectedResidencyTier(original.Command) == "" || isReadOnlyResidencyCommand(original.Command) {
		return nil
	}
	if wsproto.ValidateResidencyCommandArgs(original.Command, original.Args) != nil {
		return nil
	}
	if _, exists := p.results[id]; exists {
		return nil
	}
	if _, exists := p.results["key:"+key]; exists {
		return nil
	}
	if _, exists := p.pending[id]; exists {
		return nil
	}
	target, _ := original.Args["target_id"].(string)
	model, _ := original.Args["model"].(string)
	token, err := exactFenceToken(original.Args["fencing_token"])
	if err != nil || p.fences[fenceKey(target, model)] > token {
		return nil
	}
	for _, pending := range p.pending {
		if pending.TargetID == target && pending.Model == model {
			return nil
		}
	}
	server, ok := p.routerTarget(target)
	if !ok {
		return nil
	}
	discovery, err := DiscoverLlamaCPP(ctx, p.cfg.NodeID, server)
	if err != nil {
		return nil
	}
	identity, envelopeError := p.validateResidencyCommandEnvelope(original, target, model, discovery)
	if envelopeError != "" {
		return nil
	}
	state, err := discoverLlamaModelState(ctx, server, model)
	if err != nil || state == llamaStateTransitional {
		return nil
	}
	if p.warmRAM != nil && p.warmRAM.HasEntryFor(target, model) && !p.warmRAM.IsVerifiedFor(target, model) {
		return nil
	}
	resident := state == llamaStateLoaded
	tier := "cold_disk"
	if resident {
		tier = "hot_vram"
	}
	readFence := p.fences[fenceKey(target, model)]
	args := wsproto.CanonicalResidencyCommandArgs(target, model, identity, discovery.Version, p.capabilityRevision(), "query", readFence)
	args["expected_fence"], args["observed_after_fence"] = readFence, readFence
	args["original_command_id"], args["original_idempotency_key"] = id, key
	observed, message := p.queryModelState(ctx, wsproto.CommandPayload{Command: "query_model_state", Args: args})
	if message != "" {
		return nil
	}
	tier, _ = observed["tier"].(string)
	fingerprint := p.semanticFingerprint(original)
	for k, v := range map[string]any{"action": original.Command, "node_id": p.cfg.NodeID, "command_id": id, "idempotency_key": key, "command_fingerprint": fingerprint, "fingerprint": fingerprint, "changed": false, "reconciled": true, "expected_fence": token, "fencing_token": token, "observed_after_fence": token} {
		observed[k] = v
	}
	succeeded := tier == expectedResidencyTier(original.Command)
	if original.Command == "protect_warm_model" && succeeded {
		succeeded = false
		for _, manifest := range p.warmRAM.ManifestSnapshot() {
			if manifest.TargetID == target && manifest.Model == model {
				observed["protected"], observed["active_references"] = manifest.Protected, manifest.ActiveReferences
				succeeded = manifest.Protected == original.Args["protected"] && fmt.Sprint(manifest.ActiveReferences) == fmt.Sprint(original.Args["active_references"])
			}
		}
	}
	result := wsproto.CommandResultPayload{ID: id, NodeID: p.cfg.NodeID, OK: succeeded, Status: "succeeded", Result: observed, CompletedAt: time.Now().UTC()}
	if !succeeded {
		result.Status = "failed"
		result.Error = fmt.Sprintf("command unknown to node ledger; runtime is %s", tier)
	}
	p.fences[fenceKey(target, model)] = token
	p.results[id], p.results["key:"+key] = result, result
	p.commandFingerprints["id:"+id], p.commandFingerprints[key] = fingerprint, fingerprint
	if p.save() != nil {
		return nil
	}
	return &result
}
