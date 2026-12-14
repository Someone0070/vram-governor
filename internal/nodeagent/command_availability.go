package nodeagent

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"vram-governor/internal/wsproto"
)

type commandAvailability struct {
	Warm         bool
	Targets      []string
	Accelerators []string
}

// The heartbeat reads an immutable snapshot without waiting for a runtime call.
func (p *commandProcessor) publishUnavailable() {
	targets, accelerators := map[string]bool{}, map[string]bool{}
	for _, intent := range p.pending {
		targets[intent.TargetID] = true
		if !isResourceCommand(intent.Command) && intent.Command != "llm_displacement_stop" && intent.Command != checkpointPlanRelaunchUrgentCommand && intent.Command != checkpointPlanRelaunchVictimCommand {
			continue
		}
		var manifest pendingOperationManifest
		if json.Unmarshal([]byte(intent.ManifestJSON), &manifest) == nil {
			if id, ok := manifest.Args["accelerator_id"].(string); ok && id != "" {
				accelerators[id] = true
			}
		}
		if intent.Command == "reclaim_accelerator" {
			accelerators[fmt.Sprintf("%s-gpu%d", p.cfg.NodeID, p.cfg.ComfyUI.AcceleratorIndex)] = true
		}
		if intent.Command == "set_gpu_performance_profile" {
			accelerators[intent.TargetID] = true
		}
		if intent.Command == "drain_runtimes" {
			for _, server := range p.cfg.LlamaCPP.Servers {
				accelerators[fmt.Sprintf("%s-gpu%d", p.cfg.NodeID, server.AcceleratorIndex)] = true
				for _, index := range server.CompanionAcceleratorIndexes {
					accelerators[fmt.Sprintf("%s-gpu%d", p.cfg.NodeID, index)] = true
				}
			}
			if p.cfg.ComfyUI.Endpoint != "" {
				accelerators[fmt.Sprintf("%s-gpu%d", p.cfg.NodeID, p.cfg.ComfyUI.AcceleratorIndex)] = true
			}
		}
		if server, ok := p.routerTarget(intent.TargetID); ok {
			accelerators[fmt.Sprintf("%s-gpu%d", p.cfg.NodeID, server.AcceleratorIndex)] = true
			for _, index := range server.CompanionAcceleratorIndexes {
				accelerators[fmt.Sprintf("%s-gpu%d", p.cfg.NodeID, index)] = true
			}
		}
	}
	for id := range p.warmBlocked {
		targets[id] = true
	}
	warm := len(p.warmBlocked) > 0
	if p.warmRAM != nil {
		for _, manifest := range p.warmRAM.ManifestSnapshot() {
			if !manifest.Verified || !manifest.VRAMReleased {
				targets[manifest.TargetID] = true
				warm = true
			}
		}
	}
	snapshot := commandAvailability{Warm: warm}
	for id := range targets {
		if id != "" {
			snapshot.Targets = append(snapshot.Targets, id)
		}
	}
	for id := range accelerators {
		snapshot.Accelerators = append(snapshot.Accelerators, id)
	}
	sort.Strings(snapshot.Targets)
	sort.Strings(snapshot.Accelerators)
	p.unavailable.Store(snapshot)
}

func (p *commandProcessor) availability() commandAvailability {
	snapshot, _ := p.unavailable.Load().(commandAvailability)
	return snapshot
}

func (p *commandProcessor) TargetReady(targetID string) bool {
	if !p.Ready() {
		return false
	}
	for _, id := range p.availability().Targets {
		if id == targetID {
			return false
		}
	}
	if server, ok := p.routerTarget(targetID); ok {
		for _, id := range p.availability().Accelerators {
			if id == fmt.Sprintf("%s-gpu%d", p.cfg.NodeID, server.AcceleratorIndex) {
				return false
			}
			for _, index := range server.CompanionAcceleratorIndexes {
				if id == fmt.Sprintf("%s-gpu%d", p.cfg.NodeID, index) {
					return false
				}
			}
		}
	}
	return true
}

func (p *commandProcessor) commandTargetBlocked(command wsproto.CommandPayload) bool {
	target, _ := command.Args["target_id"].(string)
	if command.Command == "set_ai_mode" {
		target = p.cfg.NodeID
	} else if !strings.HasPrefix(target, p.cfg.NodeID+"-") {
		target = p.cfg.NodeID + "-" + target
	}
	// Also fence command identities so a changed target cannot bypass a pending intent.
	for _, intent := range p.pending {
		if intent.CommandID == command.ID || intent.IdempotencyKey == command.IdempotencyKey {
			return true
		}
	}
	if accelerator, _ := command.Args["accelerator_id"].(string); accelerator != "" {
		for _, id := range p.availability().Accelerators {
			if id == accelerator {
				return true
			}
		}
	}
	return !p.TargetReady(target)
}

// Re-observe uncertain mutations while connected, and replay durable observations
// after reconnect until the controller has had a chance to settle its intent.
func (p *commandProcessor) reconciliationLoop(ctx context.Context, out chan<- wsproto.CommandResultPayload, acknowledged <-chan string) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	sent := make(map[string]bool)
	first := true
nextPass:
	for {
		if first || p.availability().Warm {
			if err := p.ReconcileWarmManifests(ctx); err != nil {
				p.log.Warn("target warm reconciliation remains pending", "error", boundedLogText(err.Error(), 240))
			}
			first = false
		}
		if p.HasPending() {
			if err := p.ReconcilePending(ctx); err != nil {
				p.log.Warn("target command reconciliation remains pending", "error", boundedLogText(err.Error(), 240))
			}
		}
		p.mu.Lock()
		var results []wsproto.CommandResultPayload
		for key, result := range p.results {
			if key != result.ID || sent[key] || result.Uncertain || result.Result == nil {
				continue
			}
			if reconciled, _ := result.Result["reconciled"].(bool); reconciled {
				results = append(results, result)
			}
		}
		p.mu.Unlock()

	resultLoop:
		for _, result := range results {
			if sent[result.ID] {
				continue
			}
			for {
				select {
				case out <- result:
					if action, _ := result.Result["action"].(string); action != "load_model" && action != "unload_model" {
						sent[result.ID] = true
					}
					continue resultLoop
				case id := <-acknowledged:
					sent[id] = true
					if id == result.ID {
						continue resultLoop
					}
				case <-ctx.Done():
					return
				}
			}
		}
		for {
			select {
			case id := <-acknowledged:
				sent[id] = true
			case <-ticker.C:
				continue nextPass
			case <-ctx.Done():
				return
			}
		}
	}
}

// A crash may leave a terminal observation beside its original write-ahead intent.
// Validate both aliases and the unchanged manifest before retiring that intent.
func cachedLifecycleObservationAliasesMatch(intent pendingCommand, manifest pendingOperationManifest, byID, byKey wsproto.CommandResultPayload) bool {
	if intent.Command != "load_model" && intent.Command != "unload_model" {
		return false
	}
	if !reflect.DeepEqual(byID, byKey) || byID.Uncertain || byID.CompletedAt.IsZero() || byID.ID != intent.CommandID || byID.NodeID != manifest.NodeID {
		return false
	}
	result := byID.Result
	if result["reconciled"] != true || result["changed"] != false || result["warm_ram"] != false {
		return false
	}
	for key, expected := range map[string]string{"action": intent.Command, "target_kind": manifest.TargetKind, "target_id": intent.TargetID, "model": intent.Model, "node_id": manifest.NodeID, "command_id": intent.CommandID, "idempotency_key": intent.IdempotencyKey, "original_command_id": intent.CommandID, "original_idempotency_key": intent.IdempotencyKey, "command_fingerprint": intent.Fingerprint, "fingerprint": intent.Fingerprint, "capability_version": manifest.CapabilityVersion, "capability_revision": manifest.CapabilityRevision} {
		if expected != "" && result[key] != expected {
			return false
		}
	}
	identity, ok := result["runtime_identity"].(string)
	if !ok || identity == "" {
		return false
	}
	if identity != manifest.RuntimeIdentity && result["original_runtime_identity"] != manifest.RuntimeIdentity {
		return false
	}
	for _, key := range []string{"expected_fence", "fencing_token", "observed_after_fence"} {
		token, err := exactFenceToken(result[key])
		if err != nil || token != intent.Token {
			return false
		}
	}
	for key := range result {
		if !cachedResidencyResultAllowedKeys(intent.Command)[key] {
			return false
		}
	}
	tier, _ := result["tier"].(string)
	resident, ok := result["resident"].(bool)
	if !ok || (tier != "hot_vram" && tier != "cold_disk") || resident != (tier == "hot_vram") {
		return false
	}
	if tier == "cold_disk" {
		for _, key := range []string{"cleaned", "warm_entry_absent", "warm_release_verified"} {
			if result[key] != true {
				return false
			}
		}
		for _, key := range []string{"warm_model_bytes", "locked_bytes"} {
			n, err := exactFenceToken(result[key])
			if err != nil || n != 0 {
				return false
			}
		}
	}
	success := tier == expectedResidencyTier(intent.Command)
	return byID.OK == success && ((success && byID.Status == "succeeded" && byID.Error == "") || (!success && byID.Status == "failed" && byID.Error == "pending transition did not take effect; runtime is "+tier))
}
