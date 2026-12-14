package nodeagent

import (
	"context"
	"sync/atomic"

	"vram-governor/internal/wsproto"
)

type runtimeLoadProbe struct {
	command        wsproto.CommandPayload
	check          chan struct{}
	cancelMutation context.CancelFunc
	polling        atomic.Bool
}

// Wake the original handler rather than observing around a live mutator. The
// handler rechecks /models, returns, and journals its result before the linked
// query can acquire the command lock. Loading states remain unresolved.
func (p *commandProcessor) probeRuntimeLoad(ctx context.Context, query wsproto.CommandPayload) {
	if wsproto.ValidateResidencyCommandArgs(query.Command, query.Args) != nil {
		return
	}
	id, _ := query.Args["original_command_id"].(string)
	value, ok := p.runtimeLoads.Load(id)
	if !ok {
		return
	}
	probe := value.(*runtimeLoadProbe)
	if query.Args["original_idempotency_key"] != probe.command.IdempotencyKey {
		return
	}
	for _, key := range []string{"target_id", "model", "runtime_identity", "capability_version", "capability_revision"} {
		if query.Args[key] != probe.command.Args[key] {
			return
		}
	}
	want, err := exactFenceToken(probe.command.Args["fencing_token"])
	got, queryErr := exactFenceToken(query.Args["expected_fence"])
	reference, referenceErr := exactFenceToken(query.Args["observed_after_fence"])
	if err != nil || queryErr != nil || referenceErr != nil || want != got || want != reference {
		return
	}
	if !probe.polling.Load() && probe.cancelMutation != nil {
		target, _ := probe.command.Args["target_id"].(string)
		model, _ := probe.command.Args["model"].(string)
		if server, ok := p.routerTarget(target); ok {
			state, err := discoverLlamaModelState(ctx, server, model)
			if err == nil && (state == llamaStateLoaded || state == llamaStateUnloaded) {
				probe.cancelMutation()
			}
		}
	}
	select {
	case probe.check <- struct{}{}:
	default:
	}
}

func (p *commandProcessor) runtimeLoadInactive(ctx context.Context, id, key string) bool {
	value, ok := p.runtimeLoads.Load(id)
	if !ok {
		return false
	}
	probe := value.(*runtimeLoadProbe)
	if probe.command.IdempotencyKey != key || !probe.polling.Load() {
		return false
	}
	target, _ := probe.command.Args["target_id"].(string)
	model, _ := probe.command.Args["model"].(string)
	server, ok := p.routerTarget(target)
	if !ok {
		return false
	}
	state, err := discoverLlamaModelState(ctx, server, model)
	if err != nil || (state != llamaStateLoaded && state != llamaStateUnloaded) {
		return false
	}
	select {
	case probe.check <- struct{}{}:
	default:
	}
	return true
}
