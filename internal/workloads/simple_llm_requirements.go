package workloads

import (
	"context"
	"sync"

	"vram-governor/internal/domain"
)

// Every scheduling pass (4 per second) asked the adapter for each waiting
// job's requirements up to five times, re-decoding a 24 KB+ payload each
// time: ~19% of controller CPU with ~260 jobs queued (2026-11-22). A job's
// requirements change only with its payload or bounds (an overflow retry
// grows the context bound), so they are cached per request.
type simpleLLMRequirementsKey struct {
	id         string
	adapter    string
	bounds     domain.WorkloadBounds
	payloadLen int
}

type simpleLLMRequirementsCache struct {
	mu      sync.Mutex
	entries map[simpleLLMRequirementsKey]Requirements
}

const simpleLLMRequirementsCacheMax = 4096

func (m *Manager) simpleLLMRequirements(ctx context.Context, adapter Adapter, req domain.WorkloadRequest) (Requirements, error) {
	key := simpleLLMRequirementsKey{id: req.ID, adapter: req.Adapter, bounds: req.Bounds, payloadLen: len(req.Payload)}
	c := &m.simpleLLMReqs
	c.mu.Lock()
	cached, ok := c.entries[key]
	c.mu.Unlock()
	if ok && req.ID != "" {
		return cloneRequirements(cached), nil
	}
	out, err := adapter.Requirements(ctx, req)
	if err != nil || req.ID == "" {
		return out, err
	}
	c.mu.Lock()
	if c.entries == nil || len(c.entries) >= simpleLLMRequirementsCacheMax {
		c.entries = make(map[simpleLLMRequirementsKey]Requirements)
	}
	c.entries[key] = cloneRequirements(out)
	c.mu.Unlock()
	return out, nil
}

func cloneRequirements(r Requirements) Requirements {
	r.RequiredModels = append([]string(nil), r.RequiredModels...)
	r.CustomNodes = append([]string(nil), r.CustomNodes...)
	return r
}
