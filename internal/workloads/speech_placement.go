package workloads

import (
	"context"
	"sort"
	"strings"
	"time"

	"vram-governor/internal/domain"
)

const (
	speechDefaultVRAMMiB  = int64(4096)
	speechDrainMarker     = "__speech_drain__"
	speechDrainWait       = time.Minute
	speechDrainHysteresis = 2 * time.Minute
)

// speechModelNeed uses the successful-run estimate when supplied, falling
// back to a conservative engine default. Values are per worker, in MiB.
func speechModelNeed(model string, learned int64) int64 {
	if learned > 0 {
		return learned
	}
	model = strings.ToLower(model)
	switch {
	case strings.Contains(model, "large"):
		return 6144
	case strings.Contains(model, "parakeet"), strings.Contains(model, "medium"):
		return 3072
	case strings.Contains(model, "small"), strings.Contains(model, "base"), strings.Contains(model, "tiny"):
		return 2048
	default:
		return speechDefaultVRAMMiB
	}
}

type speechCardCapacity struct {
	free int64
	ok   bool
}

func (m *Manager) speechCardCapacities(ctx context.Context, targets []Target) map[string]speechCardCapacity {
	out := make(map[string]speechCardCapacity, len(targets))
	if m.nodes == nil {
		return out
	}
	nodes, err := m.nodes.ListNodes(ctx)
	if err != nil {
		return out
	}
	byCard := make(map[string]domain.Accelerator)
	for _, node := range nodes {
		if node == nil || node.Observed.Connectivity != domain.ConnectivityConnected || !node.Observed.Ready {
			continue
		}
		for _, accelerator := range node.Accelerators {
			byCard[accelerator.ID] = accelerator
		}
	}
	for _, target := range targets {
		if accelerator, ok := byCard[target.AcceleratorID]; ok && accelerator.VRAMFreeMB >= 0 {
			out[target.ID] = speechCardCapacity{free: accelerator.VRAMFreeMB, ok: true}
		}
	}
	return out
}

// SpeechPlacementTargets returns candidates in live-capacity order. The
// admission loop still owns reservation/lease checks and can reject a route
// whose capacity changed after this snapshot.
func (m *Manager) SpeechPlacementTargets(ctx context.Context, candidates []Target, model string, learnedNeedMiB int64) []Target {
	need := speechModelNeed(model, learnedNeedMiB)
	free := m.speechCardCapacities(ctx, candidates)
	m.mu.RLock()
	adapter, _ := m.adapters["speech"].(*SpeechAdapter)
	m.mu.RUnlock()
	filtered := make([]Target, 0, len(candidates))
	for _, target := range candidates {
		if target.Adapter != "speech" || m.reservationBlocker(target, "speech") != "" {
			continue
		}
		if adapter != nil && adapter.targetBusy(target.ID, time.Now()) {
			continue
		}
		capacity := free[target.ID]
		if !capacity.ok || capacity.free < need {
			continue
		}
		filtered = append(filtered, target)
	}
	sort.SliceStable(filtered, func(i, j int) bool {
		leftWarm := containsString(filtered[i].ResidentModels, model)
		rightWarm := containsString(filtered[j].ResidentModels, model)
		if leftWarm != rightWarm {
			return leftWarm
		}
		left, right := free[filtered[i].ID], free[filtered[j].ID]
		leftUsable := left.free - int64(filtered[i].Active)*need
		rightUsable := right.free - int64(filtered[j].Active)*need
		if leftUsable != rightUsable {
			return leftUsable > rightUsable
		}
		return filtered[i].ID < filtered[j].ID
	})
	return filtered
}

// SpeechShouldDrainLLM reports when a speech backlog may borrow a card. One
// minute bounds queueing; the caller should release only after two idle minutes.
func SpeechShouldDrainLLM(oldestWaiting time.Time, now time.Time, hasCapacity bool) bool {
	return !hasCapacity && !oldestWaiting.IsZero() && now.Sub(oldestWaiting) >= speechDrainWait
}

// RequestSpeechLLMDrain reserves one simple-scheduler route for speech after
// its running LLM jobs finish. The marker occupies the scheduler's existing
// reservedFor field; no running job is interrupted. Only one route per node
// can carry this marker at a time.
func (m *Manager) RequestSpeechLLMDrain(nodeID, targetID string) bool {
	if nodeID == "" || targetID == "" {
		return false
	}
	var target *Target
	for _, candidate := range m.Targets() {
		if candidate.ID == targetID && candidate.NodeID == nodeID && candidate.Adapter == "llamacpp" {
			copy := candidate
			target = &copy
			break
		}
	}
	if target == nil {
		return false
	}
	m.simpleLLM.mu.Lock()
	defer m.simpleLLM.mu.Unlock()
	for routeID, state := range m.simpleLLM.routes {
		if state == nil || state.reservedFor != speechDrainMarker {
			continue
		}
		for _, candidate := range m.Targets() {
			if candidate.ID == routeID && candidate.NodeID == nodeID {
				return false
			}
		}
	}
	state := m.simpleLLM.routes[targetID]
	if state == nil {
		state = &simpleLLMRouteState{failedUntil: make(map[string]time.Time)}
		m.simpleLLM.routes[targetID] = state
	}
	if state.reservedFor != "" && state.reservedFor != speechDrainMarker {
		return false
	}
	state.reservedFor = speechDrainMarker
	state.decision = "draining for speech backlog"
	return true
}

// ReleaseSpeechLLMDrain returns the route after speech has remained idle for
// the hysteresis window. The caller must verify queue emptiness for that span.
func (m *Manager) ReleaseSpeechLLMDrain(targetID string, queueEmptyFor time.Duration) bool {
	if queueEmptyFor < speechDrainHysteresis {
		return false
	}
	m.simpleLLM.mu.Lock()
	defer m.simpleLLM.mu.Unlock()
	state := m.simpleLLM.routes[targetID]
	if state == nil || state.reservedFor != speechDrainMarker {
		return false
	}
	state.reservedFor = ""
	state.decision = "released after speech backlog cleared"
	return true
}
