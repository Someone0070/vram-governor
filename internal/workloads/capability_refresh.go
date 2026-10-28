package workloads

import "strings"

// MarkTargetCapabilityUnavailable preserves the last known runtime identity and
// resident state, but fences new admission until a valid advertisement arrives.
func (m *Manager) MarkTargetCapabilityUnavailable(id, nodeID, reason string) {
	m.mu.Lock()
	target := m.targets[id]
	if target.ID == "" {
		target = Target{ID: id, NodeID: nodeID}
	}
	if target.CapabilityError != reason || target.Enabled {
		target.Enabled = false
		target.CapabilityError = reason
		m.targets[id] = target
		m.targetGenerations[id]++
	}
	m.mu.Unlock()
	m.signal()
}

// ClearTargetCapabilityError lifts a capability error that starts with prefix
// (set by MarkTargetCapabilityUnavailable) and restores the configured
// enabled state. Errors with other causes are left alone.
func (m *Manager) ClearTargetCapabilityError(id, prefix string, enabled bool) {
	m.mu.Lock()
	target, ok := m.targets[id]
	if !ok || target.CapabilityError == "" || !strings.HasPrefix(target.CapabilityError, prefix) {
		m.mu.Unlock()
		return
	}
	target.CapabilityError = ""
	target.Enabled = enabled
	m.targets[id] = target
	m.targetGenerations[id]++
	m.mu.Unlock()
	m.signal()
}
