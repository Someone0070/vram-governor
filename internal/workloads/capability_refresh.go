package workloads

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
