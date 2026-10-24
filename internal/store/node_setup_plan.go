package store

import (
	"context"
	"encoding/json"
	"sort"
)

func cloneNodeSetupPlan(value *NodeSetupPlan) *NodeSetupPlan {
	if value == nil {
		return nil
	}
	copy := *value
	copy.Body = append(json.RawMessage(nil), value.Body...)
	return &copy
}

func (m *MemoryStore) CreateNodeSetupPlan(_ context.Context, value *NodeSetupPlan) (*NodeSetupPlan, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := value.NodeID + "\x00" + value.IdempotencyKey
	if current := m.nodeSetupPlans[key]; current != nil {
		return cloneNodeSetupPlan(current), false, nil
	}
	m.nodeSetupPlans[key] = cloneNodeSetupPlan(value)
	return cloneNodeSetupPlan(value), true, nil
}

func (m *MemoryStore) GetLatestNodeSetupPlan(_ context.Context, nodeID string) (*NodeSetupPlan, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	values := []*NodeSetupPlan{}
	for _, value := range m.nodeSetupPlans {
		if value.NodeID == nodeID {
			values = append(values, value)
		}
	}
	if len(values) == 0 {
		return nil, ErrNotFound
	}
	sort.Slice(values, func(i, j int) bool { return values[i].CreatedAt.After(values[j].CreatedAt) })
	return cloneNodeSetupPlan(values[0]), nil
}
