package store

import (
	"context"
	"time"
)

func cloneJoinCode(v *NodeJoinCode) *NodeJoinCode {
	c := *v
	if v.UsedAt != nil {
		t := *v.UsedAt
		c.UsedAt = &t
	}
	if v.RevokedAt != nil {
		t := *v.RevokedAt
		c.RevokedAt = &t
	}
	return &c
}
func (m *MemoryStore) CreateNodeJoinCode(_ context.Context, v *NodeJoinCode) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.nodeJoinCodes[v.Hash]; ok {
		return ErrAlreadyExists
	}
	copy := cloneJoinCode(v)
	if copy.CreatedAt.IsZero() {
		copy.CreatedAt = time.Now().UTC()
	}
	m.nodeJoinCodes[v.Hash] = copy
	return nil
}
func (m *MemoryStore) ListNodeJoinCodes(_ context.Context) ([]NodeJoinCode, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]NodeJoinCode, 0, len(m.nodeJoinCodes))
	for _, v := range m.nodeJoinCodes {
		out = append(out, *cloneJoinCode(v))
	}
	return out, nil
}
func (m *MemoryStore) RevokeNodeJoinCode(_ context.Context, h string, now time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := m.nodeJoinCodes[h]
	if v == nil {
		return ErrNotFound
	}
	v.RevokedAt = &now
	return nil
}
func (m *MemoryStore) ConsumeNodeJoinCode(_ context.Context, h string, nodeID string, now time.Time) (*NodeJoinCode, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := m.nodeJoinCodes[h]
	if v == nil || v.UsedAt != nil || v.RevokedAt != nil || !v.ExpiresAt.After(now) {
		return nil, ErrNotFound
	}
	v.UsedAt = &now
	v.UsedNodeID = nodeID
	return cloneJoinCode(v), nil
}
func (m *MemoryStore) RecordNodeJoinFailure(_ context.Context, key string, threshold int, now, lockUntil time.Time) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nodeJoinFailures[key]++
	n := m.nodeJoinFailures[key]
	if n >= threshold {
		m.nodeJoinFailures[key] = threshold
		m.nodeJoinLocks[key] = lockUntil
	}
	return n, nil
}
func (m *MemoryStore) NodeJoinLocked(_ context.Context, key string, now time.Time) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.nodeJoinLocks[key].After(now), nil
}

func (m *MemoryStore) AllocateNodeRuntimeTunnelRange(_ context.Context, nodeID string) (NodeRuntimeTunnelRange, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if allocated, ok := m.nodeTunnelRanges[nodeID]; ok {
		return allocated, nil
	}
	start := 9500
	for _, allocated := range m.nodeTunnelRanges {
		if allocated.End >= start {
			start = allocated.End + 1
		}
	}
	const width = 15
	if start+width-1 > 65535 {
		return NodeRuntimeTunnelRange{}, ErrNodeTunnelRangeExhausted
	}
	allocated := NodeRuntimeTunnelRange{Start: start, End: start + width - 1}
	m.nodeTunnelRanges[nodeID] = allocated
	return allocated, nil
}
