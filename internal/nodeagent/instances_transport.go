package nodeagent

import (
	"context"
	"github.com/coder/websocket"
	"strings"
	"vram-governor/internal/wsproto"
)

// Small frames keep a long-running probe history below the control-channel limit.
func sendInstanceSnapshot(ctx context.Context, conn *websocket.Conn, m *instanceManager) error {
	snapshot, ok := m.trySnapshot()
	if !ok {
		return nil
	}
	const batch = 16
	for start := 0; start < len(snapshot.Instances); start += batch {
		end := start + batch
		if end > len(snapshot.Instances) {
			end = len(snapshot.Instances)
		}
		part := wsproto.InstancesPayload{NodeID: snapshot.NodeID, Instances: snapshot.Instances[start:end]}
		selected := map[string]bool{}
		for _, r := range part.Instances {
			selected[r.ID] = true
		}
		for _, o := range snapshot.Observations {
			if selected[strings.TrimPrefix(o.TargetID, snapshot.NodeID+"-inst-")] {
				part.Observations = append(part.Observations, o)
			}
		}
		if err := sendEnvelope(ctx, conn, wsproto.MsgInstances, part); err != nil {
			return err
		}
	}
	return nil
}
func (m *instanceManager) acknowledgeObservations(ids []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	changed := false
	for _, id := range ids {
		if e := m.entries[id]; e != nil && e.Observation != nil && !e.ObservationAcked {
			e.ObservationAcked = true
			changed = true
		}
	}
	if changed {
		if err := m.saveLocked(); err != nil {
			m.initError = err
		}
	}
}
