package api

import (
	"encoding/json"
	"strings"
	"time"

	"vram-governor/internal/wsproto"
)

// warmHintLoop tells each connected node which models have work queued for
// it, so the node's RAM keeper pins their files before the jobs start. Sent
// when the list changes, and every minute so a reconnected node catches up.
func (s *Server) warmHintLoop() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	sent := map[string]string{}
	sentAt := map[string]time.Time{}
	for {
		select {
		case <-s.recoveryCtx.Done():
			return
		case <-ticker.C:
		}
		if s.workloads == nil {
			continue
		}
		hints := s.workloads.QueuedModelsByNode(s.recoveryCtx)
		s.nodeConnMu.RLock()
		connections := make(map[string]*nodeConnection, len(s.nodeConnections))
		for id, connection := range s.nodeConnections {
			connections[id] = connection
		}
		s.nodeConnMu.RUnlock()
		now := time.Now().UTC()
		for nodeID, connection := range connections {
			if !connection.registered.Load() {
				continue // the agent expects the register ack first
			}
			models := hints[nodeID]
			key := strings.Join(models, "\x00")
			if key == sent[nodeID] && now.Sub(sentAt[nodeID]) < time.Minute {
				continue
			}
			payload, _ := json.Marshal(wsproto.WarmHintPayload{Models: append([]string{}, models...), At: now})
			if err := s.writeCurrentNodeConnection(s.recoveryCtx, nodeID, connection, wsproto.Envelope{Type: wsproto.MsgWarmHint, Time: now, Payload: payload}); err != nil {
				continue
			}
			sent[nodeID], sentAt[nodeID] = key, now
		}
	}
}
