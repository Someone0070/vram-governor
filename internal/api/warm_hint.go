package api

import (
	"encoding/json"
	"time"

	"vram-governor/internal/wsproto"
)

// warmHintLoop sends each node the expected value of retaining model files
// and the RAM held by paused streams. Sent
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
		now := time.Now().UTC()
		hints, err := s.workloads.RAMHints(s.recoveryCtx, now, s.ramModelSizes())
		if err != nil {
			s.log.Warn("RAM demand unavailable", "error", err)
			continue
		}
		s.nodeConnMu.RLock()
		connections := make(map[string]*nodeConnection, len(s.nodeConnections))
		for id, connection := range s.nodeConnections {
			connections[id] = connection
		}
		s.nodeConnMu.RUnlock()
		for nodeID, connection := range connections {
			if !connection.registered.Load() {
				continue // the agent expects the register ack first
			}
			hint, ok := hints[nodeID]
			if !ok {
				hint = wsproto.WarmHintPayload{At: now}
			}
			hint.At = now
			keyHint := hint
			keyHint.At = time.Time{}
			keyBytes, _ := json.Marshal(keyHint)
			key := string(keyBytes)
			if key == sent[nodeID] && now.Sub(sentAt[nodeID]) < time.Minute {
				continue
			}
			payload, _ := json.Marshal(hint)
			if err := s.writeCurrentNodeConnection(s.recoveryCtx, nodeID, connection, wsproto.Envelope{Type: wsproto.MsgWarmHint, Time: now, Payload: payload}); err != nil {
				continue
			}
			s.telemetryMu.Lock()
			if s.ramHints == nil {
				s.ramHints = map[string]wsproto.WarmHintPayload{}
			}
			s.ramHints[nodeID] = hint
			s.telemetryMu.Unlock()
			sent[nodeID], sentAt[nodeID] = key, now
		}
	}
}
