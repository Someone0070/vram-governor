package api

import (
	"encoding/json"
	"net/http"
	"time"

	"vram-governor/internal/planner"
	"vram-governor/internal/wsproto"
)

func (s *Server) observeDisk(inv wsproto.DiskInventoryPayload) {
	// Receipt time is authoritative for freshness; authenticated node binding is
	// checked by the websocket session before this method is entered.
	inv.At = time.Now().UTC()
	s.telemetryMu.Lock()
	if s.diskReports == nil {
		s.diskReports = map[string]wsproto.DiskInventoryPayload{}
	}
	s.diskReports[inv.NodeID] = inv
	s.telemetryMu.Unlock()
	if s.workloads != nil {
		s.workloads.ObserveDisk(inv)
	}
}
func (s *Server) handleAdminDisk(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	nodes, e := s.nodes.ListNodes(r.Context())
	if e != nil {
		writeJSON(w, 503, map[string]string{"error": "disk inventory unavailable"})
		return
	}
	s.telemetryMu.RLock()
	defer s.telemetryMu.RUnlock()
	out := []map[string]any{}
	for _, node := range nodes {
		inv, known := s.diskReports[node.ID]
		actions := []planner.Action{}
		for _, a := range s.diskPlan.Actions {
			if a.NodeID == node.ID && (a.Kind == "fetch" || a.Kind == "evict") {
				actions = append(actions, a)
			}
		}
		reason := ""
		if known && !inv.InstanceGateway {
			reason = "node cannot start instances: no instance gateway configured"
		}
		out = append(out, map[string]any{"node_id": node.ID, "inventory": inv, "stale": !known || time.Since(inv.At) > 30*time.Second, "planned_actions": actions, "instance_status": reason})
	}
	mode := "shadow"
	if s.workloads != nil {
		mode = s.workloads.DiskMode()
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, map[string]any{"disk_mode": mode, "nodes": out})
}

const (
	diskReplanInterval       = 30 * time.Second
	diskShadowReplanInterval = 5 * time.Minute
)

func (s *Server) diskLoop() {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	sent := map[string]string{}
	at := map[string]time.Time{}
	var desired map[string]wsproto.DiskSync
	var plannedAt time.Time
	for {
		select {
		case <-s.recoveryCtx.Done():
			return
		case <-ticker.C:
		}
		if s.workloads == nil {
			continue
		}
		// The disk plan search cost ~27% of controller CPU at a 3 s cadence
		// (2026-11-22). Which files a node keeps changes slowly: replan every
		// diskReplanInterval and keep renewing the 30 s leases from that plan.
		interval := diskReplanInterval
		if s.workloads.DiskMode() != "live" {
			// shadow/off send no fetches or evictions: the plan only feeds the
			// status page, and one search costs seconds of CPU on a deep queue
			interval = diskShadowReplanInterval
		}
		if plannedAt.IsZero() || time.Since(plannedAt) >= interval {
			s.telemetryMu.RLock()
			hints := map[string]wsproto.WarmHintPayload{}
			for n, h := range s.ramHints {
				hints[n] = h
			}
			s.telemetryMu.RUnlock()
			next, plan, e := s.workloads.DiskPlans(s.recoveryCtx, hints)
			if e != nil {
				continue
			}
			desired, plannedAt = next, time.Now()
			s.telemetryMu.Lock()
			s.diskPlan = plan
			s.telemetryMu.Unlock()
		}
		s.nodeConnMu.RLock()
		connections := map[string]*nodeConnection{}
		for n, c := range s.nodeConnections {
			connections[n] = c
		}
		s.nodeConnMu.RUnlock()
		for node, c := range connections {
			if !c.registered.Load() {
				continue
			}
			sync := desired[node]
			sync.LeaseSeconds = 30
			sync = s.workloads.DiskDispatch(sync)
			b, _ := json.Marshal(sync)
			key := string(b)
			now := time.Now().UTC()
			if sent[node] == key && now.Sub(at[node]) < 10*time.Second {
				continue
			}
			if len(s.commandSecret) < 16 {
				continue
			}
			// Desired-state leases are idempotent and short-lived. Recovery never
			// replays an obsolete fetch list from the generic mutation journal.
			command := wsproto.CommandPayload{ID: "disk-sync:" + newCommandID(), IdempotencyKey: newCommandID(), NodeID: node, Command: "disk_sync", IssuedAt: now, ExpiresAt: now.Add(15 * time.Second)}
			_ = json.Unmarshal(b, &command.Args)
			var e error
			command.Signature, e = wsproto.SignCommand(command, s.commandSecret)
			if e != nil {
				continue
			}
			payload, _ := json.Marshal(command)
			if e = s.writeCurrentNodeConnection(s.recoveryCtx, node, c, wsproto.Envelope{Type: wsproto.MsgCommand, Time: now, Payload: payload}); e == nil {
				sent[node] = key
				at[node] = now
			}
		}
	}
}
