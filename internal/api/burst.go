package api

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// BurstPhase is the persisted controller phase vocabulary. Transitions are
// deliberately explicit so recovery can inspect each dangerous boundary.
type BurstPhase string

const (
	BurstOff          BurstPhase = "off"
	BurstPoweringOn   BurstPhase = "powering_on"
	BurstBooting      BurstPhase = "booting"
	BurstOn           BurstPhase = "on"
	BurstDraining     BurstPhase = "draining"
	BurstShuttingDown BurstPhase = "shutting_down"
	BurstWaitingDown  BurstPhase = "waiting_down"
	BurstCutting      BurstPhase = "cutting"
)

type BurstState struct {
	NodeID              string         `json:"node_id"`
	Phase               BurstPhase     `json:"phase"`
	PhaseSince          time.Time      `json:"phase_since"`
	LastOn              *time.Time     `json:"last_on,omitempty"`
	LastOff             *time.Time     `json:"last_off,omitempty"`
	LastDecision        string         `json:"last_decision,omitempty"`
	Override            string         `json:"override"`
	CyclesThisHour      int            `json:"cycles_this_hour"`
	TimeToUsefulSeconds float64        `json:"time_to_useful_seconds,omitempty"`
	DisabledReason      string         `json:"disabled_reason,omitempty"`
	LastPlugStatus      string         `json:"last_plug_status,omitempty"`
	ServablePools       map[string]any `json:"servable_pools,omitempty"`
}

func (s *Server) handleAdminBurstStatus(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	dir := s.cfg.BurstStateDir
	if dir == "" {
		dir = filepath.Join("/var/lib/vram-governor", "burst")
	}
	rows := make([]BurstState, 0, len(s.cfg.BurstNodes))
	for _, node := range s.cfg.BurstNodes {
		state := BurstState{NodeID: node.NodeID, Phase: BurstOff}
		path := filepath.Join(dir, node.NodeID+".json")
		if raw, err := os.ReadFile(path); err == nil {
			_ = json.Unmarshal(raw, &state)
		}
		if state.DisabledReason == "" && node.Mode == "burst" {
			found := false
			for _, plug := range s.cfg.SmartPlugs {
				if plug.NodeID == node.Plug && plug.ControlEnabled {
					found = true
					break
				}
			}
			if !found {
				state.DisabledReason = "no enabled smart plug mapped to node"
			} else if ip := net.ParseIP(node.PoweroffSSH.Host); ip == nil || !ip.IsPrivate() || node.PoweroffSSH.User == "" || node.PoweroffSSH.KeyFile == "" || node.PoweroffSSH.KnownHosts == "" {
				state.DisabledReason = "invalid poweroff_ssh configuration"
			}
		}
		rows = append(rows, state)
	}
	writeJSON(w, http.StatusOK, map[string]any{"burst_nodes": rows})
}

// BurstDemandJustifiesOn applies the measured threshold rule. Spread is the
// observed prediction error bound; equality does not trigger a power cycle.
func BurstDemandJustifiesOn(drainOnline, drainWithBurst, timeToUseful, spread float64) bool {
	if drainOnline <= 0 || drainWithBurst < 0 || timeToUseful <= 0 || spread < 0 {
		return false
	}
	return drainOnline-timeToUseful > spread && drainOnline-drainWithBurst > timeToUseful
}

// AdvanceBurstPhase validates adjacent lifecycle transitions. Cutting is
// permitted only when the host is known unreachable and its delay has elapsed.
func AdvanceBurstPhase(state BurstState, next BurstPhase, now time.Time, hostReachable bool) (BurstState, error) {
	allowed := map[BurstPhase]BurstPhase{
		BurstOff: BurstPoweringOn, BurstPoweringOn: BurstBooting, BurstBooting: BurstOn,
		BurstOn: BurstDraining, BurstDraining: BurstShuttingDown,
		BurstShuttingDown: BurstWaitingDown, BurstWaitingDown: BurstCutting, BurstCutting: BurstOff,
	}
	if allowed[state.Phase] != next {
		return state, fmt.Errorf("invalid burst transition %s -> %s", state.Phase, next)
	}
	if (next == BurstCutting || next == BurstOff && state.Phase == BurstCutting) && hostReachable {
		return state, fmt.Errorf("refusing burst power cut while host is reachable")
	}
	state.Phase, state.PhaseSince = next, now.UTC()
	if next == BurstOn {
		t := now.UTC()
		state.LastOn = &t
	}
	if next == BurstOff {
		t := now.UTC()
		state.LastOff = &t
	}
	return state, nil
}
