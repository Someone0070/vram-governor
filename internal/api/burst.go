package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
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

type nodePowerCapabilities struct {
	NodeID                string             `json:"node_id"`
	NodeName              string             `json:"node_name"`
	PlugConfigured        bool               `json:"plug_configured"`
	PlugControlEnabled    bool               `json:"plug_control_enabled"`
	PoweroffSSHConfigured bool               `json:"poweroff_ssh_configured"`
	PoweroffSSHRestart    bool               `json:"poweroff_ssh_restart"`
	PlugCutDelaySeconds   int                `json:"plug_cut_delay_seconds"`
	IdleOffSeconds        int                `json:"idle_off_seconds"`
	BurstMode             string             `json:"burst_mode"`
	DisabledReason        string             `json:"disabled_reason,omitempty"`
	RunningJobs           int                `json:"running_jobs"`
	State                 BurstState         `json:"state"`
	HangRecovery          HangRecoveryStatus `json:"hang_recovery"`
	ControllerHost        bool               `json:"-"`
}

type HangRecoveryStatus struct {
	Enabled             bool       `json:"enabled"`
	Phase               string     `json:"phase"`
	LastCycle           *time.Time `json:"last_cycle,omitempty"`
	AttemptsInWindow    int        `json:"attempts_in_window"`
	Reason              string     `json:"reason,omitempty"`
	MissingAccelerators []string   `json:"missing_accelerators,omitempty"`
}

func hangRecoveryStatus(plug SmartPlugConfig) HangRecoveryStatus {
	r := plug.HangRecovery
	reason := r.DisabledReason
	if r.Enabled && !plug.ControlEnabled {
		reason = "hang recovery requires control_enabled: true"
	}
	if r.Enabled && plug.PowersController {
		reason = "hang recovery is forbidden because this plug powers the controller"
	}
	enabled := r.Enabled && reason == ""
	phase := "disabled"
	if enabled {
		phase = "monitoring"
	}
	return HangRecoveryStatus{Enabled: enabled, Phase: phase, Reason: reason}
}

func isControllerHost(cfg *Config, nodeID string) bool {
	plugNode := nodeID
	for _, node := range cfg.BurstNodes {
		if node.NodeID == nodeID && node.Plug != "" {
			plugNode = node.Plug
		}
	}
	for _, plug := range cfg.SmartPlugs {
		if (plug.NodeID == nodeID || plug.NodeID == plugNode) && plug.PowersController {
			return true
		}
	}
	return false
}

func (s *Server) nodePowerInfo(r *http.Request) (nodePowerCapabilities, error) {
	id := r.PathValue("id")
	var nodeCfg *BurstNodeConfig
	for i := range s.cfg.BurstNodes {
		if s.cfg.BurstNodes[i].NodeID == id {
			nodeCfg = &s.cfg.BurstNodes[i]
			break
		}
	}
	node, err := s.nodes.GetNode(r.Context(), id)
	if err != nil {
		return nodePowerCapabilities{}, err
	}
	info := nodePowerCapabilities{NodeID: id, NodeName: node.Name, BurstMode: "always_on"}
	if nodeCfg == nil {
		info.DisabledReason = "no power configuration for this node"
		for _, plug := range s.cfg.SmartPlugs {
			if plug.NodeID == id {
				info.PlugConfigured = true
				info.PlugControlEnabled = plug.ControlEnabled
				info.HangRecovery = hangRecoveryStatus(plug)
				break
			}
		}
		phase := BurstOff
		if node.Observed.Connectivity == domain.ConnectivityConnected {
			phase = BurstOn
		} else if node.Observed.Connectivity == domain.ConnectivitySuspect {
			phase = BurstBooting
		}
		info.State = BurstState{NodeID: id, Phase: phase, PhaseSince: node.Observed.LastHeartbeat, DisabledReason: info.DisabledReason}
		if recovery := s.hangRecovery(id); recovery != nil {
			state := recovery.State()
			info.HangRecovery = HangRecoveryStatus{Enabled: state.Enabled, Phase: state.Phase, LastCycle: state.LastCycle, AttemptsInWindow: len(state.Attempts), Reason: state.Reason, MissingAccelerators: append([]string(nil), state.MissingAccelerators...)}
		}
		return info, nil
	}
	if nodeCfg.Mode == "burst" {
		info.BurstMode = "burst"
	} else {
		info.BurstMode = "always_on"
	}
	info.PlugCutDelaySeconds = nodeCfg.PlugCutDelaySeconds
	info.IdleOffSeconds = nodeCfg.IdleOffSeconds
	for _, plug := range s.cfg.SmartPlugs {
		if plug.NodeID == nodeCfg.Plug {
			info.PlugConfigured = true
			info.PlugControlEnabled = plug.ControlEnabled
			if !plug.ControlEnabled {
				info.DisabledReason = "smart plug control_enabled is false"
			}
			info.HangRecovery = hangRecoveryStatus(plug)
			break
		}
	}
	ip := net.ParseIP(nodeCfg.PoweroffSSH.Host)
	info.PoweroffSSHConfigured = ip != nil && ip.IsPrivate() && nodeCfg.PoweroffSSH.User != "" && nodeCfg.PoweroffSSH.KeyFile != "" && nodeCfg.PoweroffSSH.KnownHosts != ""
	info.PoweroffSSHRestart = info.PoweroffSSHConfigured && nodeCfg.PoweroffSSH.SupportsRestart
	info.ControllerHost = isControllerHost(s.cfg, id)
	controller := s.burstController(id)
	if recovery := s.hangRecovery(id); recovery != nil {
		state := recovery.State()
		info.HangRecovery = HangRecoveryStatus{Enabled: state.Enabled, Phase: state.Phase, LastCycle: state.LastCycle, AttemptsInWindow: len(state.Attempts), Reason: state.Reason, MissingAccelerators: append([]string(nil), state.MissingAccelerators...)}
	}
	info.State = BurstState{NodeID: id, Phase: BurstOff}
	if controller != nil {
		state := controller.State()
		if state.Mode != "" {
			info.BurstMode = state.Mode
		}
		info.State = BurstState{NodeID: state.NodeID, Phase: BurstPhase(state.Phase), PhaseSince: state.PhaseSince, LastOn: state.LastOn, LastOff: state.LastOff, LastDecision: state.LastDecision, Override: state.Override, CyclesThisHour: state.CyclesThisHour, TimeToUsefulSeconds: state.TimeToUsefulSeconds, DisabledReason: state.DisabledReason, LastPlugStatus: state.LastPlugStatus}
	}
	if info.DisabledReason == "" && info.BurstMode == "burst" && !info.PlugControlEnabled {
		info.DisabledReason = "burst mode requires an enabled smart plug"
	}
	if info.DisabledReason == "" && info.BurstMode == "burst" && !info.PoweroffSSHConfigured {
		info.DisabledReason = "burst mode requires valid poweroff_ssh configuration"
	}
	accelerators := make(map[string]bool, len(node.Accelerators))
	for _, accelerator := range node.Accelerators {
		accelerators[accelerator.ID] = true
	}
	jobs, err := s.workloads.ListRecentSummaries(r.Context(), 1000)
	if err != nil {
		return nodePowerCapabilities{}, err
	}
	for _, job := range jobs {
		if job.Status == domain.WorkloadRunning && job.Plan != nil && accelerators[job.Plan.AcceleratorID] {
			info.RunningJobs++
		}
	}
	return info, nil
}

func (s *Server) handleAdminNodePower(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	info, err := s.nodePowerInfo(r)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "node not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, info)
}

func (s *Server) handleAdminNodePowerAction(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}
	if strings.TrimSpace(r.Header.Get("Idempotency-Key")) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key is required"})
		return
	}
	var body struct {
		Action          string `json:"action"`
		Confirm         bool   `json:"confirm"`
		ConfirmNodeName string `json:"confirm_node_name"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if !body.Confirm {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "confirm must be true"})
		return
	}
	info, err := s.nodePowerInfo(r)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "node not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if body.Action == "plug_off" && body.ConfirmNodeName != info.NodeName {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "confirm_node_name must exactly match the node name"})
		return
	}
	switch body.Action {
	case "power_on", "plug_off":
		if !info.PlugControlEnabled {
			writeJSON(w, http.StatusConflict, map[string]string{"error": plugReason(info)})
			return
		}
	case "shutdown_soft_then_plug", "restart":
		if info.PlugConfigured && !info.PlugControlEnabled {
			writeJSON(w, http.StatusConflict, map[string]string{"error": plugReason(info)})
			return
		}
		if !info.PoweroffSSHConfigured {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "poweroff_ssh is not configured"})
			return
		}
		if body.Action == "restart" && !info.PoweroffSSHRestart {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "software restart is not enabled for this poweroff_ssh key"})
			return
		}
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "action must be power_on, shutdown_soft_then_plug, plug_off or restart"})
		return
	}
	if body.Action == "plug_off" && info.ControllerHost {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "refusing to cut power: this plug also powers the controller host (smart_plugs powers_controller)"})
		return
	}
	key := principal.ID + "\x00" + info.NodeID + "\x00" + r.Header.Get("Idempotency-Key")
	s.powerActionMu.Lock()
	defer s.powerActionMu.Unlock()
	if previous, exists := s.powerActions[key]; exists {
		if previous.Action != body.Action {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "Idempotency-Key was already used for a different power action"})
			return
		}
		if controller := s.burstController(info.NodeID); controller != nil {
			writeJSON(w, http.StatusAccepted, map[string]any{"node_id": info.NodeID, "action": body.Action, "state": controller.State()})
			return
		}
	}
	events, auditErr := s.workloadStore.ListAuditEvents(r.Context(), "", 1000)
	if auditErr != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "power action idempotency history is unavailable"})
		return
	}
	for _, event := range events {
		if event.Type != "node.power.action" || event.ActorID != principal.ID {
			continue
		}
		var prior struct {
			NodeID         string `json:"node_id"`
			Action         string `json:"action"`
			IdempotencyKey string `json:"idempotency_key"`
		}
		if json.Unmarshal(event.Payload, &prior) != nil || prior.NodeID != info.NodeID || prior.IdempotencyKey != r.Header.Get("Idempotency-Key") {
			continue
		}
		if prior.Action != body.Action {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "Idempotency-Key was already used for a different power action"})
			return
		}
		s.powerActions[key] = powerActionRecord{NodeID: info.NodeID, Action: body.Action}
		if controller := s.burstController(info.NodeID); controller != nil {
			writeJSON(w, http.StatusAccepted, map[string]any{"node_id": info.NodeID, "action": body.Action, "state": controller.State()})
			return
		}
	}
	controller := s.burstController(info.NodeID)
	if controller == nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "power controller is unavailable"})
		return
	}
	payload, _ := json.Marshal(map[string]any{"node_id": info.NodeID, "action": body.Action, "idempotency_key": r.Header.Get("Idempotency-Key")})
	if err := s.workloadStore.AppendAuditEvent(r.Context(), &domain.AuditEvent{ID: "evt-" + randomSecret()[:24], Timestamp: time.Now().UTC(), ActorID: principal.ID, OwnerID: principal.OwnerID, Type: "node.power.action", Severity: "warn", Payload: payload}); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "power action was not executed because the audit event could not be written"})
		return
	}
	if err := controller.ManualPower(r.Context(), body.Action); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	s.powerActions[key] = powerActionRecord{NodeID: info.NodeID, Action: body.Action}
	writeJSON(w, http.StatusAccepted, map[string]any{"node_id": info.NodeID, "action": body.Action, "state": controller.State()})
}

func plugReason(info nodePowerCapabilities) string {
	if info.PlugConfigured && !info.PlugControlEnabled {
		return "smart plug control_enabled is false; power controls are disabled"
	}
	return "no enabled smart plug is configured"
}

func (s *Server) handleAdminNodePowerMode(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}
	var body struct {
		Mode string `json:"mode"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if body.Mode != "burst" && body.Mode != "always_on" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "mode must be burst or always_on"})
		return
	}
	info, err := s.nodePowerInfo(r)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "node not found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if info.PlugConfigured && !info.PlugControlEnabled {
		writeJSON(w, http.StatusConflict, map[string]string{"error": plugReason(info)})
		return
	}
	if body.Mode == "burst" && !info.PlugControlEnabled {
		writeJSON(w, http.StatusConflict, map[string]string{"error": plugReason(info)})
		return
	}
	if body.Mode == "burst" && !info.PoweroffSSHConfigured {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "burst mode requires valid poweroff_ssh configuration"})
		return
	}
	controller := s.burstController(info.NodeID)
	if controller == nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "power controller is unavailable"})
		return
	}
	payload, _ := json.Marshal(map[string]any{"node_id": info.NodeID, "mode": body.Mode})
	if err := s.workloadStore.AppendAuditEvent(r.Context(), &domain.AuditEvent{ID: "evt-" + randomSecret()[:24], Timestamp: time.Now().UTC(), ActorID: principal.ID, OwnerID: principal.OwnerID, Type: "node.power.mode_changed", Severity: "info", Payload: payload}); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "power mode was not changed because audit write failed"})
		return
	}
	if err := controller.SetMode(r.Context(), body.Mode); err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"node_id": info.NodeID, "mode": body.Mode, "state": controller.State()})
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
	state.LastDecision = string(next)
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
