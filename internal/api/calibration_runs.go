package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
	"vram-governor/internal/wsproto"
)

type calibrationRunRequest struct {
	NodeID         string   `json:"node_id"`
	AcceleratorIDs []string `json:"accelerator_ids"`
	Models         []string `json:"models"`
	PromptTokens   []int    `json:"prompt_tokens"`
	OutputTokens   int      `json:"output_tokens"`
	Slots          []int    `json:"slots"`
	Speckv         bool     `json:"speckv"`
	KVTypes        []string `json:"kv_types"`
	Draft          bool     `json:"draft"`
	BudgetSeconds  int      `json:"budget_seconds"`
	Apply          bool     `json:"apply"`
}

type managedCalibrationRun struct {
	CalibrationRun
	NodeID             string                `json:"node_id"`
	Request            calibrationRunRequest `json:"request"`
	CommandID          string                `json:"-"`
	RequestFingerprint string                `json:"-"`
}

// The run manager is a cache; lifecycle snapshots are durable audit events.
var calibrationRunState = struct {
	sync.Mutex
	active      map[string]managedCalibrationRun
	history     map[string][]managedCalibrationRun
	idempotency map[string]calibrationRunIdempotency
}{active: map[string]managedCalibrationRun{}, history: map[string][]managedCalibrationRun{}, idempotency: map[string]calibrationRunIdempotency{}}

type calibrationRunIdempotency struct{ RunID, Fingerprint string }

func (s *Server) handleCalibrationRuns(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	switch r.Method {
	case http.MethodPost:
		s.createCalibrationRun(w, r)
	case http.MethodGet:
		s.listCalibrationRuns(w, r)
	case http.MethodDelete:
		s.cancelCalibrationRun(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) createCalibrationRun(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}
	var req calibrationRunRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&req); err != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid JSON: " + err.Error()})
		return
	}
	if err := validateCalibrationRunRequest(req); err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		writeJSON(w, 400, map[string]string{"error": "Idempotency-Key is required"})
		return
	}
	node, err := s.nodes.GetNode(r.Context(), req.NodeID)
	if err != nil {
		if err == store.ErrNotFound {
			writeJSON(w, 404, map[string]string{"error": "node not found"})
		} else {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
		}
		return
	}
	s.nodeConnMu.RLock()
	_, connected := s.nodeConnections[req.NodeID]
	s.nodeConnMu.RUnlock()
	if !connected || node.Observed.Connectivity != domain.ConnectivityConnected {
		writeJSON(w, 409, map[string]string{"error": "node is not connected"})
		return
	}
	accelerators := map[string]bool{}
	for _, a := range node.Accelerators {
		accelerators[a.ID] = true
	}
	reservations, hasReservations := s.workloadStore.(store.AcceleratorReservationStore)
	if !hasReservations {
		writeJSON(w, 503, map[string]string{"error": "accelerator reservation status is unavailable"})
		return
	}
	for _, id := range req.AcceleratorIDs {
		if !accelerators[id] {
			writeJSON(w, 400, map[string]string{"error": "accelerator does not belong to node: " + id})
			return
		}
		if hasReservations {
			reservation, e := reservations.GetAcceleratorReservation(r.Context(), id)
			if e == nil && !allowedCalibrationReservation(reservation.Uses) {
				owner := strings.ToLower(strings.TrimSpace(reservation.ReservedFor))
				writeJSON(w, 409, map[string]string{"error": "accelerator is reserved for " + owner + ": " + id, "reason": "reserved_for_" + owner})
				return
			}
			if e != nil && e != store.ErrNotFound {
				writeJSON(w, 503, map[string]string{"error": "accelerator reservation status is unavailable"})
				return
			}
		}
	}
	if s.workloads != nil {
		offeredByCard := map[string]map[string]bool{}
		for _, id := range req.AcceleratorIDs {
			offeredByCard[id] = map[string]bool{}
			for _, model := range offeredAcceleratorModels(s.workloads.Targets(), id) {
				offeredByCard[id][model] = true
			}
		}
		for _, model := range req.Models {
			for _, id := range req.AcceleratorIDs {
				if !offeredByCard[id][model] {
					writeJSON(w, 400, map[string]string{"error": "model is not offered by accelerator: " + model, "accelerator_id": id})
					return
				}
			}
		}
	} else {
		writeJSON(w, 503, map[string]string{"error": "node model advertisements are unavailable"})
		return
	}
	if len(s.commandSecret) < 16 {
		writeJSON(w, 503, map[string]string{"error": "node command signing is not configured"})
		return
	}
	canonical, _ := json.Marshal(req)
	digest := sha256.Sum256(canonical)
	fingerprint := hex.EncodeToString(digest[:])
	idem := req.NodeID + "\x00" + key
	calibrationRunState.Lock()
	if previous, found := calibrationRunState.idempotency[idem]; found {
		if previous.Fingerprint == fingerprint {
			calibrationRunState.Unlock()
			writeJSON(w, 202, map[string]string{"run_id": previous.RunID})
			return
		}
		calibrationRunState.Unlock()
		writeJSON(w, 409, map[string]string{"error": "idempotency key conflicts with a different calibration run"})
		return
	}
	if active, found := calibrationRunState.active[req.NodeID]; found && active.Outcome == "running" {
		calibrationRunState.Unlock()
		writeJSON(w, 409, map[string]string{"error": "node already has an active calibration run", "run_id": active.RunID})
		return
	}
	runID := newCommandID()
	now := time.Now().UTC()
	args := map[string]any{"run_id": runID, "accelerator_ids": req.AcceleratorIDs, "models": req.Models, "prompt_tokens": req.PromptTokens, "output_tokens": req.OutputTokens, "slots": req.Slots, "speckv": req.Speckv, "kv_types": req.KVTypes, "draft": req.Draft, "budget_seconds": req.BudgetSeconds, "apply": req.Apply}
	command := &domain.NodeCommand{ID: newCommandID(), IdempotencyKey: key, NodeID: req.NodeID, Command: "calibration.run", Args: args, IssuedBy: principal.ID, Status: domain.NodeCommandQueued, CreatedAt: now, ExpiresAt: now.Add(2 * time.Minute), UpdatedAt: now}
	signature, e := wsproto.SignCommand(nodeCommandPayload(command), s.commandSecret)
	if e != nil {
		calibrationRunState.Unlock()
		writeJSON(w, 500, map[string]string{"error": e.Error()})
		return
	}
	command.Signature = signature
	stored, created, e := s.workloadStore.CreateNodeCommand(r.Context(), command)
	if e != nil {
		calibrationRunState.Unlock()
		writeJSON(w, 500, map[string]string{"error": e.Error()})
		return
	}
	if !created {
		calibrationRunState.Unlock()
		writeJSON(w, 409, map[string]string{"error": "idempotency key is already in use"})
		return
	}
	managed := managedCalibrationRun{CalibrationRun: CalibrationRun{RunID: runID, StartedAt: now, Trigger: "admin", Cards: append([]string(nil), req.AcceleratorIDs...), Outcome: "running"}, NodeID: req.NodeID, Request: req, CommandID: stored.ID}
	managed.RequestFingerprint = fingerprint
	if err := s.persistCalibrationRun(r.Context(), managed); err != nil {
		calibrationRunState.Unlock()
		writeJSON(w, 503, map[string]string{"error": "calibration run could not be persisted"})
		return
	}
	calibrationRunState.active[req.NodeID] = managed
	calibrationRunState.idempotency[idem] = calibrationRunIdempotency{RunID: runID, Fingerprint: fingerprint}
	if s.workloads != nil {
		s.workloads.SetCalibrationHold(req.NodeID, "calibration:"+runID)
	}
	calibrationRunState.Unlock()
	s.appendNodeCommandAudit(r.Context(), principal.ID, stored, "calibration.run.created", "info")
	_ = s.sendNodeCommand(r.Context(), stored)
	writeJSON(w, 202, map[string]string{"run_id": runID})
}

func validateCalibrationRunRequest(req calibrationRunRequest) error {
	if strings.TrimSpace(req.NodeID) == "" {
		return fmt.Errorf("node_id is required")
	}
	if len(req.AcceleratorIDs) == 0 || len(req.AcceleratorIDs) > 32 {
		return fmt.Errorf("accelerator_ids must contain 1 to 32 ids")
	}
	if len(req.Models) == 0 || len(req.Models) > 8 {
		return fmt.Errorf("models must contain 1 to 8 models")
	}
	if len(req.PromptTokens) == 0 || len(req.PromptTokens) > 16 {
		return fmt.Errorf("prompt_tokens must contain 1 to 16 values")
	}
	if req.OutputTokens < 1 || req.OutputTokens > 32768 {
		return fmt.Errorf("output_tokens must be between 1 and 32768")
	}
	if len(req.Slots) > 32 {
		return fmt.Errorf("slots may contain at most 32 values")
	}
	if len(req.KVTypes) == 0 || len(req.KVTypes) > 14 {
		return fmt.Errorf("kv_types must contain 1 to 14 values")
	}
	if req.BudgetSeconds < 1 || req.BudgetSeconds > 4*60*60 {
		return fmt.Errorf("budget_seconds must be between 1 and 14400")
	}
	for _, list := range [][]string{req.AcceleratorIDs, req.Models, req.KVTypes} {
		seen := map[string]bool{}
		for _, v := range list {
			if strings.TrimSpace(v) == "" || seen[v] {
				return fmt.Errorf("list values must be nonempty and unique")
			}
			seen[v] = true
		}
	}
	for _, n := range req.PromptTokens {
		if n < 1 || n > 131072 {
			return fmt.Errorf("prompt token values must be between 1 and 131072")
		}
	}
	for _, n := range req.Slots {
		if n < 1 || n > 128 {
			return fmt.Errorf("slot values must be between 1 and 128")
		}
	}
	for _, v := range req.KVTypes {
		if !map[string]bool{"f16": true, "bf16": true, "q8_0": true, "q4_0": true, "q5_0": true, "q4_1": true, "q5_1": true}[v] {
			return fmt.Errorf("unsupported KV cache type: %s", v)
		}
	}
	return nil
}

func (s *Server) listCalibrationRuns(w http.ResponseWriter, r *http.Request) {
	nodeID := strings.TrimSpace(r.URL.Query().Get("node_id"))
	if nodeID == "" {
		writeJSON(w, 400, map[string]string{"error": "node_id is required"})
		return
	}
	calibrationRunState.Lock()
	active, ok := calibrationRunState.active[nodeID]
	history := append([]managedCalibrationRun{}, calibrationRunState.history[nodeID]...)
	calibrationRunState.Unlock()
	s.loadCalibrationRunState(r.Context(), nodeID)
	for _, progress := range s.calibrationSnapshot(nodeID) {
		calibrationRunState.Lock()
		prior, hadPrior := calibrationRunState.active[nodeID]
		calibrationRunState.Unlock()
		recordManagedCalibrationProgress(nodeID, progress)
		if hadPrior && prior.RunID == progress.RunID && progress.Outcome != "running" {
			calibrationRunState.Lock()
			completed := calibrationRunState.history[nodeID]
			var row managedCalibrationRun
			if len(completed) > 0 {
				row = completed[len(completed)-1]
			}
			calibrationRunState.Unlock()
			if row.RunID == progress.RunID {
				_ = s.persistCalibrationRun(r.Context(), row)
			}
			if s.workloads != nil {
				s.workloads.SetCalibrationHold(nodeID, "")
			}
		}
	}
	calibrationRunState.Lock()
	active, ok = calibrationRunState.active[nodeID]
	history = append([]managedCalibrationRun{}, calibrationRunState.history[nodeID]...)
	calibrationRunState.Unlock()
	var current any
	if ok {
		current = active
	}
	writeJSON(w, 200, map[string]any{"active": current, "history": history})
}

func (s *Server) cancelCalibrationRun(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}
	runID := r.PathValue("run_id")
	calibrationRunState.Lock()
	var active managedCalibrationRun
	found := false
	for nodeID, row := range calibrationRunState.active {
		if row.RunID == runID {
			active = row
			active.NodeID = nodeID
			found = true
			break
		}
	}
	if !found {
		calibrationRunState.Unlock()
		writeJSON(w, 404, map[string]string{"error": "active calibration run not found"})
		return
	}
	if r.Header.Get("Idempotency-Key") == "" {
		calibrationRunState.Unlock()
		writeJSON(w, 400, map[string]string{"error": "Idempotency-Key is required"})
		return
	}
	command := &domain.NodeCommand{ID: newCommandID(), IdempotencyKey: r.Header.Get("Idempotency-Key"), NodeID: active.NodeID, Command: "calibration.cancel", Args: map[string]any{"run_id": runID}, IssuedBy: principal.ID, Status: domain.NodeCommandQueued, CreatedAt: time.Now().UTC(), ExpiresAt: time.Now().UTC().Add(2 * time.Minute), UpdatedAt: time.Now().UTC()}
	sig, err := wsproto.SignCommand(nodeCommandPayload(command), s.commandSecret)
	if err != nil {
		calibrationRunState.Unlock()
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	command.Signature = sig
	stored, created, err := s.workloadStore.CreateNodeCommand(r.Context(), command)
	if err != nil || !created {
		calibrationRunState.Unlock()
		writeJSON(w, 409, map[string]string{"error": "cancel command could not be recorded"})
		return
	}
	if s.workloads != nil {
		s.workloads.SetCalibrationHold(active.NodeID, "calibration:"+runID)
	}
	calibrationRunState.Unlock()
	s.appendNodeCommandAudit(r.Context(), principal.ID, stored, "calibration.run.cancelled", "warning")
	_ = s.sendNodeCommand(r.Context(), stored)
	writeJSON(w, 202, map[string]string{"run_id": runID, "state": "cancelling"})
}

func recordManagedCalibrationProgress(nodeID string, run CalibrationRun) {
	calibrationRunState.Lock()
	defer calibrationRunState.Unlock()
	row, ok := calibrationRunState.active[nodeID]
	if !ok || row.RunID != run.RunID {
		return
	}
	row.CalibrationRun = run
	row.NodeID = nodeID
	if run.Outcome != "running" {
		if row.FinishedAt == nil {
			now := time.Now().UTC()
			row.FinishedAt = &now
		}
		delete(calibrationRunState.active, nodeID)
		history := append(calibrationRunState.history[nodeID], row)
		if len(history) > 20 {
			history = history[len(history)-20:]
		}
		calibrationRunState.history[nodeID] = history
	} else {
		calibrationRunState.active[nodeID] = row
	}
}

func allowedCalibrationReservation(uses []string) bool {
	if len(uses) == 0 {
		return true
	}
	for _, use := range uses {
		if strings.ToLower(strings.TrimSpace(use)) == "llm" {
			return true
		}
	}
	return false
}

func (s *Server) persistCalibrationRun(ctx context.Context, row managedCalibrationRun) error {
	payload, err := json.Marshal(row)
	if err != nil {
		return err
	}
	state := row.Outcome
	if state == "running" {
		state = "active"
	}
	return s.workloadStore.AppendAuditEvent(ctx, &domain.AuditEvent{ID: "calrun-" + row.RunID + "-" + state, Timestamp: time.Now().UTC(), OwnerID: "calibration-runs", Type: "calibration.run", Severity: "info", Payload: payload})
}

func (s *Server) loadCalibrationRunState(ctx context.Context, nodeID string) {
	events, err := s.workloadStore.ListAuditEvents(ctx, "calibration-runs", 1000)
	if err != nil {
		return
	}
	sort.Slice(events, func(i, j int) bool { return events[i].Timestamp.Before(events[j].Timestamp) })
	calibrationRunState.Lock()
	defer calibrationRunState.Unlock()
	for _, event := range events {
		if event.Type != "calibration.run" {
			continue
		}
		var row managedCalibrationRun
		if json.Unmarshal(event.Payload, &row) != nil || row.NodeID != nodeID || row.RunID == "" {
			continue
		}
		if row.Outcome == "running" {
			if current, ok := calibrationRunState.active[nodeID]; !ok || row.StartedAt.After(current.StartedAt) {
				calibrationRunState.active[nodeID] = row
				if s.workloads != nil {
					s.workloads.SetCalibrationHold(nodeID, "calibration:"+row.RunID)
				}
			}
		} else {
			if active, ok := calibrationRunState.active[nodeID]; ok && active.RunID == row.RunID {
				delete(calibrationRunState.active, nodeID)
			}
			h := calibrationRunState.history[nodeID]
			found := false
			for _, prior := range h {
				if prior.RunID == row.RunID {
					found = true
					break
				}
			}
			if !found {
				h = append(h, row)
				if len(h) > 50 {
					h = h[len(h)-50:]
				}
				calibrationRunState.history[nodeID] = h
			}
		}
	}
}

func calibrationRunModels(targets []workloads.Target, nodeID string) []string {
	set := map[string]bool{}
	for _, t := range targets {
		if t.NodeID == nodeID && t.Adapter == "llamacpp" {
			for _, m := range t.Models {
				set[m] = true
			}
		}
	}
	out := make([]string, 0, len(set))
	for m := range set {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}
