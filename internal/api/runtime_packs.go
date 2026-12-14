package api

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/wsproto"
)

// handleNodePackBundle serves the controller-configured bundle only to an
// authenticated node credential. It intentionally has no public URL or path
// selector; nodes can fetch only the single configured archive and manifest.
func (s *Server) handleNodePackBundle(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "node:report")
	if !ok {
		return
	}
	if p.Plane != "node" || p.NodeID == "" {
		http.Error(w, "node credential required", http.StatusForbidden)
		return
	}
	path := strings.TrimSpace(s.cfg.RuntimePackBundlePath)
	if path == "" {
		http.Error(w, "runtime pack bundle is not configured", http.StatusNotFound)
		return
	}
	manifest := path + ".sha256"
	if r.URL.Query().Get("manifest") == "1" {
		path = manifest
	}
	if filepath.Clean(path) != path {
		http.Error(w, "runtime pack bundle path is invalid", http.StatusInternalServerError)
		return
	}
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() {
		http.Error(w, "runtime pack bundle unavailable", http.StatusNotFound)
		return
	}
	w.Header().Set("Cache-Control", "private, no-store")
	http.ServeFile(w, r, path)
}

func (s *Server) handleNodeRuntimeRoutesIdle(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "node:report")
	if !ok {
		return
	}
	if p.Plane != "node" || p.NodeID == "" {
		http.Error(w, "node credential required", http.StatusForbidden)
		return
	}
	if s.workloads == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "workload route state is unavailable"})
		return
	}
	var body struct {
		Action  string            `json:"action"`
		Targets map[string]string `json:"targets"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body); err != nil {
		http.Error(w, "invalid maintenance request", http.StatusBadRequest)
		return
	}
	switch body.Action {
	case "begin", "check":
		writeJSON(w, http.StatusOK, map[string]bool{"idle": s.workloads.BeginNodeRuntimeRouteMaintenance(p.NodeID)})
	case "finish":
		if !s.workloads.EndNodeRuntimeRouteMaintenance(p.NodeID, body.Targets) {
			writeJSON(w, http.StatusConflict, map[string]bool{"updated": false})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"updated": true})
	case "abort":
		s.workloads.AbortNodeRuntimeRouteMaintenance(p.NodeID)
		writeJSON(w, http.StatusOK, map[string]bool{"updated": true})
	default:
		http.Error(w, "action must be begin, check, finish, or abort", http.StatusBadRequest)
	}
}

func (s *Server) handleNodeCommandProgress(ctx context.Context, progress wsproto.CommandProgressPayload) {
	command, err := s.workloadStore.GetNodeCommand(ctx, progress.ID)
	if err != nil || command.NodeID != progress.NodeID || (command.Command != "install_pack" && command.Command != "remove_pack") || command.Status != domain.NodeCommandSent {
		return
	}
	command.Result, _ = json.Marshal(map[string]any{"phase": progress.Phase, "percent": progress.Percent, "at": progress.At})
	command.UpdatedAt = time.Now().UTC()
	_, _ = s.workloadStore.CompareAndSwapNodeCommandRevision(ctx, command, command.Revision, command.Attempts, command.Uncertain, domain.NodeCommandSent)
}

type runtimePackView struct {
	Name      string                 `json:"name"`
	Available bool                   `json:"available"`
	Reason    string                 `json:"reason,omitempty"`
	Installed bool                   `json:"installed"`
	Progress  map[string]interface{} `json:"progress,omitempty"`
	UpdatedAt *time.Time             `json:"updated_at,omitempty"`
}

// handleNodePacks projects current availability and the durable command ledger.
func (s *Server) handleNodePacks(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requireAdmin(w, r); !ok {
		return
	}
	nodeID := r.PathValue("id")
	node, err := s.nodes.GetNode(r.Context(), nodeID)
	if err != nil {
		if err == store.ErrNotFound {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "node not found"})
		} else {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		return
	}
	commands, err := s.workloadStore.ListNodeCommands(r.Context(), nodeID, 500)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	byPack := map[string]*domain.NodeCommand{}
	for _, c := range commands {
		if c.Command != "install_pack" && c.Command != "remove_pack" {
			continue
		}
		name, _ := c.Args["pack"].(string)
		if name != "" && byPack[name] == nil {
			byPack[name] = c
		}
	}
	view := []runtimePackView{}
	for _, name := range []string{"speech", "llm", "comfy"} {
		v := runtimePackView{Name: name}
		if name == "comfy" {
			v.Reason = "not implemented"
		} else {
			v.Available = true
			if name == "speech" {
				gpu := false
				for _, a := range node.Accelerators {
					if strings.EqualFold(a.Vendor, "nvidia") {
						gpu = true
					}
				}
				if !gpu {
					v.Available = false
					v.Reason = "requires an NVIDIA accelerator"
				}
			}
		}
		if c := byPack[name]; c != nil {
			if !c.UpdatedAt.IsZero() {
				updatedAt := c.UpdatedAt
				v.UpdatedAt = &updatedAt
			}
			v.Installed = c.Command == "install_pack" && c.Status == domain.NodeCommandSucceeded
			v.Progress = map[string]interface{}{"action": strings.TrimSuffix(c.Command, "_pack"), "status": c.Status, "error": c.Error}
			var result map[string]interface{}
			if len(c.Result) > 0 && json.Unmarshal(c.Result, &result) == nil {
				for k, x := range result {
					v.Progress[k] = x
				}
			}
		}
		view = append(view, v)
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"node_id": nodeID, "packs": view})
}

func (s *Server) handleNodePackAction(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.requireAdmin(w, r)
	if !ok {
		return
	}
	if len(s.commandSecret) < 16 {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "node command signing is not configured"})
		return
	}
	nodeID, pack := r.PathValue("id"), r.PathValue("pack")
	if _, err := s.nodes.GetNode(r.Context(), nodeID); err != nil {
		if err == store.ErrNotFound {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "node not found"})
		} else {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		return
	}
	if pack != "speech" && pack != "llm" && pack != "comfy" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown pack"})
		return
	}
	var body struct {
		Action string   `json:"action"`
		Models []string `json:"models"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	if body.Action != "install" && body.Action != "remove" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "action must be install or remove"})
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if strings.TrimSpace(key) == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "Idempotency-Key is required"})
		return
	}
	commandName := body.Action + "_pack"
	args := map[string]interface{}{"pack": pack, "models": body.Models}
	if err := validateNodeCommand(commandName, args); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	now := time.Now().UTC()
	cmd := &domain.NodeCommand{ID: newCommandID(), IdempotencyKey: key, NodeID: nodeID, Command: commandName, Args: args, IssuedBy: principal.ID, Status: domain.NodeCommandQueued, CreatedAt: now, UpdatedAt: now, ExpiresAt: now.Add(10 * time.Minute)}
	payload := nodeCommandPayload(cmd)
	sig, err := wsproto.SignCommand(payload, s.commandSecret)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	cmd.Signature = sig
	stored, created, err := s.workloadStore.CreateNodeCommand(r.Context(), cmd)
	if err != nil {
		if err == store.ErrNodeCommandConflict {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "idempotency key conflicts with another command"})
		} else {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		}
		return
	}
	if !created && !nodeCommandReplayMatches(stored, nodeID, commandName, args) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "idempotency key conflicts with another pack action"})
		return
	}
	if created {
		s.appendNodeCommandAudit(r.Context(), principal.ID, stored, "runtime_pack.action.created", "info")
	}
	if !stored.Uncertain {
		_ = s.sendNodeCommand(r.Context(), stored)
	}
	latest, _ := s.workloadStore.GetNodeCommand(r.Context(), stored.ID)
	writeJSON(w, http.StatusAccepted, latest)
}
