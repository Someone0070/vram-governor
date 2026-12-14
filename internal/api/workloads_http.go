package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
)

func (s *Server) workloadsUnavailable(w http.ResponseWriter) bool {
	if s.workloads == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "workload scheduler unavailable"})
		return true
	}
	return false
}

func (s *Server) prepareRequest(r *http.Request, p Principal, req *domain.WorkloadRequest) error {
	req.PinnedTargetID = ""
	req.EdgeRequestID, req.RequestFingerprint, req.EdgeRequestIDs = "", "", nil
	// The edge strips caller supplied X-VRAM-Edge-* values and replaces this
	// header with a fresh identity. Preserve it on every API workload built
	// through prepareRequest, including speech and OCR adapter jobs.
	req.EdgeRequestID = strings.TrimSpace(r.Header.Get("X-VRAM-Edge-Request"))
	if !allowsAdapter(p, req.Adapter) {
		return fmt.Errorf("adapter %q is not allowed", req.Adapter)
	}
	if len(req.ArtifactRefs) > 0 && s.artifacts == nil {
		return fmt.Errorf("artifact store is unavailable")
	}
	for _, ref := range req.ArtifactRefs {
		artifact, reader, err := s.artifacts.Open(r.Context(), ref)
		if reader != nil {
			reader.Close()
		}
		if err != nil || (!hasScope(p, "admin") && artifact.OwnerID != p.OwnerID) {
			return fmt.Errorf("artifact %q is unavailable", ref)
		}
	}
	req.OwnerID = p.OwnerID
	req.PrincipalID = p.ID
	req.ConcurrencyLimit = p.ConcurrencyLimit
	req.BudgetLimitCents = p.BudgetCents
	requestedPreemptionBudget := req.PreemptionBudget
	if req.PreemptionBudget < 0 {
		return fmt.Errorf("preemption_budget exceeds the authenticated principal limit")
	}
	if p.PreemptionBudget > 0 && req.PreemptionBudget > p.PreemptionBudget {
		req.PreemptionBudget = p.PreemptionBudget
	}
	if req.PreemptionBudget == 0 {
		req.PreemptionBudget = p.PreemptionBudget
	}
	// Checkpointability is an all-controls opt-in. A generic caller, or a
	// partially specified governor extension, remains locked even if one field
	// happens to request checkpointing; this keeps every safe-default matrix
	// cell non-preemptible. Preserve the authenticated principal's ordinary
	// budget on generic requests: it is an accounting limit, not permission to
	// opt into interruption.
	if req.Disruption != domain.DisruptionCheckpointable {
		req.InterruptionConsent = false
		req.Recoverable = false
	} else if !req.InterruptionConsent || !req.Recoverable || requestedPreemptionBudget <= 0 || req.PreemptionBudget <= 0 {
		req.Disruption = domain.DisruptionLocked
		req.InterruptionConsent = false
		req.Recoverable = false
		req.PreemptionBudget = 0
	}
	if req.OwnerID == "" {
		req.OwnerID = p.ID
	}
	if req.Plane == "" {
		req.Plane = domain.PlaneAPI
	}
	if p.MaxPriority > 0 && req.Priority > p.MaxPriority {
		req.Priority = p.MaxPriority
	}
	if req.Priority < 0 {
		req.Priority = 0
	}
	if key := strings.TrimSpace(r.Header.Get("Idempotency-Key")); key != "" {
		req.IdempotencyKey = key
	}
	// A request that names no egress inherits its principal's policy; the
	// manager's empty default is local_only, which kept every OpenAI-style chat
	// request off cloud routes even for cloud-allowed principals (2026-11-18).
	if req.Egress == "" && p.EgressPolicy != "" {
		req.Egress = domain.EgressPolicy(p.EgressPolicy)
	}
	if p.EgressPolicy == string(domain.EgressLocalOnly) {
		req.Egress = domain.EgressLocalOnly
	} else if p.EgressPolicy == string(domain.EgressSanitized) && req.Egress == domain.EgressAllowed {
		req.Egress = domain.EgressSanitized
	}
	return nil
}

// submitEdgeAware preserves the trusted edge identity after prepareRequest,
// which deliberately clears caller supplied replay metadata. Manager.Submit
// attaches a repeated identity to its existing durable workload.
func (s *Server) submitEdgeAware(r *http.Request, req domain.WorkloadRequest) (*domain.Workload, error) {
	if id := strings.TrimSpace(r.Header.Get("X-VRAM-Edge-Request")); id != "" {
		req.EdgeRequestID = id
	}
	row, _, err := s.workloads.Submit(r.Context(), req)
	return row, err
}

func (s *Server) handleSubmitWorkload(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "workloads:submit")
	if !ok {
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil || !json.Valid(raw) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON request"})
		return
	}
	var marker struct {
		Operation string `json:"operation"`
		Workflow  string `json:"workflow"`
	}
	_ = json.Unmarshal(raw, &marker)
	var req domain.WorkloadRequest
	creatorRequest := marker.Operation != "" || marker.Workflow != ""
	if creatorRequest {
		var body creatorStudioRequest
		if err := decodeStrictCreator(raw, &body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		var blocked *creatorBlockedResponse
		req, blocked, err = s.buildCreatorWorkload(r, p, body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if blocked != nil {
			writeJSON(w, http.StatusUnprocessableEntity, blocked)
			return
		}
	} else if err := json.Unmarshal(raw, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.InteractiveStream {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "interactive_stream is reserved for protocol streaming routes"})
		return
	}
	if !creatorRequest {
		req.Plane = domain.PlaneAPI
	}
	if err := s.prepareRequest(r, p, &req); err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
		return
	}
	workload, created, err := s.workloads.Submit(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	status := http.StatusAccepted
	if created {
		status = http.StatusCreated
	}
	if creatorRequest {
		writeJSON(w, status, s.creatorResponse(r, workload))
		return
	}
	writeJSON(w, status, workload)
}

func (s *Server) handlePreviewWorkload(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "workloads:submit")
	if !ok {
		return
	}
	var req domain.WorkloadRequest
	if err := decodeJSONLimit(r, &req, 16<<20); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	req.Plane = domain.PlaneAPI
	if err := s.prepareRequest(r, p, &req); err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": err.Error()})
		return
	}
	preview, err := s.workloads.Preview(r.Context(), req)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, preview)
}

// listWorkloadsFinished bounds finished rows in GET /api/v1/workloads
// (override with ?limit=N); unfinished work is always listed.
const listWorkloadsFinished = 500

// handleListWorkloads returns summaries without request payload, transformation
// parameters, inline/stream outputs, replay events, plan material or execution
// opaque data. Creator workflow echoes and continuation references derived from
// those bodies also require ?full=1. ?limit=N bounds finished rows (default
// 500); owner filtering happens before the limit. Results are newest first with
// ID breaking timestamp ties. Pass X-Next-Before as ?before=<created_at,id> to
// page older finished history; active work appears only on the first page.
func (s *Server) handleListWorkloads(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "workloads:read")
	if !ok {
		return
	}
	finished := listWorkloadsFinished
	if v, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && v > 0 {
		finished = v
	}
	f := ownerWorkloadFilter(p)
	f.FinishedLimit = finished
	if value := r.URL.Query().Get("before"); value != "" {
		timestamp, id, valid := strings.Cut(value, ",")
		created, err := time.Parse(time.RFC3339Nano, timestamp)
		if !valid || id == "" || err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "before must be <created_at,id>"})
			return
		}
		f.Before = &store.WorkloadCursor{CreatedAt: created, ID: id}
	}
	rows, err := s.workloads.QuerySummaries(r.Context(), f)
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	// The cursor follows the oldest finished row, never an active row.
	for i := len(rows) - 1; i >= 0; i-- {
		row := rows[i]
		if !activeListWorkload(row.Status) {
			w.Header().Set("X-Next-Before", row.CreatedAt.Format(time.RFC3339Nano)+","+row.Request.ID)
			break
		}
	}
	if r.URL.Query().Get("full") == "1" {
		for i, row := range rows {
			full, err := s.workloads.Get(r.Context(), row.Request.ID)
			if err != nil {
				writeJSON(w, 500, map[string]string{"error": err.Error()})
				return
			}
			rows[i] = full
		}
	}
	result := make([]any, 0, len(rows))
	for _, row := range rows {
		if row.CancellationOwner != "" && (row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting || row.Status == domain.WorkloadRunning || row.Status == domain.WorkloadPendingApproval) {
			continue
		}
		if row.PayloadRetention != nil {
			result = append(result, row)
			continue
		}
		if row.Request.Plane == domain.PlaneCreatorStudio && !hasScope(p, "admin") {
			result = append(result, s.creatorResponse(r, row))
		} else {
			result = append(result, row)
		}
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) ownedWorkload(w http.ResponseWriter, r *http.Request, p Principal, id string) (*domain.Workload, bool) {
	row, err := s.workloads.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) || (err == nil && !hasScope(p, "admin") && row.Request.OwnerID != p.OwnerID) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "workload not found"})
		return nil, false
	}
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return nil, false
	}
	return row, true
}

func (s *Server) handleGetWorkload(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "workloads:read")
	if !ok {
		return
	}
	row, ok := s.ownedWorkload(w, r, p, r.PathValue("id"))
	if ok {
		if row.PayloadRetention != nil {
			writeJSON(w, http.StatusOK, row)
			return
		}
		if row.Request.Plane == domain.PlaneCreatorStudio && !hasScope(p, "admin") {
			writeJSON(w, http.StatusOK, s.creatorResponse(r, row))
			return
		}
		writeJSON(w, http.StatusOK, row)
	}
}

func (s *Server) handleCancelWorkload(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "workloads:cancel")
	if !ok {
		return
	}
	if _, ok := s.ownedWorkload(w, r, p, r.PathValue("id")); !ok {
		return
	}
	if err := s.workloads.Cancel(r.Context(), r.PathValue("id"), p.OwnerID, hasScope(p, "admin")); err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "cancelled"})
}

func (s *Server) handleApproveWorkload(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	var body struct {
		PlanHash string `json:"plan_hash"`
		Mode     string `json:"mode"`
	}
	if err := decodeJSONLimit(r, &body, 1<<20); err != nil || body.PlanHash == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "plan_hash is required"})
		return
	}
	requiredScope := "workloads:approve"
	if body.Mode == string(domain.TransformDelegateSafeReview) {
		requiredScope = "workloads:delegate_safe_review"
	}
	p, ok := s.requirePrincipal(w, r, requiredScope)
	if !ok {
		return
	}
	if _, ok := s.ownedWorkload(w, r, p, r.PathValue("id")); !ok {
		return
	}
	if body.Mode == "" {
		body.Mode = string(domain.TransformAsk)
	}
	row, err := s.workloads.ApproveTransformation(r.Context(), r.PathValue("id"), body.PlanHash, p.ID, body.Mode)
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, row)
}

func (s *Server) handleReprioritizeWorkload(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "workloads:reprioritize")
	if !ok {
		return
	}
	if _, ok := s.ownedWorkload(w, r, p, r.PathValue("id")); !ok {
		return
	}
	var body struct {
		Priority int `json:"priority"`
	}
	if err := decodeJSONLimit(r, &body, 1<<20); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "priority is required"})
		return
	}
	if body.Priority < 0 {
		body.Priority = 0
	}
	if p.MaxPriority > 0 && body.Priority > p.MaxPriority {
		body.Priority = p.MaxPriority
	}
	row, err := s.workloads.Reprioritize(r.Context(), r.PathValue("id"), body.Priority, p.ID)
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, row)
}

func (s *Server) handleWorkloadArtifacts(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "artifacts:read")
	if !ok {
		return
	}
	row, ok := s.ownedWorkload(w, r, p, r.PathValue("id"))
	if !ok {
		return
	}
	if row.PayloadRetention != nil {
		writeJSON(w, http.StatusGone, map[string]any{"error": row.PayloadRetention.Message, "payload_expired_after_days": row.PayloadRetention.PayloadDays, "payload_stripped_at": row.PayloadRetention.PayloadStrippedAt})
		return
	}
	if s.artifacts == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "artifact store unavailable"})
		return
	}
	if row.Request.Plane == domain.PlaneCreatorStudio && !hasScope(p, "admin") {
		outputs := make([]creatorArtifactResponse, 0, len(row.OutputRefs))
		for _, ref := range row.OutputRefs {
			artifact, reader, err := s.artifacts.Open(r.Context(), ref)
			if reader != nil {
				reader.Close()
			}
			if err == nil && artifact.OwnerID == p.OwnerID {
				outputs = append(outputs, publicArtifact(artifact))
			}
		}
		writeJSON(w, http.StatusOK, map[string]any{"outputs": outputs})
		return
	}
	refs := append(append([]string(nil), row.Request.ArtifactRefs...), row.OutputRefs...)
	result := []*domain.Artifact{}
	for _, ref := range refs {
		artifact, reader, err := s.artifacts.Open(r.Context(), ref)
		if reader != nil {
			reader.Close()
		}
		if err == nil && (hasScope(p, "admin") || artifact.OwnerID == p.OwnerID) {
			result = append(result, artifact)
		}
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleExplainWorkload(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "workloads:read")
	if !ok {
		return
	}
	row, ok := s.ownedWorkload(w, r, p, r.PathValue("id"))
	if !ok {
		return
	}
	if row.Request.Plane == domain.PlaneCreatorStudio && !hasScope(p, "admin") {
		writeJSON(w, http.StatusOK, map[string]any{"workload": s.creatorResponse(r, row)})
		return
	}
	approvals, _ := s.workloadStore.ListTransformationApprovals(r.Context(), row.Request.ID)
	plans, _ := s.workloadStore.ListTransitionPlans(r.Context(), row.Request.ID, 100)
	events, _ := s.workloadStore.ListAuditEvents(r.Context(), row.Request.OwnerID, 500)
	filtered := make([]*domain.AuditEvent, 0)
	for _, event := range events {
		if event.WorkloadID == row.Request.ID {
			filtered = append(filtered, event)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"workload": row, "transformation_approvals": jsonSlice(approvals), "transition_plans": jsonSlice(plans), "events": filtered})
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "events:read")
	if !ok {
		return
	}
	owner := p.OwnerID
	if hasScope(p, "admin") {
		owner = ""
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	events, err := s.workloadStore.ListAuditEvents(r.Context(), owner, limit)
	if err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, events)
}

func (s *Server) handleNotifications(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "workloads:read")
	if !ok {
		return
	}
	ownerID := p.OwnerID
	if hasScope(p, "admin") {
		ownerID = ""
	}
	rows, err := s.workloads.ListNotifications(r.Context(), ownerID, 100)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rows)
}

func (s *Server) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	s.serveOpenAIInference(w, r, "llm.chat")
}

// handleCompletions serves the legacy text-completion API (prompt in,
// choices[].text out); the adapter forwards it to the runtime's
// /v1/completions.
func (s *Server) handleCompletions(w http.ResponseWriter, r *http.Request) {
	s.serveOpenAIInference(w, r, workloads.WorkloadTypeCompletion)
}

// handleResponses serves the OpenAI Responses API (input/instructions in,
// response object or response.* events out), forwarded to the runtime.
func (s *Server) handleResponses(w http.ResponseWriter, r *http.Request) {
	s.serveOpenAIInference(w, r, workloads.WorkloadTypeResponses)
}

// handleEmbeddings serves POST /v1/embeddings through the same admission,
// residency and queueing path as chat; the adapter forwards it to the
// runtime's /v1/embeddings.
func (s *Server) handleEmbeddings(w http.ResponseWriter, r *http.Request) {
	s.serveOpenAIInference(w, r, workloads.WorkloadTypeEmbeddings)
}

func (s *Server) serveOpenAIInference(w http.ResponseWriter, r *http.Request, workloadType string) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "inference:submit")
	if !ok {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, (8<<20)+1))
	if len(body) > 8<<20 {
		writeOpenAIErrorCode(w, 413, "request body exceeds 8 MiB", "invalid_request_error", "request_too_large")
		return
	}
	if err != nil || !json.Valid(body) {
		writeOpenAIErrorCode(w, http.StatusBadRequest, "request body is not valid JSON", "invalid_request_error", "invalid_json")
		return
	}
	originalBody := append([]byte(nil), body...)
	if workloadType == "llm.chat" {
		body = enforceJSONObjectFormat(body)
	}
	var envelope struct {
		Model               string `json:"model"`
		Stream              bool   `json:"stream"`
		MaxTokens           int    `json:"max_tokens"`
		MaxCompletionTokens int    `json:"max_completion_tokens"`
		MaxOutputTokens     int    `json:"max_output_tokens"`
		Governor            struct {
			Cancel          json.RawMessage        `json:"cancel"`
			WorkloadID      string                 `json:"workload_id"`
			Adapter         string                 `json:"adapter"`
			Egress          domain.EgressPolicy    `json:"egress"`
			ContextTokens   int                    `json:"context_tokens"`
			PlacementKey    string                 `json:"placement_key"`
			PlacementPolicy domain.PlacementPolicy `json:"placement_policy"`
			// These controls are an explicit, authenticated governor extension.
			// Their zero values intentionally keep ordinary OpenAI requests locked.
			Checkpointable      bool `json:"checkpointable"`
			InterruptionConsent bool `json:"interruption_consent"`
			Recoverable         bool `json:"recoverable"`
			PreemptionBudget    int  `json:"preemption_budget"`
			// Omitted controls inherit the credential and controller defaults.
			Priority       *int   `json:"priority"`
			QueuePolicy    string `json:"queue_policy"`
			MaxWaitSeconds *int   `json:"max_wait_seconds"`
		} `json:"governor"`
	}
	_ = json.Unmarshal(body, &envelope)
	if len(envelope.Governor.Cancel) > 0 && string(envelope.Governor.Cancel) != "false" && string(envelope.Governor.Cancel) != "null" {
		id := envelope.Governor.WorkloadID
		var named string
		if json.Unmarshal(envelope.Governor.Cancel, &named) == nil {
			id = named
		} else {
			var cancel bool
			if json.Unmarshal(envelope.Governor.Cancel, &cancel) != nil || !cancel {
				writeOpenAIErrorCode(w, 400, "governor.cancel must name a workload or be true with governor.workload_id", "invalid_request_error", "invalid_cancel")
				return
			}
		}
		row, err := s.workloads.Get(r.Context(), id)
		if err != nil || row.Request.PrincipalID != p.ID {
			writeOpenAIErrorCode(w, 404, "workload not found", "invalid_request_error", "workload_not_found")
			return
		}
		if err := s.workloads.Cancel(r.Context(), id, row.Request.OwnerID, false); err != nil {
			writeOpenAIErrorCode(w, 503, "workload cancellation failed", "server_error", "cancel_failed")
			return
		}
		writeJSON(w, 200, map[string]any{"id": id, "cancelled": true})
		return
	}
	if workloadType == workloads.WorkloadTypeEmbeddings {
		envelope.Stream = false
	}
	adapter := envelope.Governor.Adapter
	if adapter == "" {
		adapter = "llamacpp"
	}
	maxOutput := envelope.MaxCompletionTokens
	if maxOutput == 0 {
		maxOutput = envelope.MaxTokens
	}
	if maxOutput == 0 {
		maxOutput = envelope.MaxOutputTokens
	}
	placementKey := envelope.Governor.PlacementKey
	if placementKey == "" {
		placementKey = r.Header.Get("X-VRAM-Placement-Key")
	}
	placementPolicy := envelope.Governor.PlacementPolicy
	if placementPolicy == "" {
		placementPolicy = domain.PlacementPolicy(r.Header.Get("X-VRAM-Placement-Policy"))
	}
	disruption := domain.DisruptionLocked
	if envelope.Governor.Checkpointable && envelope.Governor.InterruptionConsent && envelope.Governor.Recoverable && envelope.Governor.PreemptionBudget > 0 {
		disruption = domain.DisruptionCheckpointable
	}
	queuePolicy := domain.QueueFailFast
	// A checkpointable stream must be able to remain queued while the higher
	// priority workload owns the target; otherwise admission would reject the
	// original HTTP session before its signed restore can deliver the suffix.
	if disruption == domain.DisruptionCheckpointable {
		queuePolicy = domain.QueueWait
	}
	defaultQueue, defaultWait := s.openAIQueueDefaults()
	priority, requestedQueue, maxWait := openAISchedulingControls(r, p, envelope.Governor.Priority, envelope.Governor.QueuePolicy, envelope.Governor.MaxWaitSeconds, defaultQueue, defaultWait)
	if requestedQueue == domain.QueueWait {
		queuePolicy = domain.QueueWait
	}
	req := domain.WorkloadRequest{Plane: domain.PlaneOpenAI, Adapter: adapter, WorkloadType: workloadType, Payload: body, QoS: domain.QoSInteractive, Priority: priority, QueuePolicy: queuePolicy, Disruption: disruption, InterruptionConsent: envelope.Governor.InterruptionConsent, Egress: envelope.Governor.Egress, Bounds: domain.WorkloadBounds{ContextTokens: envelope.Governor.ContextTokens, MaxOutput: maxOutput}, PlacementKey: placementKey, PlacementPolicy: placementPolicy, InteractiveStream: envelope.Stream, Recoverable: envelope.Governor.Recoverable, PreemptionBudget: envelope.Governor.PreemptionBudget}
	if err := s.prepareRequest(r, p, &req); err != nil {
		writeOpenAIErrorCode(w, http.StatusForbidden, err.Error(), "permission_error", "request_not_allowed")
		return
	}
	req.EdgeRequestID = r.Header.Get("X-VRAM-Edge-Request")
	fingerprint := sha256.Sum256(append([]byte(p.ID+"\x00"+r.URL.Path+"\x00"), originalBody...))
	req.RequestFingerprint = hex.EncodeToString(fingerprint[:])
	delivered, deliveredErr := edgeDelivered(r)
	if deliveredErr != nil {
		writeOpenAIErrorCode(w, 400, "invalid delivered stream state", "invalid_request_error", "edge_delivered_invalid")
		return
	}
	var row *domain.Workload
	row, err = s.workloads.LookupInference(r.Context(), req, delivered)
	if errors.Is(err, workloads.ErrUnsafeToolResume) {
		s.toolResumeErrors.Add(1)
		w.Header().Set("X-VRAM-Edge-Tool-Error", "1")
		writeOpenAIErrorCode(w, 409, err.Error(), "stream_error", "edge_tool_resume_unsafe")
		return
	}
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		writeOpenAIErrorCode(w, 503, "inference replay lookup failed", "server_error", "edge_lookup_failed")
		return
	}
	if errors.Is(err, store.ErrNotFound) {
		row = nil
	}
	if row != nil && envelope.Stream && (delivered == nil || len(delivered.Events) == 0) && strings.HasPrefix(row.Error, "controller restarted;") {
		w.Header().Set("X-VRAM-Edge-Restart", "1")
	}
	if envelope.Model == "" {
		writeOpenAIErrorCode(w, http.StatusBadRequest, "you must provide a model parameter", "invalid_request_error", "missing_model")
		return
	}
	if row == nil && !s.openAIModelReconnectPending(r.Context(), p, envelope.Model) && !s.openAIModelServedBy(p, envelope.Model, adapter) {
		writeOpenAIErrorCode(w, http.StatusNotFound, fmt.Sprintf("the model %q does not exist; GET /v1/models lists the available models", envelope.Model), "invalid_request_error", "model_not_found")
		return
	}
	cacheKey := answerKey(p.ID, r.URL.Path, originalBody)
	cacheTTL, cacheLimit := s.answerCacheLimits()
	if row == nil && delivered == nil {
		if answer, hit := s.answers.get(cacheKey); hit {
			s.workloads.RecordDuplicateCacheHit(envelope.Model)
			w.Header().Set("X-VRAM-Cache", "HIT")
			if envelope.Stream {
				w.Header().Set("Content-Type", "text/event-stream")
			} else {
				w.Header().Set("Content-Type", "application/json")
			}
			_, _ = w.Write(answer)
			return
		}
	}
	// A queued stream gets its 200 and SSE comments while it waits, so the
	// client and proxies in between do not time out a long queue. Once the
	// headers are out, failures are reported in the stream.
	headersSent := false
	var keepalive func(*domain.Workload)
	if flusher, ok := w.(http.Flusher); ok && envelope.Stream {
		keepalive = func(waiting *domain.Workload) {
			if !headersSent {
				w.Header().Set("Content-Type", "text/event-stream")
				w.Header().Set("Cache-Control", "no-cache")
				w.Header().Set("X-Accel-Buffering", "no")
				w.WriteHeader(http.StatusOK)
				headersSent = true
			}
			note := "queued"
			if waiting != nil && waiting.Decision.EstimatedStart != nil {
				note += fmt.Sprintf("; estimated start %s", waiting.Decision.EstimatedStart.UTC().Format(time.RFC3339))
			}
			_, _ = fmt.Fprintf(w, ": %s\n\n", note)
			flusher.Flush()
		}
	}
	if row == nil && queuePolicy == domain.QueueWait && !s.openAIModelServedBy(p, envelope.Model, adapter) {
		started := time.Now()
		err := s.waitForOpenAIModel(r.Context(), p, envelope.Model, maxWait, keepalive)
		if err != nil {
			if !headersSent {
				if errors.Is(err, errOpenAIModelNotFound) {
					writeOpenAIErrorCode(w, http.StatusNotFound, fmt.Sprintf("the model %q does not exist; GET /v1/models lists the available models", envelope.Model), "invalid_request_error", "model_not_found")
				} else {
					writeOpenAIBusy(w, &domain.Workload{Decision: domain.AdmissionDecision{Blocker: err.Error(), BlockerCode: domain.BlockerNodeOffline}})
				}
			} else {
				code := "node_offline"
				if errors.Is(err, errOpenAIModelNotFound) {
					code = "model_not_found"
				}
				encoded, _ := json.Marshal(map[string]any{"error": map[string]string{"message": err.Error(), "type": "invalid_request_error", "code": code}})
				_, _ = fmt.Fprintf(w, "data: %s\n\n", encoded)
			}
			return
		}
		// Keep the next admission wait within the same SSE heartbeat cadence.
		if keepalive != nil {
			keepalive(nil)
		}
		if maxWait > 0 {
			maxWait -= time.Since(started)
			if maxWait <= 0 {
				maxWait = time.Nanosecond
			}
		}
	}
	if row == nil {
		row, _, err = s.workloads.Submit(r.Context(), req)
	} else {
		err = nil
	}
	if errors.Is(err, workloads.ErrDraining) {
		// Not the client's error: the edge holds the request for the next
		// core. With SSE comments already out, ending the body without a
		// terminal event makes the edge reattach.
		if !headersSent {
			w.Header().Set("X-VRAM-Core-Draining", "1")
			writeOpenAIErrorCode(w, http.StatusServiceUnavailable, err.Error(), "server_error", "core_draining")
		}
		return
	}
	if err != nil {
		if !headersSent {
			writeOpenAIErrorCode(w, http.StatusBadRequest, err.Error(), "invalid_request_error", "invalid_request")
		} else {
			encoded, _ := json.Marshal(map[string]any{"error": map[string]string{"message": err.Error(), "type": "invalid_request_error", "code": "invalid_request"}})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", encoded)
		}
		return
	}
	responseComplete := false
	deliveryFailed := false
	heldID := row.Request.ID
	w.Header().Set("X-VRAM-Workload-ID", heldID)
	defer func() {
		if responseComplete {
			_ = s.workloads.AcknowledgeInference(context.Background(), heldID)
		} else if r.Context().Err() != nil || deliveryFailed {
			_ = s.workloads.HoldInference(context.Background(), heldID)
		}
	}()
	busy := func(row *domain.Workload) {
		if !headersSent {
			writeOpenAIBusy(w, row)
			return
		}
		message := "the request could not be scheduled"
		if row != nil && row.Decision.Blocker != "" {
			message = row.Decision.Blocker
		}
		encoded, _ := json.Marshal(map[string]any{"error": map[string]any{"message": message, "type": "server_busy", "code": "capacity"}})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", encoded)
	}
	if (row.Status == domain.WorkloadWaiting || row.Status == domain.WorkloadQueued) && queuePolicy == domain.QueueWait && disruption != domain.DisruptionCheckpointable {
		// Hold the HTTP request in the priority queue until admitted, the
		// client disconnects, or the wait bound expires (then it is withdrawn
		// and the client gets the usual busy response with Retry-After).
		if admitted, waitErr := s.waitForOpenAIAdmission(r.Context(), row.Request.ID, maxWait, keepalive); waitErr == nil {
			row = admitted
		} else {
			if r.Context().Err() != nil {
				return
			}
			if errors.Is(waitErr, workloads.ErrDraining) || s.workloads.Draining() {
				w.Header().Set("X-VRAM-Core-Draining", "1")
				if !headersSent {
					writeOpenAIErrorCode(w, http.StatusServiceUnavailable, "core draining", "server_error", "core_draining")
				}
				return
			}
			if !errors.Is(waitErr, errOpenAIQueueWaitExceeded) || row.Request.EdgeRequestID != "" {
				// Store failures are not cancellation. The edge can reattach later.
				writeOpenAIErrorCode(w, http.StatusServiceUnavailable, waitErr.Error(), "server_error", "admission_unavailable")
				return
			}
			_ = s.workloads.CancelWithReason(context.Background(), row.Request.ID, row.Request.OwnerID, false, "HTTP admission queue timeout: "+waitErr.Error())
			// The submit-time row is usually still queued with no blocker; the
			// scheduler has since recorded why this request kept waiting.
			if latest, getErr := s.workloads.Get(context.Background(), row.Request.ID); getErr == nil {
				row = latest
			}
			if row.Decision.Admitted || row.Decision.Blocker == "" {
				row.Decision = domain.AdmissionDecision{Blocker: waitErr.Error(), BlockerCode: domain.BlockerCapacity, EstimatedStart: row.Decision.EstimatedStart, Confidence: row.Decision.Confidence}
			}
			busy(row)
			return
		}
	}
	if row.Status == domain.WorkloadWaiting || row.Status == domain.WorkloadRejected {
		busy(row)
		return
	}
	if row.Status == domain.WorkloadFailed || row.Status == domain.WorkloadCancelled {
		if !headersSent {
			writeOpenAIErrorCode(w, 503, row.Error, "backend_error", "execution_error")
		} else {
			emitOpenAIStreamError(w, row.Error)
		}
		return
	}
	if envelope.Stream {
		_, ok := w.(http.Flusher)
		if !ok {
			_ = s.workloads.Cancel(context.Background(), row.Request.ID, row.Request.OwnerID, false)
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": map[string]string{"message": "streaming is unsupported by this HTTP writer", "type": "stream_error"}})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		started := headersSent
		var cacheBody []byte
		cacheOverflow := false
		_, streamErr := s.workloads.AttachInferenceStream(r.Context(), row.Request.ID, delivered, func(chunk []byte) error {
			if !started {
				w.WriteHeader(http.StatusOK)
				started = true
			}
			if cacheKey != "" && !cacheOverflow {
				if int64(len(cacheBody)+len(chunk)+len(cacheKey)) > cacheLimit {
					cacheOverflow = true
					cacheBody = nil
				} else {
					cacheBody = append(cacheBody, chunk...)
				}
			}
			written, err := w.Write(chunk)
			if err == nil && written != len(chunk) {
				err = io.ErrShortWrite
			}
			if flushErr := http.NewResponseController(w).Flush(); err == nil {
				err = flushErr
			}
			if err == nil && streamTerminalChunk(chunk) {
				responseComplete = true
			}
			if err != nil {
				deliveryFailed = true
			}
			return err
		})
		if streamErr != nil {
			if errors.Is(streamErr, workloads.ErrUnsafeToolResume) && r.Context().Err() == nil && !s.draining.Load() {
				s.toolResumeErrors.Add(1)
				encoded, _ := json.Marshal(map[string]any{"error": map[string]string{"message": streamErr.Error(), "type": "stream_error", "code": "edge_tool_resume_unsafe"}})
				_, _ = fmt.Fprintf(w, "data: %s\n\n", encoded)
				_ = http.NewResponseController(w).Flush()
				return
			}
			if started && r.Context().Err() == nil && !s.draining.Load() {
				emitOpenAIStreamError(w, streamErr.Error())
			}
			if !started && r.Context().Err() == nil {
				w.Header().Set("Content-Type", "application/json")
				writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": map[string]string{"message": streamErr.Error(), "type": "backend_stream_error"}})
			}
			return
		}
		if !started {
			w.WriteHeader(http.StatusOK)
		}
		if responseComplete && !deliveryFailed && !cacheOverflow && delivered == nil {
			s.answers.put(cacheKey, cacheBody, cacheTTL, cacheLimit)
		}
		return
	}
	id := row.Request.ID
	row, err = s.workloads.Wait(r.Context(), id)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": map[string]string{"message": err.Error(), "type": "execution_error"}})
		return
	}
	if row.Status != domain.WorkloadSucceeded {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": map[string]string{"message": row.Error, "type": "backend_error"}})
		return
	}
	s.answers.put(cacheKey, row.InlineOutput, cacheTTL, cacheLimit)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if n, err := w.Write(row.InlineOutput); err != nil || n != len(row.InlineOutput) {
		deliveryFailed = true
	} else {
		responseComplete = true
	}
}

func (s *Server) handleOpenAIModels(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "inference:submit")
	if !ok {
		return
	}
	type governorMetadata struct {
		MaxContextTokens        int                                `json:"max_context_tokens,omitempty"`
		AvailableContextLimits  []int                              `json:"available_context_limits,omitempty"`
		ActiveContextLimits     []int                              `json:"active_context_limits,omitempty"`
		CapacityProfiles        []workloads.RuntimeCapacityProfile `json:"capacity_profiles,omitempty"`
		CurrentSlots            int                                `json:"current_slots"`
		CurrentlyAvailableSlots int                                `json:"currently_available_slots"`
		MaximumParallelSlots    int                                `json:"maximum_parallel_slots"`
		MaxAccelerators         int                                `json:"max_accelerators"`
		TargetCount             int                                `json:"target_count"`
		Resident                bool                               `json:"resident"`
		LifecycleCapable        bool                               `json:"lifecycle_capable"`
		ProfileSwitchSupported  bool                               `json:"profile_switch_supported"`
	}
	type modelEntry struct {
		ID       string           `json:"id"`
		Object   string           `json:"object"`
		Created  int              `json:"created"`
		OwnedBy  string           `json:"owned_by"`
		Governor governorMetadata `json:"governor"`
		Workflow *workflowModel   `json:"workflow,omitempty"`
	}
	byModel := make(map[string]*modelEntry)
	currentSlots := make(map[string]map[string]int)
	availableSlots := make(map[string]map[string]int)
	maximumSlots := make(map[string]map[string]int)
	for _, target := range s.workloads.Targets() {
		if !target.Enabled || target.Quarantined || (target.Adapter != "llamacpp" && target.Adapter != "openrouter") || !allowsAdapter(p, target.Adapter) || (target.Cloud && p.EgressPolicy == string(domain.EgressLocalOnly)) {
			continue
		}
		for _, model := range target.Models {
			if model == "" || model == "*" {
				continue
			}
			entry, exists := byModel[model]
			if !exists {
				entry = &modelEntry{ID: model, Object: "model", Created: 0, OwnedBy: "vram-governor"}
				entry.Governor.MaxAccelerators = s.workloads.MaxAcceleratorsForModel(model)
				byModel[model] = entry
				currentSlots[model] = make(map[string]int)
				availableSlots[model] = make(map[string]int)
				maximumSlots[model] = make(map[string]int)
			}
			capacityKey := target.AcceleratorID
			if capacityKey == "" {
				capacityKey = "target/" + target.ID
			}
			entry.Governor.TargetCount++
			entry.Governor.Resident = entry.Governor.Resident || stringPresent(target.ResidentModels, model)
			entry.Governor.LifecycleCapable = entry.Governor.LifecycleCapable || target.SupportsModelLifecycle
			if pool, pooled := target.ModelPools[model]; pooled && pool.MaxRequestTokens > entry.Governor.MaxContextTokens {
				entry.Governor.MaxContextTokens = pool.MaxRequestTokens
			}
			if _, pooled := target.ModelPools[model]; !pooled && target.ContextLimit > 0 {
				if target.ContextLimit > entry.Governor.MaxContextTokens {
					entry.Governor.MaxContextTokens = target.ContextLimit
				}
				if !intPresent(entry.Governor.AvailableContextLimits, target.ContextLimit) {
					entry.Governor.AvailableContextLimits = append(entry.Governor.AvailableContextLimits, target.ContextLimit)
				}
				if !intPresent(entry.Governor.ActiveContextLimits, target.ContextLimit) {
					entry.Governor.ActiveContextLimits = append(entry.Governor.ActiveContextLimits, target.ContextLimit)
				}
			}
			if target.Slots > currentSlots[model][capacityKey] {
				currentSlots[model][capacityKey] = target.Slots
			}
			free := s.workloads.CurrentlyAvailableSlotsForModel(r.Context(), target, model)
			if free > availableSlots[model][capacityKey] {
				availableSlots[model][capacityKey] = free
			}
			if target.Slots > maximumSlots[model][capacityKey] {
				maximumSlots[model][capacityKey] = target.Slots
			}
			currentProfileID := target.ActiveRuntimeProfile
			if currentProfileID == "" {
				currentProfileID = target.ID
			}
			currentProfile := workloads.RuntimeCapacityProfile{ID: currentProfileID, ContextLimit: target.ContextLimit, Slots: target.Slots}
			if currentProfile.ContextLimit > 0 && currentProfile.Slots > 0 && !runtimeProfilePresent(entry.Governor.CapacityProfiles, currentProfile) {
				entry.Governor.CapacityProfiles = append(entry.Governor.CapacityProfiles, currentProfile)
			}
			entry.Governor.ProfileSwitchSupported = entry.Governor.ProfileSwitchSupported || target.SupportsRuntimeProfileSwitch
			for _, profile := range target.RuntimeProfiles {
				if !runtimeProfilePresent(entry.Governor.CapacityProfiles, profile) {
					entry.Governor.CapacityProfiles = append(entry.Governor.CapacityProfiles, profile)
				}
				if !intPresent(entry.Governor.AvailableContextLimits, profile.ContextLimit) {
					entry.Governor.AvailableContextLimits = append(entry.Governor.AvailableContextLimits, profile.ContextLimit)
				}
				if profile.ContextLimit > entry.Governor.MaxContextTokens {
					entry.Governor.MaxContextTokens = profile.ContextLimit
				}
				if profile.Slots > maximumSlots[model][capacityKey] {
					maximumSlots[model][capacityKey] = profile.Slots
				}
			}
		}
	}
	// Speech-server models (transcription and OCR on a rig) come first, so a
	// workflow of the same name does not hide them.
	if allowsAdapter(p, "speech") {
		for _, target := range s.workloads.Targets() {
			if target.Adapter != "speech" || !target.Enabled || target.Quarantined {
				continue
			}
			for _, model := range target.Models {
				if entry, taken := byModel[model]; taken {
					if entry.Workflow != nil && entry.OwnedBy == "vram-governor-speech" {
						if speed, samples, ok := s.workloads.LearnedSpeed("speech", target.ID, model); ok && samples > 0 {
							if entry.Workflow.RealtimeByRoute == nil {
								entry.Workflow.RealtimeByRoute = map[string]float64{}
							}
							entry.Workflow.RealtimeByRoute[target.ID] = math.Round(speed*10) / 10
						}
					}
					continue
				}
				entry := &modelEntry{ID: model, Object: "model", OwnedBy: "vram-governor-speech", Workflow: &workflowModel{Title: "Speech to text", Operation: "audio.transcribe", Endpoint: "POST /v1/audio/transcriptions"}}
				if model == "pp-ocrv5" {
					entry.Workflow = &workflowModel{Title: "Read text from an image", Operation: "image.ocr", Endpoint: "POST /v1/ocr"}
				}
				if speed, samples, ok := s.workloads.LearnedSpeed("speech", target.ID, model); ok && samples > 0 {
					entry.Workflow.RealtimeByRoute = map[string]float64{target.ID: math.Round(speed*10) / 10}
				}
				byModel[model] = entry
			}
		}
	}
	// ComfyUI workflows (speech, transcription, OCR, images, video) are models
	// too: the id goes in "model" on the endpoint listed with it.
	if allowsAdapter(p, "comfy") {
		for _, template := range s.workflowRegistry().All() {
			if _, taken := byModel[template.ID]; taken {
				continue
			}
			byModel[template.ID] = &modelEntry{ID: template.ID, Object: "model", OwnedBy: "vram-governor-workflow",
				Workflow: &workflowModel{Title: template.Title, Operation: template.Operation, Endpoint: workflowEndpoint(template.Operation)}}
		}
	}
	models := make([]modelEntry, 0, len(byModel))
	for _, entry := range byModel {
		sort.Ints(entry.Governor.AvailableContextLimits)
		sort.Ints(entry.Governor.ActiveContextLimits)
		sort.Slice(entry.Governor.CapacityProfiles, func(i, j int) bool {
			if entry.Governor.CapacityProfiles[i].ContextLimit != entry.Governor.CapacityProfiles[j].ContextLimit {
				return entry.Governor.CapacityProfiles[i].ContextLimit < entry.Governor.CapacityProfiles[j].ContextLimit
			}
			return entry.Governor.CapacityProfiles[i].Slots > entry.Governor.CapacityProfiles[j].Slots
		})
		entry.Governor.CurrentSlots = sumLargestCapacities(currentSlots[entry.ID], entry.Governor.MaxAccelerators)
		entry.Governor.CurrentlyAvailableSlots = sumLargestCapacities(availableSlots[entry.ID], entry.Governor.MaxAccelerators)
		entry.Governor.MaximumParallelSlots = sumLargestCapacities(maximumSlots[entry.ID], entry.Governor.MaxAccelerators)
		models = append(models, *entry)
	}
	sort.Slice(models, func(i, j int) bool { return models[i].ID < models[j].ID })
	if wanted := r.PathValue("model"); wanted != "" {
		for _, model := range models {
			if model.ID == wanted {
				writeJSON(w, http.StatusOK, model)
				return
			}
		}
		writeOpenAIErrorCode(w, http.StatusNotFound, fmt.Sprintf("the model %q does not exist", wanted), "invalid_request_error", "model_not_found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": models})
}

type workflowModel struct {
	Title     string `json:"title"`
	Operation string `json:"operation"`
	Endpoint  string `json:"endpoint"`
	// RealtimeByRoute is media seconds handled per second on each route,
	// learned from finished jobs (speech server models only).
	RealtimeByRoute map[string]float64 `json:"realtime_by_route,omitempty"`
}

// workflowEndpoint is the route a workflow of that operation is used through.
func workflowEndpoint(operation string) string {
	switch operation {
	case "audio.transcribe":
		return "POST /v1/audio/transcriptions"
	case "audio.speech":
		return "POST /v1/audio/speech"
	case "image.generate":
		return "POST /v1/images/generations"
	}
	return "POST /api/v1/workloads"
}

// openAIModelExists reports whether any route this principal may use serves
// model, so a typo gets OpenAI's 404 model_not_found instead of a scheduler
// admission blocker.
func (s *Server) openAIModelExists(p Principal, model string) bool {
	return s.openAIModelServedBy(p, model, "")
}

// openAIModelServedBy is openAIModelExists limited to routes of one adapter
// ("" = any): a chat request for a model only an OCR/speech server lists
// would otherwise wait forever on the chat routes.
func (s *Server) openAIModelServedBy(p Principal, model, adapter string) bool {
	for _, target := range s.workloads.Targets() {
		if !target.Enabled || target.Quarantined || !allowsAdapter(p, target.Adapter) || adapter != "" && !strings.EqualFold(target.Adapter, adapter) {
			continue
		}
		for _, served := range target.Models {
			if served == model || served == "*" {
				return true
			}
		}
	}
	return false
}

// enforceJSONObjectFormat rewrites response_format {"type":"json_object"}
// as a schema for any object: llama.cpp only constrains output for
// json_schema, and thinking models otherwise answer with fenced markdown.
func enforceJSONObjectFormat(body []byte) []byte {
	var request map[string]json.RawMessage
	if json.Unmarshal(body, &request) != nil {
		return body
	}
	var format struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(request["response_format"], &format) != nil || format.Type != "json_object" {
		return body
	}
	request["response_format"] = json.RawMessage(`{"type":"json_schema","json_schema":{"name":"json_object","schema":{"type":"object"}}}`)
	rewritten, err := json.Marshal(request)
	if err != nil {
		return body
	}
	return rewritten
}

func runtimeProfilePresent(values []workloads.RuntimeCapacityProfile, wanted workloads.RuntimeCapacityProfile) bool {
	for _, value := range values {
		if value.ContextLimit == wanted.ContextLimit && value.Slots == wanted.Slots {
			return true
		}
	}
	return false
}

func sumLargestCapacities(values map[string]int, limit int) int {
	capacities := make([]int, 0, len(values))
	for _, value := range values {
		capacities = append(capacities, value)
	}
	sort.Sort(sort.Reverse(sort.IntSlice(capacities)))
	if limit < 1 {
		limit = 1
	}
	if len(capacities) > limit {
		capacities = capacities[:limit]
	}
	total := 0
	for _, capacity := range capacities {
		total += capacity
	}
	return total
}

func stringPresent(values []string, wanted string) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func intPresent(values []int, wanted int) bool {
	for _, value := range values {
		if value == wanted {
			return true
		}
	}
	return false
}

func openAIChunk(response json.RawMessage, requestedModel string) map[string]any {
	var completion struct {
		ID      string `json:"id"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content any `json:"content"`
			} `json:"message"`
			FinishReason any `json:"finish_reason"`
		} `json:"choices"`
	}
	_ = json.Unmarshal(response, &completion)
	if completion.ID == "" {
		completion.ID = "chatcmpl-governor"
	}
	if completion.Model == "" {
		completion.Model = requestedModel
	}
	var content any = ""
	var finish any = "stop"
	if len(completion.Choices) > 0 {
		content = completion.Choices[0].Message.Content
		if completion.Choices[0].FinishReason != nil {
			finish = completion.Choices[0].FinishReason
		}
	}
	return map[string]any{"id": completion.ID, "object": "chat.completion.chunk", "created": time.Now().Unix(), "model": completion.Model, "choices": []any{map[string]any{"index": 0, "delta": map[string]any{"role": "assistant", "content": content}, "finish_reason": finish}}}
}

func (s *Server) handleComfyPrompt(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "comfy:submit")
	if !ok {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 32<<20))
	if err != nil || !json.Valid(body) {
		writeJSON(w, 400, map[string]string{"error": "invalid JSON body"})
		return
	}
	publicID := newPublicID()
	var parsed struct {
		ClientID string `json:"client_id"`
	}
	_ = json.Unmarshal(body, &parsed)
	req := domain.WorkloadRequest{Plane: domain.PlaneComfy, Adapter: "comfy", WorkloadType: "comfy.workflow", Payload: body, ArtifactRefs: comfyArtifactRefs(body), ItemID: publicID, OperationVersion: "v1", IdempotencyKey: r.Header.Get("Idempotency-Key"), QoS: domain.QoSNormal, QueuePolicy: domain.QueueWait, Disruption: domain.DisruptionLocked, Egress: domain.EgressLocalOnly, Recoverable: true}
	refs, paths, missing := s.comfyInputArtifacts(p.OwnerID, body)
	if len(missing) > 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "missing Comfy input file(s): " + strings.Join(missing, ", ")})
		return
	}
	req.ArtifactRefs = uniqueStrings(append(req.ArtifactRefs, refs...))
	req.ComfyInputPaths = paths
	if err := s.prepareRequest(r, p, &req); err != nil {
		writeJSON(w, 403, map[string]string{"error": err.Error()})
		return
	}
	row, _, err := s.workloads.Submit(r.Context(), req)
	if err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	mapping := &domain.PromptMapping{PublicPromptID: publicID, WorkloadID: row.Request.ID, ClientID: parsed.ClientID}
	if row.Plan != nil {
		mapping.TargetID = row.Plan.TargetID
	}
	if row.Execution != nil {
		mapping.BackendPromptID = row.Execution.ExternalID
	}
	if err := s.workloadStore.SavePromptMapping(r.Context(), mapping); err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	response := map[string]any{"prompt_id": publicID, "number": 0, "node_errors": map[string]any{}}
	if row.Decision.Blocker != "" {
		response["lb_blocker"] = row.Decision.Blocker
	}
	if row.Decision.EstimatedStart != nil {
		response["lb_eta"] = row.Decision.EstimatedStart.UTC().Format(time.RFC3339)
	}
	writeJSON(w, http.StatusOK, response)
}

func newPublicID() string {
	return strings.TrimPrefix(fmt.Sprintf("%d-%d", time.Now().UnixNano(), time.Now().UnixMilli()), "-")
}

func comfyUploadKey(owner, subfolder, name string) string {
	return owner + "\x00" + strings.Trim(strings.ReplaceAll(subfolder, "\\", "/"), "/") + "\x00" + name
}

// comfyInputArtifacts resolves upload-capable Load nodes before admission. This
// avoids spending queue time on a graph that refers to a file the gateway has
// never received.
func (s *Server) comfyInputArtifacts(owner string, body []byte) ([]string, map[string]string, []string) {
	var envelope struct {
		Prompt        map[string]json.RawMessage `json:"prompt"`
		ManagedChunks []struct {
			Prompt map[string]json.RawMessage `json:"prompt"`
		} `json:"managed_chunks"`
	}
	if json.Unmarshal(body, &envelope) != nil {
		return nil, nil, nil
	}
	graphs := []map[string]json.RawMessage{envelope.Prompt}
	for _, chunk := range envelope.ManagedChunks {
		graphs = append(graphs, chunk.Prompt)
	}
	s.comfyUploadMu.RLock()
	uploads := make(map[string]string, len(s.comfyUploads))
	for key, ref := range s.comfyUploads {
		uploads[key] = ref
	}
	s.comfyUploadMu.RUnlock()
	var refs, missing []string
	paths := make(map[string]string)
	seenRefs, seenMissing := map[string]bool{}, map[string]bool{}
	for _, prompt := range graphs {
		for _, raw := range prompt {
			var node struct {
				Class  string                     `json:"class_type"`
				Inputs map[string]json.RawMessage `json:"inputs"`
			}
			if json.Unmarshal(raw, &node) != nil || node.Inputs == nil || !strings.HasPrefix(node.Class, "Load") {
				continue
			}
			for _, key := range []string{"image", "video", "audio", "file"} {
				var name string
				if json.Unmarshal(node.Inputs[key], &name) != nil || name == "" {
					continue
				}
				var subfolder string
				_ = json.Unmarshal(node.Inputs["subfolder"], &subfolder)
				if strings.ContainsAny(name, "/\\") {
					name = strings.ReplaceAll(name, "\\", "/")
					folder := strings.Trim(strings.ReplaceAll(filepath.Dir(name), "\\", "/"), "/")
					if folder != "." && folder != "" {
						subfolder = folder
					}
					name = filepath.Base(name)
				}
				artifactID := uploads[comfyUploadKey(owner, subfolder, name)]
				if artifactID == "" {
					// Older clients often omit subfolder when the uploaded file is in
					// the input root, so this also validates that canonical location.
					artifactID = uploads[comfyUploadKey(owner, "", name)]
				}
				if artifactID == "" && s.comfyInputExists(name, subfolder) {
					continue
				}
				if artifactID == "" {
					label := name
					if subfolder != "" {
						label = subfolder + "/" + name
					}
					if !seenMissing[label] {
						missing = append(missing, label)
						seenMissing[label] = true
					}
				} else if !seenRefs[artifactID] {
					refs = append(refs, artifactID)
					seenRefs[artifactID] = true
					paths[artifactID] = strings.Trim(strings.Trim(subfolder, "/")+"/"+name, "/")
				}
			}
		}
	}
	sort.Strings(missing)
	return refs, paths, missing
}

func (s *Server) comfyInputExists(name, subfolder string) bool {
	if s.workloads == nil {
		return false
	}
	query := url.Values{"filename": []string{name}, "subfolder": []string{subfolder}, "type": []string{"input"}}
	for _, target := range s.workloads.Targets() {
		if target.Adapter != "comfy" || !target.Enabled {
			continue
		}
		requestURL := strings.TrimRight(target.Endpoint, "/") + "/view?" + query.Encode()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
		if err == nil && target.Authorization != "" {
			request.Header.Set("Authorization", target.Authorization)
		}
		if err == nil {
			response, requestErr := http.DefaultClient.Do(request)
			if requestErr == nil {
				_ = response.Body.Close()
				cancel()
				if response.StatusCode == http.StatusOK {
					return true
				}
				continue
			}
		}
		cancel()
	}
	return false
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]bool, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value != "" && !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	return out
}

func comfyArtifactRefs(body []byte) []string {
	var value any
	if json.Unmarshal(body, &value) != nil {
		return nil
	}
	seen := make(map[string]struct{})
	var visit func(any)
	visit = func(current any) {
		switch typed := current.(type) {
		case string:
			if len(typed) == 36 && strings.HasPrefix(typed, "art-") {
				if _, err := hex.DecodeString(strings.TrimPrefix(typed, "art-")); err == nil {
					seen[typed] = struct{}{}
				}
			}
		case []any:
			for _, item := range typed {
				visit(item)
			}
		case map[string]any:
			for _, item := range typed {
				visit(item)
			}
		}
	}
	visit(value)
	refs := make([]string, 0, len(seen))
	for ref := range seen {
		refs = append(refs, ref)
	}
	sort.Strings(refs)
	return refs
}

func (s *Server) comfyRow(w http.ResponseWriter, r *http.Request, p Principal, publicID string) (*domain.Workload, bool) {
	mapping, err := s.workloadStore.GetPromptMapping(r.Context(), publicID)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, 404, map[string]string{"error": "prompt not found"})
		return nil, false
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
		return nil, false
	}
	if mapping == nil || mapping.WorkloadID == "" {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
		return nil, false
	}
	row, err := s.workloads.Get(r.Context(), mapping.WorkloadID)
	if errors.Is(err, store.ErrNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "prompt not found"})
		return nil, false
	}
	if err != nil || row == nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
		return nil, false
	}
	if !hasScope(p, "admin") && row.Request.OwnerID != p.OwnerID {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "prompt not found"})
		return nil, false
	}
	if mapping.PublicPromptID != publicID || row.Request.ID != mapping.WorkloadID || row.Request.ItemID != publicID || row.Request.Plane != domain.PlaneComfy || row.Request.Adapter != "comfy" || (mapping.TargetID != "" && (row.Plan == nil || row.Plan.TargetID != mapping.TargetID)) || (mapping.BackendPromptID != "" && row.Execution != nil && row.Execution.ExternalID != "" && mapping.BackendPromptID != row.Execution.ExternalID) {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
		return nil, false
	}
	return row, true
}

const (
	comfyHistoryMaxInputBytes  = 8 << 20
	comfyHistoryMaxOutputBytes = 16 << 20
	comfyHistoryMaxRows        = 500
)

var errComfyHistoryTooLarge = errors.New("Comfy history exceeds public response bounds")

func duplicateFreeJSON(raw []byte) error {
	if !utf8.Valid(raw) {
		return errors.New("invalid UTF-8 JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var scan func() error
	scan = func() error {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		delim, isDelim := token.(json.Delim)
		if !isDelim {
			return nil
		}
		switch delim {
		case '{':
			seen := make(map[string]struct{})
			for decoder.More() {
				keyToken, err := decoder.Token()
				if err != nil {
					return err
				}
				key, ok := keyToken.(string)
				if !ok {
					return errors.New("invalid object key")
				}
				if _, exists := seen[key]; exists {
					return errors.New("duplicate object key")
				}
				seen[key] = struct{}{}
				if err := scan(); err != nil {
					return err
				}
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim('}') {
				return errors.New("invalid object end")
			}
		case '[':
			for decoder.More() {
				if err := scan(); err != nil {
					return err
				}
			}
			end, err := decoder.Token()
			if err != nil || end != json.Delim(']') {
				return errors.New("invalid array end")
			}
		default:
			return errors.New("unexpected JSON delimiter")
		}
		return nil
	}
	if err := scan(); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}

func comfyExpectedGraphCount(payload json.RawMessage) (int, error) {
	if len(payload) == 0 || len(payload) > comfyHistoryMaxInputBytes || duplicateFreeJSON(payload) != nil {
		return 0, errors.New("invalid Comfy request payload")
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(payload, &body); err != nil || body == nil {
		return 0, errors.New("invalid Comfy request payload")
	}
	if chunksRaw, exists := body["managed_chunks"]; exists {
		var chunks []json.RawMessage
		if json.Unmarshal(chunksRaw, &chunks) != nil {
			return 0, errors.New("invalid managed Comfy chunks")
		}
		if len(chunks) > 0 {
			for _, chunkRaw := range chunks {
				var chunk map[string]json.RawMessage
				if json.Unmarshal(chunkRaw, &chunk) != nil || chunk == nil {
					return 0, errors.New("invalid managed Comfy chunk")
				}
				var prompt map[string]json.RawMessage
				if json.Unmarshal(chunk["prompt"], &prompt) != nil || len(prompt) == 0 {
					return 0, errors.New("invalid managed Comfy prompt")
				}
			}
			return len(chunks), nil
		}
	}
	var prompt map[string]json.RawMessage
	if json.Unmarshal(body["prompt"], &prompt) != nil || len(prompt) == 0 {
		return 0, errors.New("invalid Comfy prompt")
	}
	return 1, nil
}

func normalizeComfyHistory(row *domain.Workload, publicID string) (json.RawMessage, error) {
	if row == nil || publicID == "" || row.Request.ItemID != publicID || row.Request.Plane != domain.PlaneComfy || row.Request.Adapter != "comfy" {
		return nil, errors.New("invalid Comfy workload identity")
	}
	if len(row.InlineOutput) > comfyHistoryMaxInputBytes {
		return nil, errComfyHistoryTooLarge
	}
	if len(row.InlineOutput) == 0 || duplicateFreeJSON(row.InlineOutput) != nil {
		return nil, errors.New("invalid Comfy history JSON")
	}
	graphCount, err := comfyExpectedGraphCount(row.Request.Payload)
	if err != nil {
		return nil, err
	}
	var backend map[string]json.RawMessage
	if err := json.Unmarshal(row.InlineOutput, &backend); err != nil || backend == nil || len(backend) == 0 {
		return nil, errors.New("invalid Comfy history object")
	}
	if graphCount == 1 && len(backend) != 1 || graphCount > 1 && len(backend) != graphCount {
		return nil, errors.New("Comfy history graph count mismatch")
	}
	managedExecution := row.Plan != nil && row.Plan.RuntimeProtocol == "managed_comfy_v1"
	if graphCount == 1 && !managedExecution && row.Execution != nil && row.Execution.ExternalID != "" {
		if _, exists := backend[row.Execution.ExternalID]; !exists {
			return nil, errors.New("Comfy execution identity mismatch")
		}
	}
	for backendID, rawRecord := range backend {
		if backendID == "" || len(rawRecord) == 0 || len(rawRecord) > comfyHistoryMaxInputBytes || duplicateFreeJSON(rawRecord) != nil {
			return nil, errors.New("invalid Comfy history record")
		}
		var record map[string]json.RawMessage
		if json.Unmarshal(rawRecord, &record) != nil || record == nil || len(record) == 0 {
			return nil, errors.New("invalid Comfy history record")
		}
		var outputs map[string]json.RawMessage
		if json.Unmarshal(record["outputs"], &outputs) != nil || outputs == nil {
			return nil, errors.New("invalid Comfy history outputs")
		}
		var status struct {
			StatusStr string `json:"status_str"`
			Completed bool   `json:"completed"`
		}
		if json.Unmarshal(record["status"], &status) != nil || status.StatusStr != "success" || !status.Completed {
			return nil, errors.New("invalid Comfy history status")
		}
		if promptRaw, present := record["prompt"]; present {
			var promptTuple []json.RawMessage
			if json.Unmarshal(promptRaw, &promptTuple) != nil || len(promptTuple) < 2 {
				return nil, errors.New("invalid Comfy history prompt tuple")
			}
			var tupleID string
			if json.Unmarshal(promptTuple[1], &tupleID) != nil || tupleID != backendID {
				return nil, errors.New("Comfy history prompt identity mismatch")
			}
			publicJSON, _ := json.Marshal(publicID)
			promptTuple[1] = publicJSON
			promptJSON, _ := json.Marshal(promptTuple)
			record["prompt"] = promptJSON
			rewritten, _ := json.Marshal(record)
			backend[backendID] = rewritten
		}
	}
	var normalized json.RawMessage
	if graphCount == 1 {
		for _, record := range backend {
			normalized = append([]byte(nil), record...)
		}
	} else {
		normalized, err = json.Marshal(backend)
		if err != nil {
			return nil, err
		}
	}
	publicOutput, err := json.Marshal(map[string]json.RawMessage{publicID: normalized})
	if err != nil {
		return nil, err
	}
	if len(publicOutput) > comfyHistoryMaxOutputBytes {
		return nil, errComfyHistoryTooLarge
	}
	return publicOutput, nil
}

func (s *Server) handleComfyHistory(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "comfy:read")
	if !ok {
		return
	}
	if !allowsAdapter(p, "comfy") {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "insufficient_scope"})
		return
	}
	id := r.PathValue("id")
	row, ok := s.comfyRow(w, r, p, id)
	if !ok {
		return
	}
	if row.Status != domain.WorkloadSucceeded {
		writeJSON(w, 200, map[string]any{})
		return
	}
	normalized, err := normalizeComfyHistory(row, id)
	if err != nil {
		if errors.Is(err, errComfyHistoryTooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "history limit exceeded"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(normalized)
}

func (s *Server) handleComfyHistoryAll(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "comfy:read")
	if !ok {
		return
	}
	if !allowsAdapter(p, "comfy") {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "insufficient_scope"})
		return
	}
	if s.workloads == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "history unavailable"})
		return
	}
	// Validate identities and the existing row cap using owner/plane summaries;
	// only successful rows need payloads and outputs for history normalization.
	f := ownerWorkloadFilter(p)
	f.Plane = domain.PlaneComfy
	rows, err := s.workloads.QuerySummaries(r.Context(), f)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
		return
	}
	out := make(map[string]json.RawMessage)
	outputBytes := 2
	ownedRows := 0
	seenIDs := make(map[string]struct{})
	for _, row := range rows {
		if row == nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
			return
		}
		if row.Request.Plane != domain.PlaneComfy || (!hasScope(p, "admin") && row.Request.OwnerID != p.OwnerID) {
			continue
		}
		ownedRows++
		if ownedRows > comfyHistoryMaxRows {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "history limit exceeded"})
			return
		}
		if row.Request.Adapter != "comfy" || row.Request.ItemID == "" {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
			return
		}
		if _, duplicate := seenIDs[row.Request.ItemID]; duplicate {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
			return
		}
		seenIDs[row.Request.ItemID] = struct{}{}
		if row.Status != domain.WorkloadSucceeded {
			continue
		}
		if _, duplicate := out[row.Request.ItemID]; duplicate {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
			return
		}
		row, err := s.workloads.Get(r.Context(), row.Request.ID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
			return
		}
		normalized, err := normalizeComfyHistory(row, row.Request.ItemID)
		if err != nil {
			if errors.Is(err, errComfyHistoryTooLarge) {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "history limit exceeded"})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
			return
		}
		publicKey, err := json.Marshal(row.Request.ItemID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
			return
		}
		outputBytes += len(publicKey) + len(normalized) + 3
		if outputBytes > comfyHistoryMaxOutputBytes {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "history limit exceeded"})
			return
		}
		var entry map[string]json.RawMessage
		if json.Unmarshal(normalized, &entry) != nil || len(entry) != 1 {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "history unavailable"})
			return
		}
		out[row.Request.ItemID] = entry[row.Request.ItemID]
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleComfyQueue(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "comfy:read")
	if !ok {
		return
	}
	rows, _ := s.comfyQueueSummaries(r, p)
	running := []any{}
	pending := []any{}
	for _, row := range rows {
		if row.CancellationOwner != "" || row.Request.Plane != domain.PlaneComfy || (!hasScope(p, "admin") && row.Request.OwnerID != p.OwnerID) {
			continue
		}
		row, err := s.workloads.Get(r.Context(), row.Request.ID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "queue unavailable"})
			return
		}
		entry := []any{0, row.Request.ItemID, json.RawMessage(row.Request.Payload)}
		if row.Status == domain.WorkloadRunning {
			running = append(running, entry)
		} else if row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting {
			pending = append(pending, entry)
		}
	}
	writeJSON(w, 200, map[string]any{"queue_running": running, "queue_pending": pending})
}

func (s *Server) handleComfyQueueMutation(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "comfy:cancel")
	if !ok {
		return
	}
	var body struct {
		Delete []string `json:"delete"`
	}
	if decodeJSONLimit(r, &body, 1<<20) != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid body"})
		return
	}
	for _, id := range body.Delete {
		if row, found := s.comfyRow(w, r, p, id); found {
			if err := s.workloads.Cancel(r.Context(), row.Request.ID, p.OwnerID, hasScope(p, "admin")); err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error(), "prompt_id": id})
				return
			}
		}
	}
	writeJSON(w, 200, map[string]any{})
}

func (s *Server) handleComfyWS(w http.ResponseWriter, r *http.Request) {
	p, ok := s.authenticate(r)
	if !ok || !hasScope(p, "comfy:read") {
		http.Error(w, "unauthorized", 401)
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	rows, _ := s.comfyQueueSummaries(r, p)
	queueRemaining := 0
	for _, row := range rows {
		if row.CancellationOwner == "" && row.Request.Plane == domain.PlaneComfy && (hasScope(p, "admin") || row.Request.OwnerID == p.OwnerID) && (row.Status == domain.WorkloadQueued || row.Status == domain.WorkloadWaiting || row.Status == domain.WorkloadRunning) {
			queueRemaining++
		}
	}
	if err := wsjson.Write(r.Context(), conn, map[string]any{"type": "status", "data": map[string]any{"status": map[string]any{"exec_info": map[string]int{"queue_remaining": queueRemaining}}, "sid": r.URL.Query().Get("clientId")}}); err != nil {
		return
	}
	events, unsubscribe := s.workloads.Subscribe()
	defer unsubscribe()
	for {
		select {
		case <-r.Context().Done():
			return
		case event, open := <-events:
			if !open {
				return
			}
			if !hasScope(p, "admin") && event.OwnerID != p.OwnerID {
				continue
			}
			row, err := s.workloads.Get(r.Context(), event.WorkloadID)
			if err != nil || row.Request.Plane != domain.PlaneComfy {
				continue
			}
			messageType := event.Type
			data := map[string]any{"prompt_id": row.Request.ItemID, "workload_id": event.WorkloadID}
			switch event.Type {
			case "workload.admitted":
				messageType = "execution_start"
			case "workload.progress":
				messageType = "progress"
				data["value"] = row.Progress
				data["max"] = 1
			case "workload.succeeded":
				messageType = "executing"
				data["node"] = nil
			case "workload.failed":
				messageType = "execution_error"
				data["exception_message"] = row.Error
			case "workload.cancelled":
				messageType = "execution_interrupted"
			}
			message := map[string]any{"type": messageType, "data": data}
			if err := wsjson.Write(r.Context(), conn, message); err != nil {
				return
			}
		}
	}
}

func (s *Server) handleUploadImage(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "artifacts:write")
	if !ok {
		return
	}
	if s.artifacts == nil {
		writeJSON(w, 503, map[string]string{"error": "artifact store unavailable"})
		return
	}
	if err := r.ParseMultipartForm(32 << 20); err != nil {
		writeJSON(w, 400, map[string]string{"error": "invalid multipart upload"})
		return
	}
	name := strings.TrimSpace(filepath.Base(strings.ReplaceAll(r.FormValue("filename"), "\\", "/")))
	file, header, err := r.FormFile("image")
	if err != nil {
		writeJSON(w, 400, map[string]string{"error": "image part is required"})
		return
	}
	defer file.Close()
	if name == "." || name == "" {
		name = filepath.Base(strings.ReplaceAll(header.Filename, "\\", "/"))
	}
	subfolder := strings.Trim(strings.ReplaceAll(r.FormValue("subfolder"), "\\", "/"), "/")
	for _, part := range strings.Split(subfolder, "/") {
		if part == ".." || part == "." {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid subfolder"})
			return
		}
	}
	if name == "." || name == "" || strings.Contains(name, "/") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid filename"})
		return
	}
	typeName := r.FormValue("type")
	if typeName == "" {
		typeName = "input"
	}
	if typeName != "input" && typeName != "temp" && typeName != "output" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid upload type"})
		return
	}
	key := comfyUploadKey(p.OwnerID, subfolder, name)
	s.comfyUploadMu.Lock()
	if s.comfyUploads == nil {
		s.comfyUploads = make(map[string]string)
	}
	if s.comfyUploadNames == nil {
		s.comfyUploadNames = make(map[string]bool)
	}
	sharedKey := comfyUploadKey("", subfolder, name)
	if (s.comfyUploadNames[sharedKey] || s.comfyInputExists(name, subfolder)) && r.FormValue("overwrite") != "true" {
		ext := filepath.Ext(name)
		stem := strings.TrimSuffix(name, ext)
		for n := 1; ; n++ {
			candidate := fmt.Sprintf("%s_%d%s", stem, n, ext)
			candidateKey := comfyUploadKey(p.OwnerID, subfolder, candidate)
			candidateSharedKey := comfyUploadKey("", subfolder, candidate)
			if !s.comfyUploadNames[candidateSharedKey] && !s.comfyInputExists(candidate, subfolder) {
				name, key = candidate, candidateKey
				sharedKey = candidateSharedKey
				break
			}
		}
	}
	artifact, err := s.artifacts.Put(r.Context(), p.OwnerID, "", name, header.Header.Get("Content-Type"), file)
	if err != nil {
		s.comfyUploadMu.Unlock()
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	s.comfyUploads[key] = artifact.ID
	s.comfyUploadNames[sharedKey] = true
	s.comfyUploadMu.Unlock()
	writeJSON(w, 200, map[string]any{"name": name, "subfolder": subfolder, "type": typeName})
}

func (s *Server) handleViewArtifact(w http.ResponseWriter, r *http.Request) {
	p, ok := s.requirePrincipal(w, r, "artifacts:read")
	if !ok {
		return
	}
	if s.artifacts == nil {
		writeJSON(w, 503, map[string]string{"error": "artifact store unavailable"})
		return
	}
	id := r.URL.Query().Get("artifact_id")
	if id == "" {
		id = r.URL.Query().Get("filename")
	}
	if id != "" && !strings.HasPrefix(id, "art-") {
		filename := strings.ReplaceAll(id, "\\", "/")
		subfolder := r.URL.Query().Get("subfolder")
		if strings.Contains(filename, "/") {
			if folder := filepath.Dir(filename); folder != "." && folder != "" {
				subfolder = folder
			}
			filename = filepath.Base(filename)
		}
		s.comfyUploadMu.RLock()
		id = s.comfyUploads[comfyUploadKey(p.OwnerID, subfolder, filename)]
		s.comfyUploadMu.RUnlock()
	}
	artifact, reader, err := s.artifacts.Open(r.Context(), id)
	if err != nil || artifact == nil || reader == nil {
		if reader != nil {
			_ = reader.Close()
		}
		writeJSON(w, 404, map[string]string{"error": "artifact not found"})
		return
	}
	if !hasScope(p, "admin") && artifact.OwnerID != p.OwnerID {
		_ = reader.Close()
		writeJSON(w, 404, map[string]string{"error": "artifact not found"})
		return
	}
	defer reader.Close()
	if artifact.MediaType != "" {
		w.Header().Set("Content-Type", artifact.MediaType)
	}
	w.Header().Set("Content-Length", strconv.FormatInt(artifact.Size, 10))
	w.Header().Set("ETag", `"`+artifact.SHA256+`"`)
	_, _ = io.Copy(w, reader)
}

func decodeJSONLimit(r *http.Request, out any, limit int64) error {
	decoder := json.NewDecoder(io.LimitReader(r.Body, limit))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		return fmt.Errorf("invalid request: %w", err)
	}
	return nil
}

// openAIBusyStatus maps a blocker code to the HTTP status. 429 tells clients
// a retry can succeed once load or a transition clears; 503 means no route
// can serve the request until an operator or node changes something.
func openAIBusyStatus(code domain.AdmissionBlocker) (int, string) {
	switch code {
	case domain.BlockerNodeOffline, domain.BlockerRuntimeUnsupported:
		return http.StatusServiceUnavailable, "service_unavailable"
	}
	return http.StatusTooManyRequests, "capacity_unavailable"
}

func writeOpenAIBusy(w http.ResponseWriter, row *domain.Workload) {
	decision := row.Decision
	code := decision.BlockerCode
	if code == "" {
		code = workloads.ClassifyBlocker(strings.Join(append([]string{decision.Blocker}, decision.Alternatives...), " "))
	}
	retryAt := decision.RetryAfter
	if retryAt == nil {
		retryAt = decision.EstimatedStart
	}
	retrySeconds := 1
	if retryAt != nil {
		if seconds := int(time.Until(*retryAt).Seconds()); seconds > retrySeconds {
			retrySeconds = seconds
		}
	}
	w.Header().Set("Retry-After", strconv.Itoa(retrySeconds))
	status, errorType := openAIBusyStatus(code)
	message := decision.Blocker
	if len(decision.Alternatives) > 0 {
		message += ": " + strings.Join(decision.Alternatives, "; ")
	}
	errorCode := string(code)
	if row.Status == domain.WorkloadRejected && strings.Contains(decision.Blocker, "context tokens per request") {
		// What OpenAI clients expect for a prompt too long for the model.
		status, errorType, errorCode, message = http.StatusBadRequest, "invalid_request_error", "context_length_exceeded", decision.Blocker
		w.Header().Del("Retry-After")
	}
	body := map[string]any{"error": map[string]any{"message": message, "type": errorType, "code": errorCode, "workload_id": row.Request.ID}, "admission": decision, "retry_after_seconds": retrySeconds}
	if decision.NotificationID != "" {
		body["notification_id"] = decision.NotificationID
	}
	writeJSON(w, status, body)
}

// openAIQueueDefaults are the controller-wide fallbacks used when neither the
// request nor the credential chooses a queue policy or wait bound.
func (s *Server) openAIQueueDefaults() (string, int) {
	if s.cfg == nil {
		return "", 0
	}
	return s.cfg.Workloads.OpenAIDefaultQueuePolicy, s.cfg.Workloads.OpenAIDefaultMaxWaitSeconds
}

// openAISchedulingControls resolves priority, queue policy and wait bound for
// an OpenAI-compatible request: governor body fields, then X-VRAM-* headers,
// then the credential defaults, then workloads.openai_default_*. Priority is
// clamped later by prepareRequest.
func openAISchedulingControls(r *http.Request, p Principal, bodyPriority *int, bodyQueue string, bodyWait *int, defaultQueue string, defaultWait int) (int, domain.QueuePolicy, time.Duration) {
	priority := p.DefaultPriority
	if header := strings.TrimSpace(r.Header.Get("X-VRAM-Priority")); header != "" {
		if value, err := strconv.Atoi(header); err == nil {
			priority = value
		}
	}
	if bodyPriority != nil {
		priority = *bodyPriority
	}
	queue := strings.TrimSpace(defaultQueue)
	if credential := strings.TrimSpace(p.DefaultQueuePolicy); credential != "" {
		queue = credential
	}
	if header := strings.TrimSpace(r.Header.Get("X-VRAM-Queue-Policy")); header != "" {
		queue = header
	}
	if strings.TrimSpace(bodyQueue) != "" {
		queue = strings.TrimSpace(bodyQueue)
	}
	waitSeconds := defaultWait
	if p.MaxQueueWaitSeconds != 0 {
		waitSeconds = p.MaxQueueWaitSeconds
	}
	if header := strings.TrimSpace(r.Header.Get("X-VRAM-Max-Wait-Seconds")); header != "" {
		if value, err := strconv.Atoi(header); err == nil {
			waitSeconds = value
		}
	}
	if bodyWait != nil {
		waitSeconds = *bodyWait
	}
	if waitSeconds <= 0 {
		waitSeconds = 0
	}
	if limit := p.MaxQueueWaitSeconds; limit > 0 && (waitSeconds == 0 || waitSeconds > limit) {
		waitSeconds = limit
	}
	policy := domain.QueueFailFast
	if strings.EqualFold(queue, string(domain.QueueWait)) {
		policy = domain.QueueWait
	}
	return priority, policy, time.Duration(waitSeconds) * time.Second
}

// waitForOpenAIAdmission polls a queued workload until the scheduler admits
// it (any non-waiting state), the request context ends, or maxWait elapses.
// keepalive, when set, is called about every openAIQueueKeepalive with the
// waiting row.
func (s *Server) waitForOpenAIAdmission(ctx context.Context, id string, maxWait time.Duration, keepalive func(*domain.Workload)) (*domain.Workload, error) {
	// A nil deadline keeps unbounded waits tied to the client connection.
	var deadline <-chan time.Time
	if maxWait > 0 {
		timer := time.NewTimer(maxWait)
		defer timer.Stop()
		deadline = timer.C
	}
	// Every queued request polls the store; at 100 ms a burst of ~600 requests
	// made 6,000 reads a second and exhausted PostgreSQL connections.
	ticker := time.NewTicker(openAIQueuePoll)
	defer ticker.Stop()
	nextKeepalive := time.Now().Add(openAIQueueKeepalive)
	for {
		if s.workloads.Draining() {
			return nil, workloads.ErrDraining
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-deadline:
			return nil, fmt.Errorf("%w: queue wait exceeded %s", errOpenAIQueueWaitExceeded, maxWait)
		case <-ticker.C:
		}
		// still listed as queued by the last admission pass: no row read
		// needed until it leaves the queue or a keepalive is due
		keepaliveDue := keepalive != nil && time.Now().After(nextKeepalive)
		if !keepaliveDue && s.workloads.StillQueued(id, 2*time.Second) {
			continue
		}
		row, err := s.workloads.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		if row.Status != domain.WorkloadWaiting && row.Status != domain.WorkloadQueued {
			return row, nil
		}
		if keepaliveDue {
			keepalive(row)
			nextKeepalive = time.Now().Add(openAIQueueKeepalive)
		}
	}
}

// openAIQueueKeepalive is how often a queued stream gets an SSE comment.
var openAIQueueKeepalive = 15 * time.Second

// openAIQueuePoll is how often a queued request rechecks its workload.
var openAIQueuePoll = 500 * time.Millisecond

var errOpenAIQueueWaitExceeded = errors.New("admission wait timeout")

var errOpenAIModelNotFound = errors.New("model does not exist; GET /v1/models lists the available models")

func (s *Server) openAIModelReconnectPending(ctx context.Context, p Principal, model string) bool {
	now := time.Now()
	s.nodeConnMu.RLock()
	for _, deadline := range s.modelReconnectDeadlines {
		if now.Before(deadline) {
			s.nodeConnMu.RUnlock()
			return true
		}
	}
	s.nodeConnMu.RUnlock()
	if s.nodes == nil || s.workloads == nil || s.cfg == nil {
		return false
	}
	// Unavailable routes retain model identity across a disconnect.
	for _, target := range s.workloads.Targets() {
		if target.Enabled && !target.Quarantined {
			continue
		}
		if target.NodeID == "" || !allowsAdapter(p, target.Adapter) || (!containsString(target.Models, model) && !containsString(target.Models, "*")) {
			continue
		}
		s.nodeConnMu.RLock()
		connection := s.nodeConnections[target.NodeID]
		connected := connection != nil && connection.registered.Load()
		s.nodeConnMu.RUnlock()
		if connected {
			continue
		}
		node, err := s.nodes.GetNode(ctx, target.NodeID)
		if err == nil && now.Before(node.Observed.LastHeartbeat.Add(time.Duration(s.cfg.Liveness.LostAfterSeconds)*time.Second)) {
			return true
		}
	}
	return false
}

// Wait for advertisements before treating a missing route as a typo.
func (s *Server) waitForOpenAIModel(ctx context.Context, p Principal, model string, maxWait time.Duration, keepalive func(*domain.Workload)) error {
	var deadline <-chan time.Time
	if maxWait > 0 {
		timer := time.NewTimer(maxWait)
		defer timer.Stop()
		deadline = timer.C
	}
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	nextKeepalive := time.Now().Add(openAIQueueKeepalive)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Registration publishes routes before clearing its pending flag.
		pending := s.openAIModelReconnectPending(ctx, p, model)
		if s.openAIModelExists(p, model) {
			return nil
		}
		if !pending {
			return errOpenAIModelNotFound
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline:
			return fmt.Errorf("queue wait exceeded %s", maxWait)
		case <-ticker.C:
		}
		if keepalive != nil && time.Now().After(nextKeepalive) {
			keepalive(nil)
			nextKeepalive = time.Now().Add(openAIQueueKeepalive)
		}
	}
}
