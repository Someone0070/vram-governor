package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/securedroutes"
	"vram-governor/internal/store"
)

func (s *Server) routes(dashboardFS http.FileSystem) {
	s.mux.HandleFunc("POST /v1/admin/instances", s.handleCreateInstance)
	s.mux.HandleFunc("GET /v1/admin/instances", s.handleListInstances)
	s.mux.HandleFunc("DELETE /v1/admin/instances/{id}", s.handleDeleteInstance)
	s.mux.HandleFunc("GET /v1/admin/probes", s.handleProbes)
	s.mux.HandleFunc("GET /nodes", s.handleListNodes)
	s.mux.HandleFunc("GET /node/packs/bundle", s.handleNodePackBundle)
	s.mux.HandleFunc("POST /node/runtime-routes-idle", s.handleNodeRuntimeRoutesIdle)
	s.mux.HandleFunc("GET /nodes/{id}", s.handleGetNode)
	s.mux.HandleFunc("GET /admin/api/nodes/{id}/calibrations", s.handleNodeCalibrations)
	s.mux.HandleFunc("POST /admin/api/calibration-runs", s.handleCalibrationRuns)
	s.mux.HandleFunc("GET /admin/api/calibration-runs", s.handleCalibrationRuns)
	s.mux.HandleFunc("DELETE /admin/api/calibration-runs/{run_id}", s.handleCalibrationRuns)
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /v1/admin/trace", s.handleAdminTrace)
	s.mux.HandleFunc("GET /v1/admin/fleet", s.handleAdminFleet)
	s.mux.HandleFunc("GET /v1/admin/ram", s.handleAdminRAM)
	s.mux.HandleFunc("GET /v1/admin/disk", s.handleAdminDisk)
	s.mux.HandleFunc("GET /v1/admin/capability", s.handleCapability)
	s.mux.HandleFunc("GET /v1/admin/progress", s.handleProgress)
	s.mux.HandleFunc("GET /v1/admin/planner", s.handlePlanner)
	s.mux.HandleFunc("POST /v1/admin/planner", s.handlePlannerUpdate)
	s.mux.HandleFunc("GET /v1/admin/planner/decisions", s.handlePlannerDecisions)
	s.mux.HandleFunc("GET /v1/admin/capability/predict", s.handleCapabilityPredict)
	s.mux.HandleFunc("GET /api/v1/health", s.handleHealthz)
	s.mux.HandleFunc(securedroutes.CreateSession, s.handleCreateSession)
	s.mux.HandleFunc("GET /auth/whoami", s.handleWhoAmI)
	s.mux.HandleFunc(securedroutes.DeleteSession, s.handleDeleteSession)
	s.mux.HandleFunc("/ws/node", s.handleNodeWS)
	s.mux.HandleFunc(securedroutes.EnrollNode, s.handleEnrollNode)
	s.mux.HandleFunc(securedroutes.JoinNode, s.handleJoinNode)
	s.mux.HandleFunc("GET /api/v1/nodes/join/status", s.handleNodeJoinStatus)
	s.mux.HandleFunc("GET /api/v1/nodes/join/cert", s.handleJoinCertificate)
	s.mux.HandleFunc("GET /api/v1/nodes/join/assets/{name}", s.handleJoinAsset)
	s.mux.HandleFunc(securedroutes.CreateJoinCode, s.handleCreateNodeJoinCode)
	s.mux.HandleFunc(securedroutes.ListJoinCodes, s.handleListNodeJoinCodes)
	s.mux.HandleFunc(securedroutes.RevokeJoinCode, s.handleRevokeNodeJoinCode)
	s.mux.HandleFunc("GET /node/join.sh", s.handleServeJoinInstaller)
	s.mux.HandleFunc("GET /admin/api/node-enrollments", s.handleListNodeEnrollments)
	s.mux.HandleFunc("POST /admin/api/node-enrollments/{node_id}/revoke", s.handleRevokeNodeEnrollment)

	// Phase 2: runtime + measured-profile surface (architecture.md §33
	// "Runtime" concept list; measurement.md §5 storage). These are
	// node-agent-reported facts, not scheduler actions — no engine
	// start/stop/drain/sleep/wake control endpoints exist yet (later
	// phases wire those through the §34A command channel).
	s.mux.HandleFunc("GET /nodes/{id}/engines", s.handleListEngines)
	s.mux.HandleFunc("POST /nodes/{id}/engines", s.handleReportEngine)
	s.mux.HandleFunc("GET /nodes/{id}/profiles", s.handleListNodeProfiles)
	s.mux.HandleFunc("POST /nodes/{id}/profiles", s.handleReportProfile)
	s.mux.HandleFunc("GET /profiles", s.handleListAllProfiles)

	// Phase 3: work-queue controller API (architecture.md §33 "Jobs").
	s.mux.HandleFunc("POST /jobs", s.handleSubmitJob)
	s.mux.HandleFunc("GET /jobs", s.handleListJobs)
	s.mux.HandleFunc("GET /jobs/{id}", s.handleGetJob)
	s.mux.HandleFunc("POST /jobs/{id}/pause", s.handlePauseJob)
	s.mux.HandleFunc("POST /jobs/{id}/cancel", s.handleCancelJob)

	// Unified workload surface plus OpenAI- and Comfy-compatible gateways.
	s.mux.HandleFunc("GET /api/v1/capabilities", s.handleCreatorCapabilities)
	s.mux.HandleFunc("GET /api/v1/workflows", s.handleListWorkflows)
	s.mux.HandleFunc("GET /api/v1/workflows/{ref}", s.handleGetWorkflow)
	s.mux.HandleFunc("POST /api/v1/workloads", s.handleSubmitWorkload)
	s.mux.HandleFunc("POST /api/v1/workloads/batch", s.handleCreatorBatch)
	s.mux.HandleFunc("GET /api/v1/batches/{batch_id}", s.handleCreatorBatchStatus)
	s.mux.HandleFunc("POST /api/v1/workloads/preview", s.handlePreviewWorkload)
	s.mux.HandleFunc("GET /api/v1/workloads", s.handleListWorkloads)
	s.mux.HandleFunc("GET /api/v1/workloads/{id}", s.handleGetWorkload)
	s.mux.HandleFunc("POST /api/v1/workloads/{id}/cancel", s.handleCancelWorkload)
	s.mux.HandleFunc("POST /api/v1/workloads/{id}/approve", s.handleApproveWorkload)
	s.mux.HandleFunc("POST /api/v1/workloads/{id}/priority", s.handleReprioritizeWorkload)
	s.mux.HandleFunc("GET /api/v1/workloads/{id}/artifacts", s.handleWorkloadArtifacts)
	s.mux.HandleFunc("POST /api/v1/artifacts", s.handleCreatorArtifactUpload)
	s.mux.HandleFunc("GET /api/v1/artifacts/{id}", s.handleCreatorArtifactMetadata)
	s.mux.HandleFunc("GET /api/v1/artifacts/{id}/content", s.handleCreatorArtifactContent)
	s.mux.HandleFunc("GET /api/v1/workloads/{id}/explain", s.handleExplainWorkload)
	s.mux.HandleFunc("GET /api/v1/events", s.handleEvents)
	s.mux.HandleFunc("GET /api/v1/notifications", s.handleNotifications)
	s.mux.HandleFunc("POST /api/v1/working-set", s.handleUpsertWorkingSet)
	s.mux.HandleFunc("DELETE /api/v1/working-set/{phase_id}", s.handleReleaseWorkingSet)
	s.mux.HandleFunc("GET /api/v1/sessions/{session_id}/working-set", s.handleListWorkingSets)
	s.mux.HandleFunc("PUT /api/v1/sessions/{session_id}/working-set/{phase_id}", s.handleUpsertWorkingSet)
	s.mux.HandleFunc("DELETE /api/v1/sessions/{session_id}/working-set/{phase_id}", s.handleReleaseWorkingSet)
	s.mux.HandleFunc("POST /v1/chat/completions", s.handleChatCompletions)
	s.mux.HandleFunc("POST /v1/completions", s.handleCompletions)
	s.mux.HandleFunc("POST /v1/responses", s.handleResponses)
	s.mux.HandleFunc("POST /v1/embeddings", s.handleEmbeddings)
	s.mux.HandleFunc("POST /v1/images/generations", s.handleOpenAIImages)
	s.mux.HandleFunc("POST /v1/audio/speech", s.handleOpenAISpeech)
	s.mux.HandleFunc("POST /v1/audio/transcriptions", s.handleOpenAITranscriptions)
	s.mux.HandleFunc("POST /v1/audio/translations", s.handleOpenAITranslations)
	s.mux.HandleFunc("POST /v1/ocr", s.handleOCR)
	s.mux.HandleFunc("GET /v1/models", s.handleOpenAIModels)
	s.mux.HandleFunc("GET /v1/models/{model...}", s.handleOpenAIModels)
	s.mux.HandleFunc("/comfy/", s.handleComfyUI)
	s.mux.HandleFunc("/comfy", s.handleComfyUI)
	s.mux.HandleFunc("POST /prompt", s.handleComfyPrompt)
	s.mux.HandleFunc("GET /object_info", s.handleComfyObjectInfo)
	s.mux.HandleFunc("GET /system_stats", s.handleComfySystemStats)
	s.mux.HandleFunc("GET /history", s.handleComfyHistoryAll)
	s.mux.HandleFunc("GET /history/{id}", s.handleComfyHistory)
	s.mux.HandleFunc("GET /queue", s.handleComfyQueue)
	s.mux.HandleFunc("POST /queue", s.handleComfyQueueMutation)
	s.mux.HandleFunc("GET /ws", s.handleComfyWS)
	// ComfyUI also serves its API under /api (the current frontend and many
	// clients call /api/object_info); same handlers.
	s.mux.HandleFunc("POST /api/prompt", s.handleComfyPrompt)
	s.mux.HandleFunc("GET /api/object_info", s.handleComfyObjectInfo)
	s.mux.HandleFunc("GET /api/system_stats", s.handleComfySystemStats)
	s.mux.HandleFunc("GET /api/history", s.handleComfyHistoryAll)
	s.mux.HandleFunc("GET /api/history/{id}", s.handleComfyHistory)
	s.mux.HandleFunc("GET /api/queue", s.handleComfyQueue)
	s.mux.HandleFunc("POST /api/queue", s.handleComfyQueueMutation)
	s.mux.HandleFunc("GET /api/ws", s.handleComfyWS)
	s.mux.HandleFunc("POST /upload/image", s.handleUploadImage)
	s.mux.HandleFunc("POST /upload/mask", s.handleUploadImage)
	s.mux.HandleFunc("GET /view", s.handleViewArtifact)
	s.mux.HandleFunc("GET /admin/api/overview", s.handleAdminOverview)
	s.mux.HandleFunc("GET /admin/api/clients", s.handleAdminClients)
	s.mux.HandleFunc("PUT /admin/api/clients/{principal}/pause", s.handleAdminClientPause)
	s.mux.HandleFunc("DELETE /admin/api/clients/{principal}/pause", s.handleAdminClientPause)
	s.mux.HandleFunc("GET /admin/api/accelerators/{id}/reservation", s.handleAdminGetAcceleratorReservation)
	s.mux.HandleFunc("PUT /admin/api/accelerators/{id}/reservation", s.handleAdminPutAcceleratorReservation)
	s.mux.HandleFunc("GET /admin/api/accelerators/{id}/models", s.handleAdminGetAcceleratorModels)
	s.mux.HandleFunc("PUT /admin/api/accelerators/{id}/models", s.handleAdminPutAcceleratorModels)
	s.mux.HandleFunc("GET /admin/api/accelerator-models", s.handleAdminListAcceleratorModels)
	s.mux.HandleFunc("GET /admin/api/smart-plugs", s.handleAdminSmartPlugs)
	s.mux.HandleFunc("GET /admin/api/burst", s.handleAdminBurstStatus)
	s.mux.HandleFunc("POST /admin/api/smart-plugs/{node_id}/power", s.handleAdminSmartPlugPower)
	s.mux.HandleFunc("GET /admin/api/nodes/{id}/telemetry", s.handleAdminNodeTelemetry)
	s.mux.HandleFunc("GET /admin/api/nodes/{id}/power", s.handleAdminNodePower)
	s.mux.HandleFunc("POST /admin/api/nodes/{id}/power", s.handleAdminNodePowerAction)
	s.mux.HandleFunc("PUT /admin/api/nodes/{id}/power-mode", s.handleAdminNodePowerMode)
	s.mux.HandleFunc("GET /admin/api/residency", s.handleAdminResidency)
	s.mux.HandleFunc("POST /admin/api/residency/transition", s.handleAdminResidencyTransition)
	s.mux.HandleFunc("GET /admin/api/node-commands", s.handleListNodeCommands)
	s.mux.HandleFunc("GET /admin/api/controller-history", s.handleControllerHistory)
	s.mux.HandleFunc("POST /admin/api/nodes/{id}/commands", s.handleCreateNodeCommand)
	s.mux.HandleFunc("GET /admin/api/nodes/{id}/setup", s.handleNodeSetup)
	s.mux.HandleFunc("POST /admin/api/nodes/{id}/setup", s.handleSubmitNodeSetup)
	s.mux.HandleFunc("GET /admin/api/nodes/{id}/packs", s.handleNodePacks)
	s.mux.HandleFunc("POST /admin/api/nodes/{id}/packs/{pack}", s.handleNodePackAction)
	s.mux.HandleFunc("POST /admin/api/nodes/{id}/scheduling", s.handleAdminNodeScheduling)
	s.mux.HandleFunc("POST /admin/api/nodes/{id}/drain", s.handleAdminNodeDrain)
	s.mux.HandleFunc("GET /admin/api/integrations", s.handleAdminIntegrations)
	s.mux.HandleFunc("PUT /admin/api/targets/{id}/policy", s.handleAdminTargetPolicy)
	s.mux.HandleFunc("POST /admin/api/targets/{id}/dispatch-quarantine/clear", s.handleClearDispatchQuarantine)
	s.mux.HandleFunc("POST /admin/api/incidents", s.handleCreateIncident)
	s.mux.HandleFunc("GET /admin/api/incidents", s.handleListIncidents)
	s.mux.HandleFunc("GET /admin/api/incidents/{id}", s.handleGetIncident)
	s.mux.HandleFunc("POST /admin/api/incidents/{id}/proposal", s.handleIncidentProposal)
	s.mux.HandleFunc("POST /admin/api/incidents/{id}/escalate", s.handleIncidentEscalation)
	s.mux.HandleFunc("POST /api/agent/v1/incidents", s.handleCreateIncident)
	s.mux.HandleFunc("GET /api/agent/v1/incidents", s.handleListIncidents)
	s.mux.HandleFunc("GET /api/agent/v1/incidents/{id}", s.handleGetIncident)
	s.mux.HandleFunc("POST /api/agent/v1/incidents/{id}/proposal", s.handleIncidentProposal)
	s.mux.HandleFunc("POST /api/agent/v1/incidents/{id}/escalate", s.handleIncidentEscalation)
	s.mux.HandleFunc("GET /api/agent/v1/events", s.handleAgentEvents)

	// The LB's address opens the console. (The old static node page here
	// fetched /nodes without credentials and only ever showed a 401.)
	s.mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/admin/", http.StatusFound)
	})
	_ = dashboardFS
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	// Healthy means the store answers: Postgres died on a full disk
	// (2026-11-06) and this kept saying ok for ~3 days. A lookup of an ID
	// that never exists is cheap; not-found proves the database replied.
	if s.nodes != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		_, err := s.nodes.GetNode(ctx, "__healthz__")
		cancel()
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "degraded", "store": "unavailable"})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (s *Server) handleListNodes(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePrincipal(w, r, "nodes:read"); !ok {
		return
	}
	nodes, err := s.nodes.ListNodes(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, nodes)
}

func (s *Server) handleGetNode(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePrincipal(w, r, "nodes:read"); !ok {
		return
	}
	id := r.PathValue("id")
	n, err := s.nodes.GetNode(r.Context(), id)
	if err != nil {
		if err == store.ErrNotFound {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "node not found"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, n)
}

// handleListEngines returns the managed EngineInstance rows a node agent
// has reported for the given node (architecture.md §33 "GET
// /nodes/{id}/engines").
func (s *Server) handleListEngines(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePrincipal(w, r, "runtime:read"); !ok {
		return
	}
	id := r.PathValue("id")
	engines, err := s.engines.ListEnginesForNode(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, engines)
}

// handleReportEngine lets a node agent report the state of an
// EngineInstance it launched/observed (on-demand probe path in Phase 2;
// later phases push this over the §34A control channel instead). Auth
// uses the same node-bound credential rule as /ws/node.
func (s *Server) handleReportEngine(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, ok := s.requireNodeReporter(w, r, id); !ok {
		return
	}
	var e domain.EngineInstance
	if err := decodeJSONLimit(r, &e, 1<<20); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad engine payload: " + err.Error()})
		return
	}
	e.NodeID = id
	stored, err := s.engines.UpsertEngine(r.Context(), &e)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, stored)
}

// handleListNodeProfiles returns measured PerformanceProfile rows for one
// node (measurement.md §5).
func (s *Server) handleListNodeProfiles(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePrincipal(w, r, "runtime:read"); !ok {
		return
	}
	id := r.PathValue("id")
	profiles, err := s.profiles.ListProfilesForNode(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, profiles)
}

// handleReportProfile lets a node agent persist a PerformanceProfile it
// just measured (on-demand probe path in Phase 2).
func (s *Server) handleReportProfile(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, ok := s.requireNodeReporter(w, r, id); !ok {
		return
	}
	var p domain.PerformanceProfile
	if err := decodeJSONLimit(r, &p, 4<<20); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "bad profile payload: " + err.Error()})
		return
	}
	stored, err := s.profiles.SaveProfile(r.Context(), id, &p)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, stored)
}

// handleListAllProfiles returns every measured profile across all nodes
// (architecture.md §33 "GET /profiles" concept; scheduler feasibility/cost
// stages in later phases read exactly this kind of row).
func (s *Server) handleListAllProfiles(w http.ResponseWriter, r *http.Request) {
	if _, ok := s.requirePrincipal(w, r, "runtime:read"); !ok {
		return
	}
	profiles, err := s.profiles.ListAllProfiles(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, profiles)
}
