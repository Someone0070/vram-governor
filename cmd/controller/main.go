// Command controller runs the unified VRAM Governor control plane, protocol
// gateways, workload scheduler, node channel, and embedded browser interfaces.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"vram-governor/internal/api"
	"vram-governor/internal/artifacts"
	"vram-governor/internal/domain"
	"vram-governor/internal/jobs"
	"vram-governor/internal/logging"
	"vram-governor/internal/planner"
	"vram-governor/internal/store"
	"vram-governor/internal/workloads"
	"vram-governor/web/dashboard"
	"vram-governor/web/ui"
)

func main() {
	cfg, checked, err := prepareController(os.Args[1:], os.Stdout, os.Stderr)
	if err != nil {
		panic(err)
	}
	if checked {
		return
	}
	log := logging.New("controller", cfg.LogLevel)
	memoryCtx, stopMemory := context.WithCancel(context.Background())
	defer stopMemory()
	planner.MonitorMemory(memoryCtx, time.Duration(cfg.Jobs.ReaperIntervalMillis)*time.Millisecond, log)
	startProfiler()

	if cfg.Auth.SharedToken == "" && len(cfg.Auth.Credentials) == 0 {
		log.Warn("no credentials configured — authenticated API and node channels will reject all callers")
	}

	var controllerStore store.Store = store.NewMemoryStore()
	if cfg.DatabaseURL != "" {
		connectCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		postgresStore, openErr := store.OpenPostgresWorkloadStore(connectCtx, cfg.DatabaseURL)
		cancel()
		if openErr != nil {
			log.Error("PostgreSQL controller store unavailable", "err", openErr)
			os.Exit(1)
		}
		defer postgresStore.Close()
		controllerStore = postgresStore
	}
	if importCalibrationPath != "" {
		backing, ok := controllerStore.(store.CapabilityStore)
		if !ok {
			log.Error("controller store cannot hold capability observations")
			os.Exit(1)
		}
		importCtx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		count, importErr := api.ImportCalibrationFile(importCtx, backing, importCalibrationPath)
		cancel()
		if importErr != nil {
			log.Error("calibration import failed", "err", importErr)
			os.Exit(1)
		}
		fmt.Printf("calibration import: %d imported, %d skipped\n", count.Imported, count.Skipped)
		return
	}

	// Legacy job compatibility uses deterministic in-process workers by
	// default. Unified GPU workloads use the adapter targets configured below.
	jobsMgr := jobs.NewManager(log,
		controllerStore,
		time.Duration(cfg.Jobs.LeaseTTLSeconds)*time.Second,
		time.Duration(cfg.Jobs.ReaperIntervalMillis)*time.Millisecond,
		cfg.Jobs.DefaultMaxAttempts,
	)
	// The legacy /jobs queue only has simulated workers: in production it is
	// left unwired (its routes answer 501) instead of returning made-up
	// results. Real GPU work goes through the unified workload API.
	var serverJobs *jobs.Manager
	if !cfg.Production {
		registerVerificationMockWorkers(jobsMgr)
		serverJobs = jobsMgr
	}

	var workloadStore store.WorkloadStore = controllerStore
	workloadMgr := workloads.NewManager(log, workloadStore, time.Duration(cfg.Workloads.LeaseTTLSeconds)*time.Second)
	workloadMgr.SetLLMScheduler(cfg.LLMScheduler)
	workloadMgr.SetPausedPrincipals(cfg.Workloads.PausedPrincipals)
	pauseCtx, cancelPauseLoad := context.WithTimeout(context.Background(), 10*time.Second)
	pauseErr := workloadMgr.RefreshClientPauses(pauseCtx)
	cancelPauseLoad()
	if pauseErr != nil {
		log.Error("load client pauses", "error", pauseErr)
		os.Exit(1)
	}
	workloadMgr.SetDispatchActorV1(workloads.DispatchActorConfig{
		Enabled: cfg.Workloads.DispatchActorV1.Enabled, Routes: cfg.Workloads.DispatchActorV1.Routes,
		EngineQueueFactor: cfg.Workloads.DispatchActorV1.EngineQueueFactor,
		MetricsStaleAfter: time.Duration(cfg.Workloads.DispatchActorV1.MetricsStaleMS) * time.Millisecond,
	})
	modelPolicies := make(map[string]int, len(cfg.Workloads.ModelCapacityPolicies))
	for _, policy := range cfg.Workloads.ModelCapacityPolicies {
		modelPolicies[policy.Model] = policy.MaxAccelerators
	}
	workloadMgr.SetModelCapacityPolicies(cfg.Workloads.DefaultMaxAcceleratorsPerModel, modelPolicies)
	idleLinger := 5 * time.Second
	if cfg.Workloads.GPUIdleLingerSeconds != nil {
		idleLinger = time.Duration(*cfg.Workloads.GPUIdleLingerSeconds) * time.Second
	}
	workloadMgr.SetGPUIdleLinger(idleLinger)
	if export := cfg.Workloads.ResultExport; export.Dir != "" {
		types := export.MediaTypes
		if len(types) == 0 {
			types = []string{"image/*", "video/*", "audio/*"}
		}
		workloadMgr.SetResultExport(workloads.ResultExport{Dir: export.Dir, MediaTypes: types})
	}
	residencyEnabled := true
	if cfg.Workloads.Residency.Enabled != nil {
		residencyEnabled = *cfg.Workloads.Residency.Enabled
	}
	workloadMgr.SetResidencyOptions(workloads.ResidencyOptions{
		Enabled:                residencyEnabled,
		ReconcileInterval:      time.Duration(cfg.Workloads.Residency.ReconcileSeconds) * time.Second,
		DefaultIdleUnloadAfter: time.Duration(cfg.Workloads.Residency.IdleUnloadSeconds) * time.Second,
		DefaultMinResidency:    time.Duration(cfg.Workloads.Residency.MinResidencySeconds) * time.Second,
		TransitionTimeout:      time.Duration(cfg.Workloads.Residency.TransitionTimeoutSeconds) * time.Second,
		QuietHoursStart:        cfg.Workloads.Residency.QuietHoursStart,
		QuietHoursEnd:          cfg.Workloads.Residency.QuietHoursEnd,
	})
	notificationSecret := cfg.Notifications.SigningSecret
	if cfg.Notifications.SigningSecretEnv != "" {
		notificationSecret = os.Getenv(cfg.Notifications.SigningSecretEnv)
	}
	if err := workloadMgr.SetNotificationOptions(workloads.NotificationOptions{
		Enabled: cfg.Notifications.Enabled, SigningSecret: []byte(notificationSecret),
		AllowedHosts: cfg.Notifications.AllowedHosts, AllowedPrivateCIDRs: cfg.Notifications.AllowedPrivateCIDRs,
		AllowHTTP: cfg.Notifications.AllowHTTP, MaxAttempts: cfg.Notifications.MaxAttempts,
		BaseRetry:        time.Duration(cfg.Notifications.BaseRetrySeconds) * time.Second,
		RequestTimeout:   time.Duration(cfg.Notifications.RequestTimeoutSeconds) * time.Second,
		DispatchInterval: time.Duration(cfg.Notifications.DispatchIntervalSeconds) * time.Second,
	}); err != nil {
		log.Error("notification configuration invalid", "err", err)
		os.Exit(1)
	}
	var artifactStore artifacts.Store
	if cfg.Workloads.ArtifactStore.Type == "s3" {
		artifactStore, err = artifacts.NewS3Store(artifacts.S3Options{Endpoint: cfg.Workloads.ArtifactStore.Endpoint, Bucket: cfg.Workloads.ArtifactStore.Bucket, Region: cfg.Workloads.ArtifactStore.Region, Prefix: cfg.Workloads.ArtifactStore.Prefix, AccessKey: os.Getenv(cfg.Workloads.ArtifactStore.AccessKeyEnv), SecretKey: os.Getenv(cfg.Workloads.ArtifactStore.SecretKeyEnv), SessionToken: os.Getenv(cfg.Workloads.ArtifactStore.SessionTokenEnv)})
	} else {
		artifactStore, err = artifacts.NewFileStore(cfg.Workloads.ArtifactRoot)
	}
	if err != nil {
		log.Error("artifact store initialization failed", "err", err)
		os.Exit(1)
	}
	workloadMgr.SetArtifactStore(artifactStore)
	if s3, ok := artifactStore.(*artifacts.S3Store); ok {
		// Uploads and results live one day past the job history that refers to
		// them; before this nothing deleted them and the LB disk filled.
		days := 7
		if raw := cfg.Workloads.Retention.HistoryDays; raw != nil && *raw > 0 {
			days = *raw
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := s3.SetExpiration(ctx, days+1); err != nil {
				log.Warn("artifact expiry rule not set", "days", days+1, "err", err)
				return
			}
			log.Info("artifact expiry rule set", "days", days+1)
		}()
	}
	workloadMgr.SetNodeStore(controllerStore)
	llamaAdapter := workloads.NewHTTPAdapter("llamacpp", "llama", nil)
	var checkpointCoordinator *workloads.CheckpointCoordinator
	checkpointCfg := cfg.Workloads.Checkpoint
	if checkpointCfg.Enabled {
		checkpointRoot := checkpointCfg.Root
		if checkpointStore, storeErr := workloads.NewSnapshotStore(checkpointRoot, checkpointCfg.MaxBytes, checkpointCfg.MaxFiles); storeErr == nil {
			if quotaErr := checkpointStore.ConfigureQuotas(checkpointCfg.MaxBytes, checkpointCfg.MaxFiles, checkpointCfg.PerOwnerMaxBytes, checkpointCfg.PerOwnerMaxFiles, checkpointCfg.MaxMetadataBytes, checkpointCfg.MaxOutputBytes); quotaErr != nil {
				log.Warn("LLM checkpoint store quotas invalid; capability remains locked", "error", quotaErr)
				checkpointStore = nil
			}
			if checkpointStore != nil {
				if storageErr := checkpointStore.ConfigureStorage(checkpointCfg.ExpirySeconds, checkpointCfg.LockStaleSeconds); storageErr != nil {
					log.Warn("LLM checkpoint store expiry/locking invalid; capability remains locked", "error", storageErr)
					checkpointStore = nil
				}
				if checkpointStore != nil {
					if cleanupErr := checkpointStore.CleanupExpired(); cleanupErr != nil {
						log.Warn("LLM checkpoint expiry cleanup incomplete; capability remains locked", "error", cleanupErr)
						checkpointStore = nil
					}
				}
			}
			if checkpointStore == nil {
				log.Warn("LLM checkpoint store configuration rejected; capability remains locked")
			}
			if checkpointStore != nil {
				// Proof is target-scoped and arrives only in the authenticated node
				// advertisement. The controller starts fail-closed; Manager.RegisterTarget
				// installs a complete live proof on the coordinator when one arrives.
				coordinator := workloads.NewCheckpointCoordinator(nil, checkpointStore, workloads.ProbeCapabilityProof())
				checkpointCoordinator = coordinator
				if operations, ok := controllerStore.(store.LLMCheckpointOperationStore); ok {
					coordinator.Operations = operations
				}
				llamaAdapter.SetLLMCheckpointCoordinator(coordinator)
			}
		} else {
			log.Warn("LLM checkpoint store unavailable; capability remains locked", "error", storeErr)
		}
	}
	workloadMgr.RegisterAdapter(llamaAdapter)
	comfyAdapter := workloads.NewHTTPAdapter("comfy", "comfy", nil)
	comfyAdapter.SetArtifactStore(artifactStore)
	workloadMgr.RegisterAdapter(comfyAdapter)
	workloadMgr.RegisterAdapter(workloads.NewHTTPAdapter("openrouter", "openrouter", nil))
	workloadMgr.RegisterAdapter(workloads.NewSpeechAdapter(artifactStore))
	workloadMgr.RegisterAdapter(workloads.NewMockAdapter())
	for _, configured := range cfg.Workloads.Targets {
		enabled := true
		if configured.Enabled != nil {
			enabled = *configured.Enabled
		}
		authorization := configured.Authorization
		if configured.AuthorizationEnv != "" {
			authorization = os.Getenv(configured.AuthorizationEnv)
		}
		capabilityVersion := configured.CapabilityVersion
		capabilityRevision := configured.CapabilityRevision
		if capabilityRevision == "" {
			capabilityRevision = cfg.Workloads.CapabilityVersion
		}
		capabilities := configured.Capabilities
		if capabilities == (domain.ResidencyCapabilities{}) {
			capabilities = cfg.Workloads.Capabilities
		}
		capacity := configured.Capacity
		if capacity == (domain.CapacityBudget{}) {
			capacity = cfg.Workloads.Capacity
		}
		maxAccelerators := configured.MaxAcceleratorsPerWorkload
		if maxAccelerators == 0 {
			maxAccelerators = cfg.Workloads.MaxAcceleratorsPerWorkload
		}
		workloadMgr.RegisterTarget(workloads.Target{ID: configured.ID, Adapter: configured.Adapter, Endpoint: configured.Endpoint, RuntimeProtocol: configured.RuntimeProtocol, AcceleratorID: configured.AcceleratorID, CompanionAcceleratorIDs: configured.CompanionAcceleratorIDs, Models: configured.Models, Profiles: configured.Profiles, ResidentModels: configured.ResidentModels, CustomNodes: configured.CustomNodes, ComfyInventoryPolicy: configured.ComfyInventoryPolicy, ContextLimit: configured.ContextLimit, Slots: configured.Slots, CapabilityVersion: capabilityVersion, CapabilityRevision: capabilityRevision, Capabilities: capabilities, Capacity: capacity, MaxAcceleratorsPerWorkload: maxAccelerators, ModelFingerprint: configured.ModelFingerprint, CapacitySource: configured.CapacitySource, CapacityVerified: configured.CapacityVerified, SupportsModelLifecycle: configured.SupportsModelLifecycle, SupportsAcceleratorReclaim: configured.SupportsAcceleratorReclaim, MaxResidentModels: configured.MaxResidentModels, WarmRAMSupported: configured.WarmRAMSupported, ResidencyPolicy: domain.ResidencyPolicyMode(configured.ResidencyPolicy), IdleUnloadAfter: time.Duration(configured.IdleUnloadSeconds) * time.Second, MinResidency: time.Duration(configured.MinResidencySeconds) * time.Second, Cloud: configured.Cloud, Enabled: enabled, Authorization: authorization, InputCentsPerMTok: configured.InputCentsPerMTok, OutputCentsPerMTok: configured.OutputCentsPerMTok, WorkloadClass: configured.WorkloadClass, StandaloneVRAMMB: configured.StandaloneVRAMMB, AcceleratorVRAMMB: configured.AcceleratorVRAMMB, VRAMReserveMB: configured.VRAMReserveMB, SharingEnabled: configured.SharingEnabled, GuardedExploration: configured.GuardedExploration, PredictedSlowdown: configured.PredictedSlowdown, MaxSlowdown: configured.MaxSlowdown, SafetyCritical: configured.SafetyCritical, Provider: configured.Provider, Quarantined: configured.Quarantined, ComfyUI: configured.ComfyUI})
	}
	srv := api.NewServer(cfg, log, controllerStore, serverJobs, dashboard.FS())
	srv.SetWorkloadManager(workloadMgr, workloadStore)
	workloadMgr.SetProgressExit(os.Exit)
	if checkpointCoordinator != nil {
		checkpointCoordinator.SetRecoveryEvidenceQuery(func(ctx context.Context, op *store.LLMCheckpointOperation) (workloads.RecoveryObservation, error) {
			if op == nil {
				return workloads.RecoveryObservation{}, fmt.Errorf("nil checkpoint recovery operation")
			}
			contextLimit := 1
			if strings.HasPrefix(op.ContextFingerprint, "ctx:") {
				if parsed, parseErr := strconv.Atoi(strings.TrimPrefix(op.ContextFingerprint, "ctx:")); parseErr == nil && parsed > 0 {
					contextLimit = parsed
				}
			}
			args := map[string]any{"target_kind": "llamacpp", "target_id": op.TargetID, "accelerator_id": op.AcceleratorID, "model": op.ModelFingerprint, "runtime_identity": op.RuntimeIdentity, "capability_version": "checkpoint-recovery", "capability_revision": "checkpoint-recovery", "profile_fingerprint": op.ProfileFingerprint, "context_fingerprint": op.ContextFingerprint, "owner_id": op.OwnerID, "workload_id": op.WorkloadID, "generation": op.Generation, "fencing_token": op.Fence, "context_limit": contextLimit, "checkpoint_action": "state_query", "checkpoint_operation_id": op.ID, "idempotency_key": op.IdempotencyKey + ":recovery-query", "slot_id": op.SlotID, "conversation_id": op.ConversationID, "continuation_conversation_id": op.ContinuationConversationID}
			if op.SnapshotName != "" {
				args["snapshot_name"] = op.SnapshotName
			}
			if op.SnapshotDigest != "" {
				args["snapshot_digest"] = op.SnapshotDigest
			}
			var result map[string]any
			var queryErr error
			for attempt := 0; attempt < 3; attempt++ {
				result, queryErr = srv.ExecuteNodeCommand(ctx, op.NodeID, "checkpoint_state_query", args, op.IdempotencyKey+":recovery-query")
				if queryErr == nil {
					break
				}
				select {
				case <-ctx.Done():
					return workloads.RecoveryObservation{}, ctx.Err()
				case <-time.After(time.Duration(attempt+1) * 150 * time.Millisecond):
				}
			}
			if queryErr != nil {
				if strings.Contains(strings.ToLower(queryErr.Error()), "not_found") {
					return workloads.RecoveryObservation{}, fmt.Errorf("%w: %v", workloads.ErrCheckpointNotFound, queryErr)
				}
				return workloads.RecoveryObservation{}, queryErr
			}
			if _, notFound := result["not_found"]; notFound {
				return workloads.RecoveryObservation{}, workloads.ErrCheckpointNotFound
			}
			observation := workloads.RecoveryObservation{SlotID: -1}
			observation.NodeID, _ = result["node_id"].(string)
			observation.TargetID, _ = result["target_id"].(string)
			observation.AcceleratorID = op.AcceleratorID
			observation.OperationID, _ = result["checkpoint_operation_id"].(string)
			observation.Phase, _ = result["observed_phase"].(string)
			observation.SnapshotName, _ = result["observed_snapshot_name"].(string)
			observation.SnapshotDigest, _ = result["observed_snapshot_digest"].(string)
			observation.ConversationID, _ = result["observed_conversation_id"].(string)
			observation.ContinuationConversationID, _ = result["observed_continuation_conversation_id"].(string)
			observation.RuntimeIdentity, _ = result["observed_runtime_identity"].(string)
			observation.ModelFingerprint, _ = result["observed_model_fingerprint"].(string)
			observation.ProfileFingerprint, _ = result["observed_profile_fingerprint"].(string)
			observation.ContextFingerprint, _ = result["observed_context_fingerprint"].(string)
			switch value := result["observed_slot_id"].(type) {
			case int:
				observation.SlotID = value
			case int64:
				observation.SlotID = int(value)
			case float64:
				observation.SlotID = int(value)
			}
			switch value := result["observed_phase_ordinal"].(type) {
			case int:
				observation.PhaseOrdinal = value
			case int64:
				observation.PhaseOrdinal = int(value)
			case float64:
				observation.PhaseOrdinal = int(value)
			}
			return observation, nil
		})
		checkpointCoordinator.SetRecoveryCorrection(func(ctx context.Context, op *store.LLMCheckpointOperation, observed workloads.RecoveryObservation, reason string) error {
			if op == nil || op.NodeID == "" || op.TargetID == "" || op.AcceleratorID == "" {
				return fmt.Errorf("checkpoint correction identity is incomplete")
			}
			contextLimit := 1
			if strings.HasPrefix(op.ContextFingerprint, "ctx:") {
				if parsed, parseErr := strconv.Atoi(strings.TrimPrefix(op.ContextFingerprint, "ctx:")); parseErr == nil && parsed > 0 {
					contextLimit = parsed
				}
			}
			base := func(action string, slot int) map[string]any {
				args := map[string]any{"target_kind": "llamacpp", "target_id": op.TargetID, "accelerator_id": op.AcceleratorID, "model": op.ModelFingerprint, "runtime_identity": op.RuntimeIdentity, "capability_version": "checkpoint-recovery", "capability_revision": "checkpoint-recovery", "profile_fingerprint": op.ProfileFingerprint, "context_fingerprint": op.ContextFingerprint, "owner_id": op.OwnerID, "workload_id": op.WorkloadID, "generation": op.Generation, "fencing_token": op.Fence, "context_limit": contextLimit, "checkpoint_action": action, "checkpoint_operation_id": op.ID, "idempotency_key": op.IdempotencyKey + ":recovery-" + action, "slot_id": slot, "conversation_id": op.ConversationID, "continuation_conversation_id": op.ContinuationConversationID}
				if op.SnapshotName != "" {
					args["snapshot_name"] = op.SnapshotName
				}
				if op.SnapshotDigest != "" {
					args["snapshot_digest"] = op.SnapshotDigest
				}
				if action == "cancel" {
					args["compensation_of"] = op.ID
				}
				return args
			}
			run := func(action string, slot int) error {
				var err error
				for attempt := 0; attempt < 3; attempt++ {
					_, err = srv.ExecuteNodeCommand(ctx, op.NodeID, "checkpoint_"+action, base(action, slot), op.IdempotencyKey+":recovery-"+action)
					if err == nil {
						return nil
					}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Duration(attempt+1) * 150 * time.Millisecond):
					}
				}
				return err
			}
			slot := observed.SlotID
			if slot < 0 {
				slot = op.SlotID
			}
			phase := strings.ToLower(strings.TrimSpace(observed.Phase))
			if reason == "not_found" || reason == "snapshotless" || reason == "snapshot_missing" || (phase == "" && op.SnapshotName == "") {
				return checkpointCoordinator.TerminalizeOperation(ctx, op.ID, "failed", "checkpoint recovery found no authoritative node phase")
			}
			switch phase {
			case "slot_assign", "assigned", "start", "started", "pause", "paused":
				if err := run("pause", slot); err != nil {
					return err
				}
				if err := run("stop_confirm", slot); err != nil {
					return err
				}
				if err := run("release", slot); err != nil {
					return err
				}
				return checkpointCoordinator.TerminalizeOperation(ctx, op.ID, "failed", "checkpoint recovery released an incomplete operation")
			case "save", "saved", "stop_confirm", "stopped":
				if err := run("stop_confirm", slot); err != nil {
					return err
				}
				if err := run("release", slot); err != nil {
					return err
				}
				return checkpointCoordinator.TerminalizeOperation(ctx, op.ID, "failed", "checkpoint recovery released an incomplete operation")
			case "reload", "restore", "resume", "continue", "reuse_verify":
				if err := run("cancel", slot); err != nil {
					return err
				}
				if err := run("release", slot); err != nil {
					return err
				}
				return checkpointCoordinator.TerminalizeOperation(ctx, op.ID, "restore_failed", "checkpoint recovery cancelled an unresolved restore")
			case "release", "released":
				if op.Phase == "restore_planned" || op.Phase == "restore_assigned" {
					return nil
				}
				return checkpointCoordinator.TerminalizeOperation(ctx, op.ID, "failed", "checkpoint recovery observed a released operation")
			default:
				return fmt.Errorf("checkpoint correction does not recognize node phase %q", observed.Phase)
			}
		})
		srv.SetCheckpointRecovery(func() error { return checkpointCoordinator.Recover(context.Background()) })
		if recoverErr := checkpointCoordinator.Recover(context.Background()); recoverErr != nil {
			log.Warn("LLM checkpoint operation recovery incomplete; capability remains locked", "error", recoverErr)
		}
	}
	srv.SetArtifactStore(artifactStore)
	srv.SetAppFS(ui.FS())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Bound shutdown even if a transport or worker cannot unwind.
	stopDeadline := context.AfterFunc(ctx, func() {
		time.AfterFunc(14*time.Second, func() {
			log.Warn("controller shutdown deadline reached; persisted work will recover")
			os.Exit(0)
		})
	})
	defer stopDeadline()

	serviceCtx, cancelService := context.WithCancel(context.Background())
	defer cancelService()
	burstStateDir := cfg.BurstStateDir
	if burstStateDir == "" {
		burstStateDir = filepath.Join("/var/lib/vram-governor", "burst")
	}
	burstEngines := map[string]*workloads.BurstController{}
	for _, node := range cfg.BurstNodes {
		ip := net.ParseIP(node.PoweroffSSH.Host)
		sshValid := ip != nil && ip.IsPrivate() && node.PoweroffSSH.User != "" && node.PoweroffSSH.KeyFile != "" && node.PoweroffSSH.KnownHosts != ""
		var plugConfig *api.SmartPlugConfig
		for i := range cfg.SmartPlugs {
			if cfg.SmartPlugs[i].NodeID == node.Plug {
				plugConfig = &cfg.SmartPlugs[i]
				break
			}
		}
		plugEnabled := plugConfig != nil && plugConfig.ControlEnabled
		if !sshValid && !plugEnabled {
			log.Info("power controls unavailable: configure poweroff_ssh or an enabled smart plug", "node_id", node.NodeID)
			continue
		}
		var plug workloads.Plug
		if plugEnabled {
			plug = api.TasmotaPower{Plug: *plugConfig}
		}
		var host workloads.HostPower
		var reach workloads.Reachability
		if sshValid {
			host = workloads.SSHPoweroff{User: node.PoweroffSSH.User, Host: node.PoweroffSSH.Host, KeyFile: node.PoweroffSSH.KeyFile, KnownHosts: node.PoweroffSSH.KnownHosts}
			reach = workloads.TCPReachability{}
		}
		plugNodeID := ""
		if plugEnabled {
			plugNodeID = plugConfig.NodeID
		}
		powersController := plugConfig != nil && plugConfig.PowersController
		engine, err := workloads.NewBurstController(workloads.BurstConfig{NodeID: node.NodeID, Host: node.PoweroffSSH.Host, PowersController: powersController, Mode: node.Mode, IdleOff: time.Duration(node.IdleOffSeconds) * time.Second, PlugCutDelay: time.Duration(node.PlugCutDelaySeconds) * time.Second, CycleCap: node.MaxPowerCyclesPerHour, StartupMargin: time.Duration(node.StartupMarginSeconds) * time.Second, DefaultTimeToUseful: time.Duration(node.DefaultTimeToUsefulSeconds) * time.Second}, filepath.Join(burstStateDir, node.NodeID+".json"), plug, host, reach, controllerBurstFleet{nodes: controllerStore, workloads: workloadMgr, plugNodeID: plugNodeID}, nil, log)
		if err != nil {
			log.Error("burst controller initialization failed", "node_id", node.NodeID, "error", err)
			continue
		}
		srv.SetBurstController(node.NodeID, engine)
		burstEngines[node.NodeID] = engine
		go engine.Run(serviceCtx)
	}
	for _, plugConfig := range cfg.SmartPlugs {
		rc := plugConfig.HangRecovery
		if !rc.Enabled {
			continue
		}
		var nodeID string
		for _, node := range cfg.BurstNodes {
			if node.Plug == plugConfig.NodeID {
				nodeID = node.NodeID
				break
			}
		}
		if nodeID == "" {
			nodeID = plugConfig.NodeID
		}
		var disabled string
		disabled = rc.DisabledReason
		if !plugConfig.ControlEnabled {
			disabled = "hang recovery requires control_enabled: true"
		}
		if plugConfig.PowersController {
			disabled = "hang recovery is forbidden because this plug powers the controller"
		}
		if rc.Host == "" {
			disabled = "hang recovery requires a host address"
		}
		fleet := controllerHangFleet{nodes: controllerStore, nodeID: nodeID, burst: burstEngines[nodeID], plugURL: plugConfig.URL}
		engine, err := workloads.NewHangRecoveryController(workloads.HangRecoveryConfig{NodeID: nodeID, Host: rc.Host, ProbePorts: rc.ProbePorts, SuspectAfter: time.Duration(rc.SuspectAfterSeconds) * time.Second, OffDuration: time.Duration(rc.OffSeconds) * time.Second, BootGrace: time.Duration(rc.BootGraceSeconds) * time.Second, HardwareGrace: time.Duration(rc.HardwareGraceSeconds) * time.Second, RecycleOnMissingCards: rc.RecycleOnMissingCards, MissingCardsOffDuration: time.Duration(rc.MissingCardsOffSeconds) * time.Second, MaxCycles: rc.MaxCyclesPerWindow, Window: time.Duration(rc.WindowSeconds) * time.Second, DisabledReason: disabled}, filepath.Join(burstStateDir, nodeID+".hang.json"), api.TasmotaPower{Plug: plugConfig}, fleet, nil, nil, log,
			func(ctx context.Context, id, action string) error {
				payload, _ := json.Marshal(map[string]string{"node_id": id, "action": action, "source": "hang_recovery"})
				return controllerStore.AppendAuditEvent(ctx, &domain.AuditEvent{ID: fmt.Sprintf("evt-hang-%d", time.Now().UnixNano()), Timestamp: time.Now().UTC(), ActorID: "system", Type: "node.power.action", Severity: "critical", Payload: payload})
			},
			func(id, reason string) { log.Error("automatic hang recovery alert", "node_id", id, "reason", reason) })
		if err != nil {
			log.Error("hang recovery initialization failed", "node_id", nodeID, "error", err)
			continue
		}
		srv.SetHangRecovery(nodeID, engine)
		go engine.Run(serviceCtx)
	}
	jobsMgr.Start(serviceCtx)
	workloadMgr.Start(serviceCtx)
	go srv.RunLivenessMonitor(serviceCtx)
	log.Info("controller listening", "addr", cfg.ListenAddr, "core_socket", cfg.CoreSocketPath)
	if err := serveCore(ctx, cfg, srv); err != nil {
		log.Error("server error", "err", err)
	}
	cancelService()
	closed := make(chan struct{})
	go func() { workloadMgr.Close(); jobsMgr.Stop(); srv.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(4 * time.Second):
		log.Warn("controller shutdown budget reached; persisted work will recover")
		os.Exit(0)
	}

}

type controllerBurstFleet struct {
	nodes      store.NodeStore
	workloads  *workloads.Manager
	plugNodeID string
}

type controllerHangFleet struct {
	nodes   store.NodeStore
	nodeID  string
	burst   *workloads.BurstController
	plugURL string
}

func (f controllerHangFleet) Connected(ctx context.Context, id string) (bool, error) {
	n, e := f.nodes.GetNode(ctx, id)
	if e != nil {
		return false, e
	}
	return n.Observed.Connectivity == domain.ConnectivityConnected, nil
}
func (f controllerHangFleet) Accelerators(ctx context.Context, id string) ([]string, error) {
	n, err := f.nodes.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(n.Accelerators))
	for _, accelerator := range n.Accelerators {
		ids = append(ids, accelerator.ID)
	}
	return ids, nil
}
func (f controllerHangFleet) IntentionalOff(ctx context.Context, id string) (bool, string, error) {
	if api.PlugActionCoolingDown(f.plugURL, 2*time.Minute) {
		return true, "power action is in progress or within its cooldown", nil
	}
	if f.burst != nil {
		s := f.burst.State()
		switch s.Phase {
		case workloads.BurstOff, workloads.BurstPoweringOn, workloads.BurstBooting, workloads.BurstShuttingDown, workloads.BurstWaitingDown, workloads.BurstCutting:
			return true, "burst controller phase " + string(s.Phase), nil
		}
		if s.Override == "manual" && time.Since(s.PhaseSince) < 2*time.Minute {
			return true, "manual power action is in cooldown", nil
		}
	}
	n, e := f.nodes.GetNode(ctx, id)
	if e != nil {
		return false, "", e
	}
	if n.Observed.Connectivity == domain.ConnectivityOffline {
		return true, "node is intentionally offline", nil
	}
	return false, "", nil
}

func (f controllerBurstFleet) PlugMatchesNode(id string) bool { return f.plugNodeID == id }
func (f controllerBurstFleet) ServablePools(_ context.Context, id string) (map[string]workloads.ModelPool, map[string]float64, error) {
	out := map[string]workloads.ModelPool{}
	rates := map[string]float64{}
	for _, target := range f.workloads.Targets() {
		if target.NodeID == id {
			for model, pool := range target.ModelPools {
				if previous, found := out[model]; found {
					// The node can serve a feature when any advertised route can.
					// Unknown capability remains unrestricted, matching placement rules.
					if previous.Vision == nil || pool.Vision == nil {
						pool.Vision = nil
					} else {
						vision := *previous.Vision || *pool.Vision
						pool.Vision = &vision
					}
				}
				out[model] = pool
				if rate := f.workloads.BurstAggregateRouteRate(target.ID, model, pool); rate > 0 {
					rates[model] += rate
				}
			}
		}
	}
	return out, rates, nil
}

func (f controllerBurstFleet) NodeConnected(ctx context.Context, id string) (bool, error) {
	n, err := f.nodes.GetNode(ctx, id)
	if err != nil {
		return false, err
	}
	return n.Observed.Connectivity == domain.ConnectivityConnected, nil
}
func (f controllerBurstFleet) summaries(ctx context.Context, id string, statuses ...domain.WorkloadStatus) ([]*domain.Workload, error) {
	filter := store.WorkloadSummaryFilter{Statuses: statuses, Limit: 10000}
	if id != "" {
		n, err := f.nodes.GetNode(ctx, id)
		if err != nil {
			return nil, err
		}
		for _, a := range n.Accelerators {
			filter.AcceleratorIDs = append(filter.AcceleratorIDs, a.ID)
		}
	}
	return f.workloads.QuerySummaries(ctx, filter)
}
func (f controllerBurstFleet) RunningOn(ctx context.Context, id string) (int, error) {
	rows, err := f.summaries(ctx, id, domain.WorkloadRunning)
	return len(rows), err
}
func (f controllerBurstFleet) AdmissibleDemand(ctx context.Context, id string, burstPools map[string]workloads.ModelPool, burstRates map[string]float64) (int, float64, float64, float64, error) {
	rows, err := f.summaries(ctx, "", domain.WorkloadQueued, domain.WorkloadWaiting)
	if err != nil {
		return 0, 0, 0, 0, err
	}
	if len(burstPools) == 0 {
		return 0, 0, 0, 0, nil
	}
	eligible := burstEligibleDemand(rows, burstPools)
	jobs := len(eligible)
	if jobs == 0 {
		return 0, 0, 0, 0, nil
	}
	workByModel := map[string]float64{}
	for _, row := range eligible {
		work := float64(max(row.Request.Bounds.ContextTokens, row.Request.Bounds.MaxOutput))
		if work <= 0 {
			work = 1
		}
		workByModel[burstWorkloadModel(row)] += work
	}
	// Route rates use the planner's measured aggregate route model.
	// If any eligible model has no measured rate, fail conservatively rather than inventing drain seconds.
	rates := map[string]float64{}
	for _, target := range f.workloads.Targets() {
		if !target.Enabled {
			continue
		}
		n, e := f.nodes.GetNode(ctx, target.NodeID)
		if e != nil || n.Observed.Connectivity != domain.ConnectivityConnected {
			continue
		}
		for model, pool := range target.ModelPools {
			rates[model] += f.workloads.BurstAggregateRouteRate(target.ID, model, pool)
		}
	}
	for model, pool := range burstPools {
		if burstRates[model] <= 0 {
			if rate := f.workloads.BurstAggregateRouteRate("", model, pool); rate > 0 {
				burstRates[model] = rate
			}
		}
	}
	online, withNode, known := burstDrainTimes(workByModel, rates, burstRates)
	if !known {
		return jobs, 0, 0, 0, nil
	}
	return jobs, online, withNode, 0, nil
}
func burstEligibleDemand(rows []*domain.Workload, burstPools map[string]workloads.ModelPool) []*domain.Workload {
	var eligible []*domain.Workload
	for _, row := range rows {
		if row == nil {
			continue
		}
		model := burstWorkloadModel(row)
		pool, ok := burstPools[model]
		if model == "" || !ok {
			continue
		}
		if strings.Contains(strings.ToLower(row.Request.Adapter+" "+row.Request.WorkloadType), "image") && pool.Vision != nil && !*pool.Vision {
			continue
		}
		vision := false
		for _, feature := range row.Request.CapabilityRequirements.Features {
			if strings.EqualFold(feature, "vision") {
				vision = true
			}
		}
		if vision && pool.Vision != nil && !*pool.Vision {
			continue
		}
		eligible = append(eligible, row)
	}
	return eligible
}
func burstDrainTimes(workByModel, rates, burstRates map[string]float64) (float64, float64, bool) {
	var online, withNode float64
	for model, work := range workByModel {
		rate := rates[model]
		added := burstRates[model]
		if added <= 0 {
			return 0, 0, false
		}
		if rate <= 0 {
			// no connected node serves this model (e.g. the main node is
			// down): the backlog never drains without the burst node
			online = math.Inf(1)
		} else {
			online += work / rate
		}
		withNode += work / (rate + added)
	}
	if online <= 0 {
		return 0, 0, false
	}
	return online, withNode, true
}
func burstWorkloadModel(w *domain.Workload) string {
	var body struct {
		Model string `json:"model"`
	}
	_ = json.Unmarshal(w.Request.Payload, &body)
	return body.Model
}
func (f controllerBurstFleet) SetScheduling(ctx context.Context, id string, enabled bool) error {
	return f.nodes.UpdateDesired(ctx, id, func(d *domain.Desired, s *domain.SchedulingState) {
		d.SchedulingEnabled = enabled
		if enabled {
			*s = domain.SchedulingEnabled
		} else {
			*s = domain.SchedulingDraining
		}
	})
}

// importCalibrationPath is a one-shot maintenance mode: no listener starts.
var importCalibrationPath string

// prepareController parses command-line options and validates the complete
// configuration before any listener, database connection, or worker starts.
// Deployment tooling uses -check-config as a side-effect-free preflight.
func prepareController(args []string, stdout, stderr io.Writer) (*api.Config, bool, error) {
	flags := flag.NewFlagSet("vram-governor-controller", flag.ContinueOnError)
	flags.SetOutput(stderr)
	cfgPath := flags.String("config", "configs/controller.yaml", "path to controller config YAML")
	listenOverride := flags.String("listen", "", "optional listen address override (useful for local verification)")
	checkConfig := flags.Bool("check-config", false, "validate configuration and exit without starting services")
	flags.StringVar(&importCalibrationPath, "import-calibration", "", "import a llama placement calibration cache as capability observations and exit")
	if err := flags.Parse(args); err != nil {
		return nil, false, err
	}
	if flags.NArg() != 0 {
		return nil, false, fmt.Errorf("unexpected positional arguments: %v", flags.Args())
	}
	cfg, err := api.LoadConfig(*cfgPath)
	if err != nil {
		return nil, false, err
	}
	if *listenOverride != "" {
		cfg.ListenAddr = *listenOverride
	}
	if *checkConfig {
		_, _ = fmt.Fprintf(stdout, "configuration valid: %s\n", *cfgPath)
		return cfg, true, nil
	}
	return cfg, false, nil
}

// registerVerificationMockWorkers wires up a small heterogeneous pool of
// jobs.MockWorker instances so the legacy work queue can be exercised
// end-to-end without a GPU, per the hard environment constraint (no real
// llama.cpp engine is launched by this entrypoint). Slot counts are derived
// from a fabricated domain.PerformanceProfile.Concurrency the same way a
// real Phase 2 measured profile would feed capacity — this is the "capacity
// from measured profile" wiring point (internal/jobs/manager.go
// RegisterWorker), just with synthetic profiles standing in for real
// measurements in this GPU-less verification environment.
func registerVerificationMockWorkers(mgr *jobs.Manager) {
	fast := jobs.NewMockWorker("mock-fast", jobs.MockWorkerConfig{
		MinLatency: 20 * time.Millisecond, MaxLatency: 60 * time.Millisecond,
	})
	mgr.RegisterWorker(fast, &domain.PerformanceProfile{ID: "profile-fast", Concurrency: 8})

	medium := jobs.NewMockWorker("mock-medium", jobs.MockWorkerConfig{
		MinLatency: 40 * time.Millisecond, MaxLatency: 120 * time.Millisecond,
	})
	mgr.RegisterWorker(medium, &domain.PerformanceProfile{ID: "profile-medium", Concurrency: 4})

	slow := jobs.NewMockWorker("mock-slow", jobs.MockWorkerConfig{
		MinLatency: 80 * time.Millisecond, MaxLatency: 200 * time.Millisecond,
	})
	// No profile yet -> unmeasured, defaults conservatively to 1 slot
	// (measurement.md honesty rule), surfaced via jobs.WorkerStatus.
	mgr.RegisterWorker(slow, nil)

	flaky := jobs.NewMockWorker("mock-flaky", jobs.MockWorkerConfig{
		MinLatency: 10 * time.Millisecond, MaxLatency: 30 * time.Millisecond,
		AlwaysFail: true,
	})
	mgr.RegisterWorker(flaky, &domain.PerformanceProfile{ID: "profile-flaky", Concurrency: 4})
}
