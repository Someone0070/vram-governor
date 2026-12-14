// Package nodeagent implements the small persistent process that runs
// co-located with a GPU (or, on a GPU-less box, still registers and
// heartbeats with an empty accelerator list). It dials the controller's
// websocket endpoint outbound, authenticates, registers, and then reports
// heartbeat + GPU telemetry on a fixed interval, redialing on any drop.
// See architecture.md §34 (Node Agent) and §34A (control channel).
package nodeagent

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"vram-governor/internal/logging"
	"vram-governor/internal/nodetransport"
	"vram-governor/internal/runtime"
	"vram-governor/internal/wsproto"
)

var checkpointProofExerciseAttempts sync.Map

// A failed proof exercise must not permanently poison a target for the life
// of the agent.  The exercise is intentionally one-shot while a claim is
// fresh (so concurrent discovery refreshes cannot start duplicate disruptive
// workflows), but the claim expires and may be renewed after a bounded delay.
// Keep this as a variable so deterministic tests can shorten the retry window
// without making production expiry policy mutable from configuration input.
var checkpointProofExerciseRetryInterval = 30 * time.Second

type checkpointProofExerciseAttempt struct {
	ClaimedAt time.Time
}

func claimCheckpointProofExercise(targetID string) bool {
	_, claimed := claimCheckpointProofExerciseLease(targetID)
	return claimed
}

func claimCheckpointProofExerciseLease(targetID string) (checkpointProofExerciseAttempt, bool) {
	if strings.TrimSpace(targetID) == "" {
		return checkpointProofExerciseAttempt{}, false
	}
	for {
		now := time.Now().UTC()
		candidate := checkpointProofExerciseAttempt{ClaimedAt: now}
		value, loaded := checkpointProofExerciseAttempts.LoadOrStore(targetID, candidate)
		if !loaded {
			return candidate, true
		}
		attempt, ok := value.(checkpointProofExerciseAttempt)
		if !ok {
			// Preserve compatibility with an older in-process value while giving
			// it a bounded lease instead of treating it as permanent truth.
			attempt = checkpointProofExerciseAttempt{ClaimedAt: now}
		}
		interval := checkpointProofExerciseRetryInterval
		if interval <= 0 {
			interval = time.Nanosecond
		}
		if retryAfter := attempt.ClaimedAt.Add(interval); now.Before(retryAfter) {
			return checkpointProofExerciseAttempt{}, false
		}
		if checkpointProofExerciseAttempts.CompareAndSwap(targetID, value, candidate) {
			return candidate, true
		}
	}
}

// checkpointProofSessionIssued tracks targets that have already advertised a
// proof in this agent process. A persisted proof is rotated on the first
// authenticated session after process restart and on every reconnect, but a
// same-session capability refresh remains idempotent.
var checkpointProofSessionIssued sync.Map
var nodeConnectionSequence atomic.Uint64

// Run dials the controller and services the control channel until ctx is
// cancelled, redialing with backoff on any disconnect (§34A "the node
// redials on drop").
func Run(ctx context.Context, cfg *Config, log *slog.Logger, logSnapshots ...func() []logging.Entry) {
	backoff := time.Duration(cfg.ReconnectMinSeconds) * time.Second
	maxBackoff := time.Duration(cfg.ReconnectMaxSeconds) * time.Second
	sampler := &SystemSampler{}
	var logs func() []logging.Entry
	if len(logSnapshots) > 0 {
		logs = logSnapshots[0]
	}
	// The command processor owns durable fences, idempotency results, pending
	// transitions, and warm pins.  It must outlive a websocket session; making
	// one per reconnect would allow a dropped connection to replay lifecycle
	// work or lose its retry/reconciliation handle.
	commands := newCommandProcessor(cfg, log, true)
	if commands.initError != nil {
		log.Error("node command recovery initialization failed; refusing controller connection", "error", "startup recovery could not be completed")
		return
	}
	commands.capabilityOnce.Do(func() { commands.capability = newCapabilityObserver(cfg.NodeID) })
	commands.capability.startLoop(ctx, cfg)
	commands.instanceManager().loop(ctx)
	for {
		if ctx.Err() != nil {
			return
		}
		lifetime, err := runOnce(ctx, cfg, log, sampler, logs, commands)
		if ctx.Err() != nil {
			return
		}
		stableFor := 3 * time.Duration(cfg.HeartbeatIntervalSeconds) * time.Second
		if stableFor < 5*time.Second {
			stableFor = 5 * time.Second
		}
		if lifetime >= stableFor {
			backoff = time.Duration(cfg.ReconnectMinSeconds) * time.Second
		}
		if err != nil {
			log.Warn("connection ended, will reconnect", "backoff", backoff)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

func runOnce(ctx context.Context, cfg *Config, log *slog.Logger, sampler *SystemSampler, logs func() []logging.Entry, processors ...*commandProcessor) (time.Duration, error) {
	if len(processors) > 0 && processors[0] != nil && processors[0].initError != nil {
		return 0, errors.New("node command recovery initialization failed")
	}
	header := http.Header{}
	if cfg.Token != "" {
		header.Set("Authorization", "Bearer "+cfg.Token)
	}

	client, err := controllerHTTPClient(cfg, 0)
	if err != nil {
		return 0, err
	}
	conn, _, err := websocket.Dial(ctx, cfg.ControllerURL, &websocket.DialOptions{
		HTTPHeader: header,
		HTTPClient: client,
	})
	if err != nil {
		return 0, err
	}
	nodetransport.ApplyControlMessageLimit(conn)
	defer conn.CloseNow()
	commands := (*commandProcessor)(nil)
	if len(processors) > 0 && processors[0] != nil {
		commands = processors[0]
	} else {
		commands = newCommandProcessor(cfg, log, true)
	}
	if commands.initError != nil {
		return 0, errors.New("node command recovery initialization failed")
	}

	log.Info("connected to controller")

	// Reset backoff on successful connect by returning to caller via a
	// successful (nil-until-drop) run; caller resets backoff after a
	// connection has been alive for a while — kept simple in Phase 1 by
	// resetting backoff unconditionally on next attempt after any
	// successful register (see below flag).
	ready := commands.Ready()
	reg := registerPayloadForConfig(cfg, ready)
	for _, profile := range cfg.GPUPerformance.Accelerators {
		reg.GPUPerformanceIndices = append(reg.GPUPerformanceIndices, profile.Index)
	}
	connectionOrdinal := nodeConnectionSequence.Add(1)
	reg.Adapters = discoverAdaptersForSession(ctx, cfg, log, commands, connectionOrdinal > 1)
	availability := commands.availability()
	registration := struct {
		wsproto.RegisterPayload
		UnavailableTargets      []string `json:"unavailable_targets,omitempty"`
		UnavailableAccelerators []string `json:"unavailable_accelerators,omitempty"`
	}{reg, availability.Targets, availability.Accelerators}
	if err := sendEnvelope(ctx, conn, wsproto.MsgRegister, registration); err != nil {
		return 0, err
	}

	// Read the register ack before starting heartbeat loop (an advisory warm
	// hint may arrive first; it is applied, not mistaken for the ack).
	var ackEnv wsproto.Envelope
	for {
		if err := wsjson.Read(ctx, conn, &ackEnv); err != nil {
			return 0, err
		}
		if ackEnv.Type != wsproto.MsgWarmHint {
			break
		}
		writeWarmHint(cfg.WarmHintPath, ackEnv.Payload, log)
	}
	if ackEnv.Type != wsproto.MsgAck {
		log.Warn("expected ack after register, got unexpected message type")
	} else {
		log.Info("registered with controller")
	}
	establishedAt := time.Now()
	sessionCtx, cancelSession := context.WithCancel(ctx)
	commands.capabilityOnce.Do(func() { commands.capability = newCapabilityObserver(cfg.NodeID) })
	observer := commands.capability
	sessionCtx = context.WithValue(sessionCtx, capabilityObserverKey{}, observer)
	observer.startLoop(ctx, cfg)
	defer cancelSession()

	errCh := make(chan error, 2)
	capabilitiesCh := make(chan []wsproto.AdapterAdvertisement, 1)
	commandResultsCh := make(chan wsproto.CommandResultPayload, 8)
	commandProgressCh := make(chan wsproto.CommandProgressPayload, 32)
	commandQueue := make(chan wsproto.CommandPayload, cap(commandResultsCh))
	go func() {
		for {
			select {
			case <-sessionCtx.Done():
				return
			case command := <-commandQueue:
				progressCtx := withRuntimePackProgress(sessionCtx, func(phase string, percent int) {
					select {
					case commandProgressCh <- wsproto.CommandProgressPayload{ID: command.ID, NodeID: cfg.NodeID, Phase: phase, Percent: percent, At: time.Now().UTC()}:
					case <-sessionCtx.Done():
					}
				})
				result := commands.Handle(progressCtx, command)
				select {
				case commandResultsCh <- result:
				case <-sessionCtx.Done():
					return
				}
			}
		}
	}()
	acknowledgedResults := make(chan string, 8)
	telemetryCh := make(chan wsproto.TelemetryPayload, 1)
	diskCh := make(chan wsproto.DiskInventoryPayload, 1)
	go modelDiskLoop(sessionCtx, commands.modelDisk(), diskCh)
	go capabilityDiscoveryLoop(sessionCtx, cfg, log, capabilitiesCh, commands)
	go commands.reconciliationLoop(sessionCtx, commandResultsCh, acknowledgedResults)
	go telemetrySamplingLoop(sessionCtx, cfg, log, sampler, logs, QueryGPUTelemetry, telemetryCh, newProcessVRAMSampler(cfg, commands.instanceManager()))

	// Reader goroutine verifies and executes only the node agent's fixed
	// command allowlist. Results go through the single writer goroutine.
	go func() {
		for {
			var env wsproto.Envelope
			if err := wsjson.Read(sessionCtx, conn, &env); err != nil {
				errCh <- err
				return
			}
			if env.Type == wsproto.MsgAck {
				recordCalibrationAck(env.Payload)
				var ack wsproto.AckPayload
				// Card reservations ride on acks: quickcal/autocal/calrun and the
				// filler read this file so a Mining-only card is never calibrated
				// (2026-11-22: autocal took the owner's Mining-only 5090/4090).
				if json.Unmarshal(env.Payload, &ack) == nil && ack.CardReservations != nil {
					if err := writeCardReservationsWithUses(cardReservationsPath(), ack.CardReservations, ack.Uses); err != nil {
						log.Warn("card reservations could not be written", "path", cardReservationsPath(), "error", err)
					}
				}
				if json.Unmarshal(env.Payload, &ack) == nil && ack.OK && strings.HasPrefix(ack.Message, "instances-observed:") {
					commands.instanceManager().acknowledgeObservations(strings.Split(strings.TrimPrefix(ack.Message, "instances-observed:"), ","))
				}
				if json.Unmarshal(env.Payload, &ack) == nil && ack.OK && strings.HasPrefix(ack.Message, "reconciled-command:") {
					select {
					case acknowledgedResults <- strings.TrimPrefix(ack.Message, "reconciled-command:"):
					case <-sessionCtx.Done():
						return
					}
				}
				continue
			}
			if env.Type == wsproto.MsgWarmHint {
				writeWarmHint(cfg.WarmHintPath, env.Payload, log)
				continue
			}
			if env.Type == wsproto.MsgCommand {
				var command wsproto.CommandPayload
				if err := json.Unmarshal(env.Payload, &command); err != nil {
					log.Warn("invalid command payload")
					continue
				}
				if command.Command == "resolve_instance" {
					go func(c wsproto.CommandPayload) {
						result := commands.resolveInstanceRead(sessionCtx, c)
						select {
						case commandResultsCh <- result:
						case <-sessionCtx.Done():
						}
					}(command)
					continue
				}
				if command.Command == wsproto.CommandStatus {
					go func(c wsproto.CommandPayload) {
						result := commands.Handle(sessionCtx, c)
						select {
						case commandResultsCh <- result:
						case <-sessionCtx.Done():
						}
					}(command)
					continue
				}
				select {
				case commandQueue <- command:
				case <-sessionCtx.Done():
					return
				}
			}
		}
	}()

	// Liveness is deliberately independent from GPU/system sampling. Driver
	// tools can stall while a model is loading; that must not make a healthy
	// node look disconnected or invalidate a running workload's lease.
	if err := sendCalibrationHeartbeat(sessionCtx, conn, cfg.NodeID, commands.Ready(), commands.availability()); err != nil {
		return time.Since(establishedAt), err
	}

	// Writer loop: heartbeat + telemetry on a fixed interval.
	go func() {
		interval := time.Duration(cfg.HeartbeatIntervalSeconds) * time.Second
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		refreshedRuntimeResults := make(map[string]bool)
		for {
			select {
			case <-sessionCtx.Done():
				errCh <- sessionCtx.Err()
				return
			case <-ticker.C:
				if err := sendInstanceSnapshot(sessionCtx, conn, commands.instanceManager()); err != nil {
					errCh <- err
					return
				}
				if err := sendCalibrationHeartbeat(sessionCtx, conn, cfg.NodeID, commands.Ready(), commands.availability()); err != nil {
					errCh <- err
					return
				}
			case <-commands.instanceManager().changed:
				if err := sendInstanceSnapshot(sessionCtx, conn, commands.instanceManager()); err != nil {
					errCh <- err
					return
				}
				go func() {
					advertisements := discoverAdapters(sessionCtx, cfg, log, commands)
					select {
					case capabilitiesCh <- advertisements:
					case <-sessionCtx.Done():
					}
				}()
			case <-observer.ready:
				observation, ok := observer.next()
				if !ok {
					continue
				}
				if err := sendEnvelope(sessionCtx, conn, wsproto.MsgLoadObservation, observation); err != nil {
					observer.wake()
					errCh <- err
					return
				}
				observer.sent()
			case disk := <-diskCh:
				if err := sendEnvelope(sessionCtx, conn, wsproto.MsgDiskInventory, disk); err != nil {
					errCh <- err
					return
				}
			case telemetry := <-telemetryCh:
				observer.mu.Lock()
				observer.telemetry = append([]wsproto.AcceleratorTelemetry(nil), telemetry.Accelerators...)
				observer.telemetryAt = time.Now()
				observer.mu.Unlock()
				if err := sendEnvelope(sessionCtx, conn, wsproto.MsgTelemetry, telemetry); err != nil {
					errCh <- err
					return
				}
			case advertisements := <-capabilitiesCh:
				payload := capabilitiesPayloadForConfig(cfg, advertisements)
				if err := sendEnvelope(sessionCtx, conn, wsproto.MsgCapabilities, payload); err != nil {
					errCh <- err
					return
				}
			case result := <-commandResultsCh:
				if err := sendCommandResult(sessionCtx, conn, cfg.NodeID, commands.Ready(), result, commands.availability()); err != nil {
					errCh <- err
					return
				}
				_, replaced := result.Result["original_runtime_identity"]
				_, routesChanged := result.Result["runtime_targets_changed"]
				if (replaced || routesChanged) && !refreshedRuntimeResults[result.ID] {
					refreshedRuntimeResults[result.ID] = true
					if routesChanged {
						advertisements := discoverAdapters(sessionCtx, cfg, log, commands)
						if err := sendEnvelope(sessionCtx, conn, wsproto.MsgCapabilities, capabilitiesPayloadForConfig(cfg, advertisements)); err != nil {
							log.Warn("runtime pack routes could not be re-advertised")
							errCh <- err
							return
						}
						if err := finishRuntimeRouteMaintenance(sessionCtx, cfg, advertisements); err != nil {
							log.Warn("runtime route maintenance could not be released", "error", boundedLogText(err.Error(), 160))
						}
					} else {
						go func() {
							advertisements := discoverAdapters(sessionCtx, cfg, log, commands)
							select {
							case capabilitiesCh <- advertisements:
							case <-sessionCtx.Done():
							}
						}()
					}
				}
			case progress := <-commandProgressCh:
				if err := sendEnvelope(sessionCtx, conn, wsproto.MsgCommandProgress, progress); err != nil {
					errCh <- err
					return
				}
			}
		}
	}()

	select {
	case <-ctx.Done():
		return time.Since(establishedAt), ctx.Err()
	case err := <-errCh:
		return time.Since(establishedAt), err
	}
}

func registerPayloadForConfig(cfg *Config, readiness ...bool) wsproto.RegisterPayload {
	var ready *bool
	if len(readiness) > 0 {
		value := readiness[0]
		ready = &value
	}
	return wsproto.RegisterPayload{
		NodeID: cfg.NodeID, NodeName: cfg.NodeName, LocationClass: cfg.LocationClass,
		PowerControlMode: cfg.PowerControlMode, AgentVersion: cfg.AgentVersion,
		Ready:             ready,
		CapabilityVersion: cfg.CapabilityVersion, Capabilities: cfg.Capabilities,
		Capacity: cfg.Capacity, MaxAcceleratorsPerWorkload: cfg.MaxAcceleratorsPerWorkload,
	}
}

func capabilitiesPayloadForConfig(cfg *Config, adapters []wsproto.AdapterAdvertisement) wsproto.CapabilitiesPayload {
	return wsproto.CapabilitiesPayload{
		NodeID: cfg.NodeID, CapabilityVersion: cfg.CapabilityVersion,
		Capabilities: cfg.Capabilities, Capacity: cfg.Capacity,
		MaxAcceleratorsPerWorkload: cfg.MaxAcceleratorsPerWorkload, Adapters: adapters,
	}
}

func discoverAdapters(ctx context.Context, cfg *Config, log *slog.Logger, commandHandler CommandHandler) []wsproto.AdapterAdvertisement {
	return discoverAdaptersForSession(ctx, cfg, log, commandHandler, false)
}

func discoverAdaptersForSession(ctx context.Context, cfg *Config, log *slog.Logger, commandHandler CommandHandler, reconnect bool) []wsproto.AdapterAdvertisement {
	advertisements := make([]wsproto.AdapterAdvertisement, 0, len(cfg.LlamaCPP.Servers)+1+len(cfg.RuntimePackTargets))
	advertisements = append(advertisements, cfg.RuntimePackTargets...)
	for serverIndex, server := range cfg.LlamaCPP.Servers {
		if server.JournalUnit != "" {
			state, err := observeLlamaUnit(ctx, server.JournalUnit)
			if err == nil && !state.active { // a hand-started router that is not enabled still serves
				logLlamaUnitState(log, serverIndex, server.JournalUnit, state.name())
				advertisements = append(advertisements, disabledLlamaAdvertisement(cfg.NodeID, server))
				continue
			}
			if err != nil {
				logLlamaUnitState(log, serverIndex, server.JournalUnit, "unknown")
			}
		}
		discoveryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		advertisement, err := DiscoverLlamaCPP(discoveryCtx, cfg.NodeID, server)
		cancel()
		if err != nil {
			// Upstream response bodies are external data and never logged; the
			// error itself is bounded so a hostile runtime cannot flood logs.
			log.Warn("llama.cpp discovery failed", "server_index", serverIndex, "err", boundedLogText(err.Error(), 240))
			continue
		}
		applyIdleUnloadConfig(cfg, &server, &advertisement)
		if advertisement.CapabilityGeneration == 0 {
			advertisement.CapabilityGeneration = cfg.CommandRecoveryGeneration
			if advertisement.CapabilityGeneration == 0 {
				advertisement.CapabilityGeneration = 1
			}
		}
		// Discovery/probe facts are never production proof. A node may re-enable
		// the capability only after a complete live exercise through the same
		// driver used by signed checkpoint commands. Failure is fail-closed.
		if cfg.Checkpoint.Enabled {
			// The authenticated launch-plan/unit join belongs to the later fixed
			// launcher integration. Until it exists locally, neither a persisted
			// legacy/v2 proof nor a disruptive probe may be reused or issued.
			clearCheckpointCapability(&advertisement)
			advertisements = append(advertisements, advertisement)
			continue
		}
		clearCheckpointCapability(&advertisement)
		advertisements = append(advertisements, advertisement)
	}
	if cfg.ComfyUI.Endpoint != "" {
		discoveryCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		advertisement, err := DiscoverComfyUI(discoveryCtx, cfg)
		cancel()
		if err != nil {
			log.Warn("ComfyUI discovery failed")
		} else {
			advertisements = append(advertisements, advertisement)
		}
	}
	if p, ok := commandHandler.(*commandProcessor); ok {
		advertisements = append(advertisements, p.instanceManager().advertisements()...)
	}
	if cfg.IdleUnloadSeconds > 0 {
		for index := range advertisements {
			applyIdleUnloadConfig(cfg, nil, &advertisements[index])
		}
	}
	for index := range advertisements {
		advertisement := &advertisements[index]
		if advertisement.AcceleratorID == "" {
			advertisement.AcceleratorID = fmt.Sprintf("%s-gpu%d", cfg.NodeID, advertisement.AcceleratorIndex)
		}
		if len(advertisement.CompanionAcceleratorIDs) == 0 {
			for _, companion := range advertisement.CompanionAcceleratorIndexes {
				if companion != advertisement.AcceleratorIndex {
					advertisement.CompanionAcceleratorIDs = append(advertisement.CompanionAcceleratorIDs, fmt.Sprintf("%s-gpu%d", cfg.NodeID, companion))
				}
			}
		}
	}
	return advertisements
}

func applyIdleUnloadConfig(cfg *Config, server *LlamaCPPServerConfig, advertisement *wsproto.AdapterAdvertisement) {
	if cfg == nil || advertisement == nil || advertisement.IdleUnloadSeconds > 0 {
		return
	}
	if server != nil && server.IdleUnloadSeconds > 0 {
		advertisement.IdleUnloadSeconds = server.IdleUnloadSeconds
		return
	}
	if cfg.IdleUnloadSeconds > 0 {
		advertisement.IdleUnloadSeconds = cfg.IdleUnloadSeconds
	}
}

func checkpointProofMatchesAdvertisement(proof runtime.CheckpointCapabilityProof, cfg *Config, server LlamaCPPServerConfig, advertisement wsproto.AdapterAdvertisement) bool {
	profile := advertisement.ActiveRuntimeProfile
	if profile == "" {
		profile = "default"
	}
	generation := advertisement.CapabilityGeneration
	if generation == 0 {
		generation = cfg.CommandRecoveryGeneration
		if generation == 0 {
			generation = 1
		}
	}
	return proof.NodeID == cfg.NodeID &&
		proof.TargetID == canonicalTargetID(cfg.NodeID, advertisement.ID) &&
		proof.ModelFingerprint == advertisement.ModelFingerprint &&
		proof.RuntimeIdentity == advertisement.Version &&
		proof.ProfileFingerprint == profile &&
		proof.ContextLimit == advertisement.ContextLimit &&
		proof.AcceleratorID == fmt.Sprintf("%s-gpu%d", cfg.NodeID, server.AcceleratorIndex) &&
		advertisement.AcceleratorIndex == server.AcceleratorIndex &&
		proof.Generation == generation
}

func checkpointProofPath(base, targetID string) string {
	if base == "" || targetID == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(targetID))
	return filepath.Join(filepath.Dir(base), filepath.Base(base)+"."+strings.ToLower(hex.EncodeToString(sum[:6]))+".json")
}

func capabilityDiscoveryLoop(ctx context.Context, cfg *Config, log *slog.Logger, out chan<- []wsproto.AdapterAdvertisement, commandHandler CommandHandler) {
	interval := time.Duration(cfg.CapabilityRefreshSeconds) * time.Second
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			advertisements := discoverAdapters(ctx, cfg, log, commandHandler)
			select {
			case out <- advertisements:
			default:
			}
		}
	}
}

func sendHeartbeat(ctx context.Context, conn *websocket.Conn, nodeID string, ready bool) error {
	return sendEnvelope(ctx, conn, wsproto.MsgHeartbeat, wsproto.HeartbeatPayload{NodeID: nodeID, Ready: ready})
}

func telemetrySamplingLoop(ctx context.Context, cfg *Config, log *slog.Logger, sampler *SystemSampler, logs func() []logging.Entry, query func(context.Context) ([]wsproto.AcceleratorTelemetry, error), out chan wsproto.TelemetryPayload, processSamplers ...*processVRAMSampler) {
	interval := time.Duration(cfg.HeartbeatIntervalSeconds) * time.Second
	if interval <= 0 {
		interval = 2 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	processSampler := newProcessVRAMSampler(cfg, nil)
	if len(processSamplers) > 0 && processSamplers[0] != nil {
		processSampler = processSamplers[0]
	}
	var previousSample time.Time
	var lastAccelerators []wsproto.AcceleratorTelemetry
	lastReservedState := ""
	for {
		queryTimeout := 5 * time.Second
		if interval > queryTimeout {
			queryTimeout = interval
		}
		queryCtx, cancel := context.WithTimeout(ctx, queryTimeout)
		accelerators, err := query(queryCtx)
		cancel()
		if err != nil {
			log.Warn("gpu telemetry query failed (preserving last inventory)")
			accelerators = append([]wsproto.AcceleratorTelemetry(nil), lastAccelerators...)
		}
		var state string
		var reserveErr error
		accelerators, state, reserveErr = filterReservedAccelerators(accelerators, envOr("VG_GPU_RESERVED_FILE", "/etc/vram-governor/gpu-reserved.json"))
		if state != lastReservedState {
			if reserveErr != nil {
				log.Error("GPU reservation file invalid; advertising no accelerators", "error", reserveErr)
			} else if state != "" {
				log.Info("reserved GPUs", "cards", state)
			} else if lastReservedState != "" {
				log.Info("GPU reservations cleared")
			}
			lastReservedState = state
		}
		lastAccelerators = append(lastAccelerators[:0], accelerators...)
		now := time.Now()
		cadence := interval
		if !previousSample.IsZero() {
			cadence = now.Sub(previousSample)
		}
		previousSample = now
		processes := processSampler.sample(ctx, cadence, accelerators)
		telemetry := wsproto.TelemetryPayload{Processes: processes, NodeID: cfg.NodeID, Accelerators: accelerators, System: sampler.Sample(), RAM: readWarmStatus(cfg.WarmStatusPath), AIMode: readAIModeStatus(cfg.AIModeCommand, cfg.AIModeStatePath, time.Now())}
		if logs != nil {
			for _, entry := range logs() {
				telemetry.AgentLogs = append(telemetry.AgentLogs, wsproto.LogEntry{Timestamp: entry.Timestamp, Level: entry.Level, Message: entry.Message, Attributes: entry.Attributes})
			}
		}
		select {
		case out <- telemetry:
		default:
			// Keep the freshest sample without ever blocking liveness.
			select {
			case <-out:
			default:
			}
			select {
			case out <- telemetry:
			default:
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func sendEnvelope(ctx context.Context, conn *websocket.Conn, t wsproto.MsgType, payload any) error {
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	env := wsproto.Envelope{Type: t, Time: time.Now().UTC(), Payload: b}
	return wsjson.Write(ctx, conn, env)
}

func boundedLogText(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	return text[:limit] + "…"
}

// sendCommandResult publishes stable readiness before releasing the controller
// waiter. A heartbeat sent during the command may still say not-ready.
func sendCommandResult(ctx context.Context, conn *websocket.Conn, nodeID string, ready bool, result wsproto.CommandResultPayload, availability ...commandAvailability) error {
	if err := sendCalibrationHeartbeat(ctx, conn, nodeID, ready, availability...); err != nil {
		return err
	}
	return sendEnvelope(ctx, conn, wsproto.MsgCommandResult, result)
}

// controllerHTTPClient trusts the controller's private CA when one is
// configured, so every request to the controller (the websocket and plain
// HTTPS such as the pack bundle fetch) verifies the same identity. A nil
// client means the default transport.
func controllerHTTPClient(cfg *Config, timeout time.Duration) (*http.Client, error) {
	if cfg.ControllerCAFile == "" {
		if timeout == 0 {
			return nil, nil
		}
		return &http.Client{Timeout: timeout}, nil
	}
	pem, err := os.ReadFile(cfg.ControllerCAFile)
	if err != nil {
		return nil, errors.New("controller CA could not be read")
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		roots = x509.NewCertPool()
	}
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("controller CA file has no certificates")
	}
	return &http.Client{Timeout: timeout, Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}}, nil
}
