package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// Router startup responses mean its child cannot serve yet. Clear stale
// residency as well as gating admission so the normal lifecycle can load it.
func backendModelUnavailable(target Target, failure error) bool {
	if target.Cloud || target.Adapter != "llamacpp" {
		return false
	}
	var backend *BackendError
	return errors.As(failure, &backend) && (backend.Status == http.StatusServiceUnavailable || backend.Status == http.StatusBadRequest && (backendModelNotLoaded(failure) || strings.Contains(strings.ToLower(backend.Message), "loading model")))
}

// Runtime failures with a safe delivered prefix belong to admission, not to the
// client. A cancelled client is handled by the caller before reaching here.
func localRuntimeFailure(target Target, failure error) bool {
	if target.Cloud || failure == nil || errors.Is(failure, context.Canceled) {
		return false
	}
	var backend *BackendError
	if errors.As(failure, &backend) && (backend.Status == 502 || backend.Status == 503 || backend.Status == 504 || backend.Status == 400 && (backendModelNotLoaded(failure) || strings.Contains(strings.ToLower(backend.Message), "loading model"))) {
		return true
	}
	// A timeout is not a dead runtime: a long job that hit a client deadline
	// would otherwise rerun from scratch forever.
	if errors.Is(failure, context.DeadlineExceeded) {
		return false
	}
	var network net.Error
	if errors.As(failure, &network) && network.Timeout() {
		return false
	}
	return errors.As(failure, &network) || errors.Is(failure, io.EOF) || errors.Is(failure, io.ErrUnexpectedEOF) || errors.Is(failure, syscall.ECONNRESET) || errors.Is(failure, syscall.ECONNREFUSED)
}

type runtimeFailure struct {
	target  Target
	since   time.Time
	probed  atomic.Bool
	probing atomic.Bool
}

func (m *Manager) markRuntimeFailed(target Target) {
	m.runtimeFailures.LoadOrStore(target.ID, &runtimeFailure{target: target, since: time.Now().UTC()})
	m.signal()
}

func (m *Manager) runtimeUnavailable(target Target, model ...string) bool {
	if m.commandUnavailable(target) && !(len(model) > 0 && m.residentUnderResidencyFence(context.Background(), target, model[0])) {
		return true
	}
	if _, failed := m.runtimeFailures.Load(target.ID); failed {
		return true
	}
	_, held := m.calibrationHolds.Load(target.NodeID)
	return held && !target.Cloud
}

// Reconciliation supplies the cadence; no request sleeps or backend retry loop
// holds a reservation while a runtime is down. A successful probe clears the fault.
func (m *Manager) probeFailedRuntimes(ctx context.Context) {
	m.runtimeFailures.Range(func(key, value any) bool {
		fault := value.(*runtimeFailure)
		if !fault.probing.CompareAndSwap(false, true) {
			return true
		}
		if !m.trackAsync() {
			fault.probing.Store(false)
			return false
		}
		go func() {
			defer m.untrackAsync()
			defer fault.probing.Store(false)
			target := m.targetByID(fault.target.ID)
			if target.ID == "" {
				target = fault.target
			}
			healthy := probeRuntimeHealth(ctx, target)
			fault.probed.Store(true)
			if healthy {
				now := time.Now().UTC()
				duration := now.Sub(fault.since)
				if previous, ok, err := m.runtimeRecoveryHistory(ctx, fault.target.ID); err == nil && ok {
					duration = max(duration, previous.duration)
				}
				m.runtimeRecoveries.Store(key, runtimeRecovery{at: now, duration: duration})
				m.audit(ctx, "", "", "runtime.recovered", "info", map[string]any{"target": fault.target.ID, "at": now, "duration": duration})
				if m.runtimeFailures.CompareAndDelete(key, fault) {
					m.signal()
				}
			}
		}()
		return true
	})
}

// probeRuntimeHealth is shared by runtime recovery and running-node loss.
// An agent connection is independent of the runtime's serving connection.
func probeRuntimeHealth(ctx context.Context, target Target) bool {
	probeCtx, cancel := context.WithTimeout(ctx, runtimeFailureProbeTimeout)
	defer cancel()
	path := "/health"
	if target.Adapter == "llamacpp" {
		path = "/v1/models"
	}
	req, err := http.NewRequestWithContext(probeCtx, http.MethodGet, strings.TrimRight(target.Endpoint, "/")+path, nil)
	if err != nil {
		return false
	}
	if target.Authorization != "" {
		req.Header.Set("Authorization", target.Authorization)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return false
	}
	// A reset after headers or an oversized response is not health.
	n, err := io.Copy(io.Discard, io.LimitReader(response.Body, (1<<20)+1))
	return err == nil && n <= 1<<20
}

func (m *Manager) CalibrationHeld(nodeID, token string) bool {
	held, ok := m.calibrationHolds.Load(nodeID)
	return ok && held == token
}

func (m *Manager) CalibrationActive(nodeID string) bool {
	_, ok := m.calibrationHolds.Load(nodeID)
	return ok
}

// SetCalibrationHold closes admission before the controller acknowledges a
// maintenance marker. Existing reservations must drain before routers stop.
func (m *Manager) SetCalibrationHold(nodeID, token string) {
	if token == "" {
		m.calibrationHolds.Delete(nodeID)
	} else {
		m.calibrationHolds.Store(nodeID, token)
	}
	m.signal()
}

// NodeIdleForCalibration includes queued work that this node could serve and
// recent completed requests, so an empty slot between requests is not idle.
func (m *Manager) NodeIdleForCalibration(ctx context.Context, nodeID string, since time.Time) bool {
	rows, err := m.store.ListControllerWorkloads(ctx)
	if err != nil {
		return false
	}
	recent, err := m.store.ListRecentWorkloads(ctx, since)
	if err != nil {
		return false
	}
	rows = append(rows, recent...)
	// An admission already inside its lifecycle fence may still be loading a
	// model. Refuse this calibration pass without blocking node heartbeats.
	if !m.residencyAdmissionMu.TryLock() {
		return false
	}
	defer m.residencyAdmissionMu.Unlock()
	m.mu.RLock()
	targets := make(map[string]Target)
	for id, target := range m.targets {
		if target.NodeID == nodeID {
			targets[id] = target
		}
	}
	for id, target := range m.retiredTargets {
		if target.NodeID == nodeID {
			targets[id] = target
		}
	}
	for id := range targets {
		if key := m.runtimeProfileTransitionTarget[id]; key != "" && m.runtimeProfileTransitions[key] != nil {
			m.mu.RUnlock()
			return false
		}
	}
	for _, reservation := range m.reservations {
		if reservation != nil {
			if _, owns := targets[reservation.targetID]; owns {
				m.mu.RUnlock()
				return false
			}
		}
	}
	m.mu.RUnlock()
	for _, row := range rows {
		if row.Plan != nil {
			if _, owns := targets[row.Plan.TargetID]; owns && (!isTerminalWorkloadStatus(row.Status) || !row.UpdatedAt.Before(since)) {
				return false
			}
		}
		if isTerminalWorkloadStatus(row.Status) {
			continue
		}
		for id, target := range targets {
			if target.Adapter != row.Request.Adapter || target.Cloud {
				continue
			}
			if row.Request.PinnedTargetID != "" && row.Request.PinnedTargetID != id {
				continue
			}
			model := workloadModel(row)
			if model == "" || containsString(target.Models, model) {
				return false
			}
		}
	}
	return true
}

type nodeCommandBlocks struct {
	targets      map[string]bool
	accelerators map[string]bool
}

// SetNodeCommandAvailability replaces a node's complete pending-command snapshot.
// Runtime probes cannot clear a durable command fence.
func (m *Manager) SetNodeCommandAvailability(nodeID string, targets, accelerators []string) {
	blocked := nodeCommandBlocks{targets: make(map[string]bool), accelerators: make(map[string]bool)}
	for _, id := range targets {
		blocked.targets[id] = true
	}
	for _, id := range accelerators {
		blocked.accelerators[id] = true
	}
	m.commandBlocks.Store(nodeID, blocked)
	m.signal()
}

func (m *Manager) commandUnavailable(target Target) bool {
	nodeID := target.NodeID
	if nodeID == "" {
		nodeID = mustNodeID(target)
	}
	value, ok := m.commandBlocks.Load(nodeID)
	if !ok {
		return false
	}
	blocked := value.(nodeCommandBlocks)
	if blocked.targets[target.ID] || blocked.accelerators[target.AcceleratorID] {
		return true
	}
	for _, id := range target.CompanionAcceleratorIDs {
		if blocked.accelerators[id] {
			return true
		}
	}
	return false
}

// Probe scheduling and request timeouts are independent of the measured
// recovery window used to settle attached streams.
const runtimeFailureProbeTimeout = time.Second
const runtimeFailureProbeCadence = time.Second

var errLocalStreamFailed = errors.New("local stream runtime failed")

type streamRuntimeAttempt struct {
	Attempt int       `json:"attempt"`
	Target  string    `json:"target"`
	At      time.Time `json:"at"`
	Error   string    `json:"error"`
	Pending bool      `json:"pending,omitempty"`
}

// Ignore transient admission fences when counting candidates: the very runtime
// faults being measured must not shrink N. Models lists include loadable models.
func (m *Manager) streamRuntimeCandidates(w *domain.Workload) map[string]bool {
	candidates := make(map[string]bool)
	model := workloadModel(w)
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, target := range m.targets {
		if target.Adapter != w.Request.Adapter || !target.Enabled || target.Quarantined || target.Cloud {
			continue
		}
		if w.Request.PinnedTargetID != "" && w.Request.PinnedTargetID != target.ID {
			continue
		}
		if model != "" && (!containsString(target.Models, model) || !containsString(target.ResidentModels, model) && !target.SupportsModelLifecycle) {
			continue
		}
		if target.ContextLimit > 0 && target.ContextLimit < w.Request.Bounds.ContextTokens {
			continue
		}
		candidates[target.ID] = true
	}
	return candidates
}

type runtimeRecovery struct {
	at       time.Time
	duration time.Duration
}

func (m *Manager) runtimeRecoveryHistory(ctx context.Context, targetID string) (runtimeRecovery, bool, error) {
	if value, ok := m.runtimeRecoveries.Load(targetID); ok {
		return value.(runtimeRecovery), true, nil
	}
	events, err := m.store.ListAuditEvents(ctx, "", 1000)
	if err != nil {
		return runtimeRecovery{}, false, err
	}
	for _, event := range events {
		if event.Type != "runtime.recovered" {
			continue
		}
		var sample struct {
			Target   string
			At       time.Time
			Duration time.Duration
		}
		if err := json.Unmarshal(event.Payload, &sample); err != nil {
			return runtimeRecovery{}, false, err
		}
		if sample.Target == targetID && sample.Duration > 0 {
			recovery := runtimeRecovery{at: sample.At, duration: sample.Duration}
			value, _ := m.runtimeRecoveries.LoadOrStore(targetID, recovery)
			return value.(runtimeRecovery), true, nil
		}
	}
	return runtimeRecovery{}, false, nil
}

// Use the longest observed recovery, so a known slow restart gets its full
// measured opportunity. With no recovery history, use the most recent
// store.DurationEvidenceSamples successful model loads per transition direction.
// Unknown timing leaves the stream queued rather than inventing a deadline.
func (m *Manager) runtimeRecoveryWindow(ctx context.Context, targetID, model string) (time.Duration, error) {
	if recovery, ok, err := m.runtimeRecoveryHistory(ctx, targetID); err != nil {
		return 0, err
	} else if ok {
		return recovery.duration, nil
	}
	var window time.Duration
	if backing, ok := m.store.(store.CapabilityStore); ok {
		err := store.WalkCapability(ctx, backing, store.CapabilityQuery{Kind: "load"}, func(r capability.Record) {
			if r.Load != nil && r.Load.TargetID == targetID && r.Load.Model == model && r.Load.Outcome == "loaded" {
				window = max(window, time.Duration(r.Load.WallSeconds*float64(time.Second)))
			}
		})
		if err != nil {
			return 0, err
		}
	}
	transitions, err := m.store.ListTargetResidencyTransitions(ctx, targetID, model)
	if err != nil {
		return 0, err
	}
	for _, tr := range transitions {
		if tr.TargetID == targetID && tr.Model == model && tr.ToTier == domain.ResidencyHotVRAM && tr.Status == domain.ResidencyTransitionSucceeded && tr.StartedAt != nil && tr.FinishedAt != nil {
			window = max(window, tr.FinishedAt.Sub(*tr.StartedAt))
		}
	}
	return window, nil
}

func streamRuntimeExhaustion(n int, attempts []streamRuntimeAttempt) error {
	details := make([]string, 0, len(attempts))
	for _, attempt := range attempts {
		details = append(details, fmt.Sprintf("attempt %d on %s at %s: %s", attempt.Attempt, attempt.Target, attempt.At.Format(time.RFC3339Nano), attempt.Error))
	}
	return fmt.Errorf("stream recovery exhausted all %d candidate placements within measured runtime recovery window: %s", n, strings.Join(details, "; "))
}

// Reconciliation checks queued continuations too: no new execution attempt is
// necessary for a runtime that never comes back to exhaust its measured window.
func (m *Manager) streamRuntimeWaitExhausted(ctx context.Context, w *domain.Workload) (error, error) {
	candidates := m.streamRuntimeCandidates(w)
	if len(candidates) == 0 {
		return nil, nil
	}
	faults := make(map[string]*runtimeFailure, len(candidates))
	for id := range candidates {
		value, failed := m.runtimeFailures.Load(id)
		if !failed {
			return nil, nil
		}
		faults[id] = value.(*runtimeFailure)
	}
	events, err := m.store.ListAuditEvents(ctx, w.Request.OwnerID, 1000)
	if err != nil {
		return nil, err
	}
	var attempts []streamRuntimeAttempt
	for _, event := range events {
		if event.WorkloadID == w.Request.ID && event.Type == "workload.stream_runtime_failed" {
			if err := json.Unmarshal(event.Payload, &attempts); err != nil {
				return nil, err
			}
			break
		}
	}
	if len(attempts) == 0 {
		return nil, nil
	}
	now := time.Now()
	for id, fault := range faults {
		window, err := m.runtimeRecoveryWindow(ctx, id, workloadModel(w))
		if err != nil {
			return nil, err
		}
		if window <= 0 {
			return nil, nil
		}
		// A placement that recovered and immediately failed again has already
		// had its opportunity. Combine that evidence with expired outages on
		// other candidates, rather than retrying the recovered one forever.
		repeated := false
		for i := len(attempts) - 1; i >= 0; i-- {
			attempt := attempts[i]
			if attempt.Target != id {
				continue
			}
			repeated = !attempt.Pending && !attempt.At.Before(fault.since) && now.Sub(attempt.At) <= window
			break
		}
		if !repeated && (!fault.probed.Load() || fault.probing.Load() || now.Sub(fault.since) < window) {
			return nil, nil
		}
	}
	// A successful probe may have cleared a fault while history was read.
	for id, fault := range faults {
		if current, ok := m.runtimeFailures.Load(id); !ok || current != fault {
			return nil, nil
		}
	}
	return streamRuntimeExhaustion(len(candidates), attempts), nil
}

// Each audit entry carries the bounded suffix, so an edge attaching to a new
// controller can recover the evidence without changing the workload schema.
func (m *Manager) streamRuntimeExhausted(ctx context.Context, w *domain.Workload, target Target, s *streamSession, failure error, wasFailed bool) (error, error) {
	candidates := m.streamRuntimeCandidates(w)
	candidates[target.ID] = true
	n := len(candidates)
	if len(s.runtimeAttempts) == 0 {
		events, err := m.store.ListAuditEvents(ctx, w.Request.OwnerID, 1000)
		if err != nil {
			return nil, fmt.Errorf("read stream recovery attempts: %w", err)
		}
		for _, event := range events {
			if event.WorkloadID == w.Request.ID && event.Type == "workload.stream_runtime_failed" {
				if err := json.Unmarshal(event.Payload, &s.runtimeAttempts); err != nil {
					return nil, fmt.Errorf("decode stream recovery attempts: %w", err)
				}
				break
			}
		}
	}
	now := time.Now().UTC()
	pending := true
	recovered, ok, historyErr := m.runtimeRecoveryHistory(ctx, target.ID)
	if historyErr != nil {
		return nil, historyErr
	}
	if ok && !wasFailed {
		for _, previous := range s.runtimeAttempts {
			if previous.Target == target.ID && recovered.at.After(previous.At) {
				pending = false
			}
		}
	}
	s.runtimeAttempts = append(s.runtimeAttempts, streamRuntimeAttempt{Attempt: w.ExecutionAttempts, Target: target.ID, At: now, Error: failure.Error(), Pending: pending})
	if len(s.runtimeAttempts) > n+n {
		s.runtimeAttempts = s.runtimeAttempts[len(s.runtimeAttempts)-n-n:]
	}
	payload, _ := json.Marshal(s.runtimeAttempts)
	if err := m.store.AppendAuditEvent(ctx, &domain.AuditEvent{ID: newID("evt"), Timestamp: now, OwnerID: w.Request.OwnerID, WorkloadID: w.Request.ID, Type: "workload.stream_runtime_failed", Severity: "warn", Payload: payload}); err != nil {
		return nil, fmt.Errorf("persist stream recovery attempts: %w", err)
	}
	if exhausted, err := m.streamRuntimeWaitExhausted(ctx, w); exhausted != nil || err != nil {
		return exhausted, err
	}
	if len(s.runtimeAttempts) < n {
		return nil, nil
	}
	var window time.Duration
	for id := range candidates {
		measured, err := m.runtimeRecoveryWindow(ctx, id, workloadModel(w))
		if err != nil {
			return nil, err
		}
		if measured <= 0 {
			return nil, nil
		}
		window = max(window, measured)
	}
	seen := make(map[string]bool)
	for i, attempt := range s.runtimeAttempts[len(s.runtimeAttempts)-n:] {
		if attempt.Pending || !candidates[attempt.Target] || seen[attempt.Target] || now.Sub(attempt.At) > window || attempt.Attempt != w.ExecutionAttempts-n+1+i {
			return nil, nil
		}
		seen[attempt.Target] = true
	}
	return streamRuntimeExhaustion(n, s.runtimeAttempts), nil
}

func (s *streamSession) resumeSafe(req domain.WorkloadRequest) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nodeLossResumeSafeLocked(req)
}

// Only usage changes; deltas and the final segment's finish reason pass through.
func (s *streamSession) resumeUsageLocked(chunk []byte) []byte {
	if s.resumePrefixTokens == 0 || !bytes.Contains(chunk, []byte(`"usage"`)) {
		return chunk
	}
	lines := bytes.Split(chunk, []byte("\n"))
	for i, line := range lines {
		data, ok := bytes.CutPrefix(line, []byte("data:"))
		if !ok {
			continue
		}
		var event map[string]any
		if json.Unmarshal(bytes.TrimSpace(data), &event) != nil {
			continue
		}
		container := event
		if response, ok := event["response"].(map[string]any); ok {
			container = response
		}
		usage, ok := container["usage"].(map[string]any)
		if !ok {
			continue
		}
		key := "completion_tokens"
		input := "prompt_tokens"
		if _, ok := usage["output_tokens"]; ok {
			key, input = "output_tokens", "input_tokens"
		}
		output, ok := usage[key].(float64)
		if !ok {
			continue
		}
		usage[key] = output + float64(s.resumePrefixTokens)
		if prompt, ok := usage[input].(float64); ok {
			usage["total_tokens"] = prompt + usage[key].(float64)
		}
		encoded, err := json.Marshal(event)
		if err == nil {
			lines[i] = append([]byte("data: "), encoded...)
		}
	}
	return bytes.Join(lines, []byte("\n"))
}
