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

	"vram-governor/internal/domain"
)

// Runtime failures with a safe delivered prefix belong to admission, not to the
// client. A cancelled client is handled by the caller before reaching here.
func localRuntimeFailure(target Target, failure error) bool {
	if target.Cloud || failure == nil || errors.Is(failure, context.Canceled) {
		return false
	}
	var backend *BackendError
	if errors.As(failure, &backend) && (backend.Status == 502 || backend.Status == 503 || backend.Status == 504) {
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
	probing atomic.Bool
}

func (m *Manager) markRuntimeFailed(target Target) {
	m.runtimeFailures.Store(target.ID, &runtimeFailure{target: target})
	m.signal()
}

func (m *Manager) runtimeUnavailable(target Target) bool {
	if m.commandUnavailable(target) {
		return true
	}
	if _, failed := m.runtimeFailures.Load(target.ID); failed {
		return true
	}
	_, held := m.calibrationHolds.Load(target.NodeID)
	return held && !target.Cloud
}

// Reconciliation supplies the cadence; no request sleeps or backend retry loop
// holds a reservation while a runtime is down. Discovery also clears the fault.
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
			if probeRuntimeHealth(ctx, fault.target) && m.runtimeFailures.CompareAndDelete(key, fault) {
				m.signal()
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

// A full reconciliation cadence plus a health request gives a failed placement
// one opportunity to clear. Keep the retry evidence window tied to that probe.
const runtimeFailureProbeTimeout = time.Second
const runtimeFailureProbeCadence = time.Second

var errLocalStreamFailed = errors.New("local stream runtime failed")

type streamRuntimeAttempt struct {
	Attempt int       `json:"attempt"`
	Target  string    `json:"target"`
	At      time.Time `json:"at"`
	Error   string    `json:"error"`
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

// Each audit entry carries the bounded suffix, so an edge attaching to a new
// controller can recover the evidence without changing the workload schema.
func (m *Manager) streamRuntimeExhausted(ctx context.Context, w *domain.Workload, target Target, s *streamSession, failure error) (error, error) {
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
	s.runtimeAttempts = append(s.runtimeAttempts, streamRuntimeAttempt{Attempt: w.ExecutionAttempts, Target: target.ID, At: now, Error: failure.Error()})
	if len(s.runtimeAttempts) > n {
		s.runtimeAttempts = s.runtimeAttempts[len(s.runtimeAttempts)-n:]
	}
	payload, _ := json.Marshal(s.runtimeAttempts)
	if err := m.store.AppendAuditEvent(ctx, &domain.AuditEvent{ID: newID("evt"), Timestamp: now, OwnerID: w.Request.OwnerID, WorkloadID: w.Request.ID, Type: "workload.stream_runtime_failed", Severity: "warn", Payload: payload}); err != nil {
		return nil, fmt.Errorf("persist stream recovery attempts: %w", err)
	}
	if len(s.runtimeAttempts) < n {
		return nil, nil
	}
	seen := make(map[string]bool)
	for i, attempt := range s.runtimeAttempts {
		if !candidates[attempt.Target] || seen[attempt.Target] || now.Sub(attempt.At) > runtimeFailureProbeCadence+runtimeFailureProbeTimeout || attempt.Attempt != w.ExecutionAttempts-n+1+i {
			return nil, nil
		}
		seen[attempt.Target] = true
	}
	details := make([]string, 0, n)
	for _, attempt := range s.runtimeAttempts {
		details = append(details, fmt.Sprintf("attempt %d on %s at %s: %s", attempt.Attempt, attempt.Target, attempt.At.Format(time.RFC3339Nano), attempt.Error))
	}
	return fmt.Errorf("stream recovery exhausted all %d candidate placements within runtime probe window: %s", n, strings.Join(details, "; ")), nil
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
