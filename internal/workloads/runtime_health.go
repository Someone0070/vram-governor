package workloads

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
)

// Runtime failures with no delivered output belong to admission, not to the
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
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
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
