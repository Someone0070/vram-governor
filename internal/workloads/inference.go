package workloads

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// ErrDraining means the core is shutting down; the edge resends the request
// to the next core with the same edge id.
var ErrDraining = errors.New("core draining")

var ErrUnsafeToolResume = errors.New("stream interrupted after tool-call output; partial tool calls cannot be resumed safely")

type inferenceState struct {
	submitMu        sync.Mutex
	mu              sync.Mutex
	now             func() time.Time
	ttl             time.Duration
	window          time.Duration
	recoveryReadyAt time.Time
	attached        sync.Map
	hubs            map[string]*inferenceHub
}

type inferenceHub struct {
	mu              sync.Mutex
	deliveryMu      sync.Mutex
	data            []byte
	deliveryEpoch   uint64
	changed         chan struct{}
	done            bool
	clientDelivered bool
	row             *domain.Workload
	err             error
}

func (m *Manager) ConfigureInferenceRetention(ttl, window time.Duration) {
	m.inference.mu.Lock()
	defer m.inference.mu.Unlock()
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if window <= 0 {
		window = 120 * time.Second
	}
	m.inference.ttl, m.inference.window = ttl, window
}
func (m *Manager) retention() (time.Duration, time.Duration) {
	m.inference.mu.Lock()
	defer m.inference.mu.Unlock()
	ttl, window := m.inference.ttl, m.inference.window
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if window <= 0 {
		window = 120 * time.Second
	}
	return ttl, window
}
func (m *Manager) BeginDrain() {
	m.drainMu.Lock()
	m.draining.Store(true)
	m.drainMu.Unlock()
}

// Draining also covers Close, which marks drain before cancelling any work.
func (m *Manager) Draining() bool { return m.draining.Load() }

func durableInference(req domain.WorkloadRequest) bool {
	return req.Plane == domain.PlaneOpenAI && (req.EdgeRequestID != "" || req.RequestFingerprint != "")
}

// LookupInference consumes a disconnected answer with a revision fence.
func (m *Manager) LookupInference(ctx context.Context, req domain.WorkloadRequest, delivered *domain.EdgeDelivered) (*domain.Workload, error) {
	lookup, ok := m.store.(store.InferenceLookup)
	if !ok {
		return nil, store.ErrNotFound
	}
	for {
		row, err := lookup.FindInferenceWorkload(ctx, req.PrincipalID, req.EdgeRequestID, req.RequestFingerprint, m.inferenceNow())
		if err != nil {
			return nil, err
		}
		sameEdge := req.EdgeRequestID != "" && row.Request.EdgeRequestID == req.EdgeRequestID
		for _, alias := range row.Request.EdgeRequestIDs {
			if alias == req.EdgeRequestID {
				sameEdge = true
			}
		}
		if !sameEdge {
			if row.HeldConsumed || row.HeldUntil == nil || !row.HeldUntil.After(m.inferenceNow()) {
				continue
			}
			copy := *row
			if req.EdgeRequestID != "" {
				copy.Request.EdgeRequestIDs = append(append([]string(nil), row.Request.EdgeRequestIDs...), req.EdgeRequestID)
			}
			if copy.Request.EdgeRequestID == "" && req.EdgeRequestID != "" {
				copy.Request.EdgeRequestID = req.EdgeRequestID
			}
			copy.HeldConsumed = true
			copy.HeldUntil = nil
			copy.InferenceRevision++
			row, err = m.store.CompareAndSwapWorkload(ctx, &copy, row.Revision, row.Status, row.CancellationOwner)
			if errors.Is(err, store.ErrWorkloadConflict) {
				continue
			}
			if err != nil {
				return nil, err
			}
		}
		if row.CreatedAt.Before(m.startedAt) && row.Request.EdgeRequestID != "" && !isTerminalWorkloadStatus(row.Status) {
			m.inference.mu.Lock()
			hub := m.inference.hubs[row.Request.ID]
			m.inference.mu.Unlock()
			if hub == nil && DeliveredToolCalls(delivered) {
				return nil, ErrUnsafeToolResume
			}
			if hub == nil && delivered != nil && len(delivered.Events) > 0 && !isTerminalWorkloadStatus(row.Status) {
				// The scheduler waits for this durable prefill before admitting recovery.
				copy := *row
				copy.ResumeDelivered = delivered
				copy.InferenceRevision++
				row, err = m.store.CompareAndSwapWorkload(ctx, &copy, row.Revision, row.Status, row.CancellationOwner)
				if errors.Is(err, store.ErrWorkloadConflict) {
					continue
				}
				if err != nil {
					return nil, err
				}
			}
		}
		m.inference.attached.Store(row.Request.ID, struct{}{})
		m.signal()
		if row.Request.InteractiveStream && !isTerminalWorkloadStatus(row.Status) {
			m.ensureInferenceHub(row)
		}
		return row, nil
	}
}

func (m *Manager) Submit(ctx context.Context, req domain.WorkloadRequest) (*domain.Workload, bool, error) {
	if !durableInference(req) {
		return m.submit(ctx, req)
	}
	m.inference.submitMu.Lock()
	defer m.inference.submitMu.Unlock()
	if row, err := m.LookupInference(ctx, req, nil); err == nil {
		return row, false, nil
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, false, err
	}
	if m.draining.Load() {
		return nil, false, ErrDraining
	}
	if req.EdgeRequestID != "" {
		digest := sha256.Sum256([]byte(req.PrincipalID + "\x00" + req.EdgeRequestID))
		req.ID = "edge-" + hex.EncodeToString(digest[:])
		m.inference.attached.Store(req.ID, struct{}{})
	}
	// The backend belongs to the manager, not the submitting HTTP connection.
	row, created, err := m.submit(context.WithoutCancel(ctx), req)
	if err == nil && req.EdgeRequestID != "" && row.Request.EdgeRequestID != req.EdgeRequestID {
		row, err = m.mutateInference(context.WithoutCancel(ctx), row.Request.ID, func(current *domain.Workload) error {
			if current.Request.EdgeRequestID == "" {
				current.Request.EdgeRequestID = req.EdgeRequestID
				current.InferenceRevision++
				return nil
			}
			for _, alias := range current.Request.EdgeRequestIDs {
				if alias == req.EdgeRequestID {
					return nil
				}
			}
			current.Request.EdgeRequestIDs = append(current.Request.EdgeRequestIDs, req.EdgeRequestID)
			current.InferenceRevision++
			return nil
		})
	}
	if err == nil && row.Request.InteractiveStream && !isTerminalWorkloadStatus(row.Status) {
		m.ensureInferenceHub(row)
	}
	return row, created, err
}

func (m *Manager) HoldInference(ctx context.Context, id string) error {
	m.drainMu.RLock()
	defer m.drainMu.RUnlock()
	// A drain cuts the edge's connection, not the client's: the edge
	// reattaches by id. Holding here would let an identical request claim
	// an answer whose client is still waiting.
	if m.draining.Load() {
		return nil
	}
	ttl, _ := m.retention()
	_, err := m.mutateInference(ctx, id, func(w *domain.Workload) error {
		if !durableInference(w.Request) || w.HeldConsumed || w.Status == domain.WorkloadCancelled || w.Status == domain.WorkloadFailed || w.Status == domain.WorkloadRejected {
			return nil
		}
		if w.HeldUntil == nil {
			until := m.inferenceNow().UTC().Add(ttl)
			w.HeldUntil = &until
			w.InferenceRevision++
		}
		return nil
	})
	return err
}

func (m *Manager) edgeAwaitingAttachment(w *domain.Workload) bool {
	if w.Request.EdgeRequestID == "" || !w.CreatedAt.Before(m.startedAt) {
		return false
	}
	_, ok := m.inference.attached.Load(w.Request.ID)
	return !ok
}

func (m *Manager) sweepInference(ctx context.Context, now time.Time) {
	var rows []*domain.Workload
	var err error
	if retention, ok := m.store.(store.InferenceRetention); ok {
		rows, err = retention.ListInferenceRetention(ctx)
	} else {
		rows, err = m.store.QueryWorkloadSummaries(ctx, store.WorkloadSummaryFilter{Retention: true})
	}
	if err != nil {
		return
	}
	m.inference.mu.Lock()
	for id, hub := range m.inference.hubs {
		hub.mu.Lock()
		done := hub.done
		hub.mu.Unlock()
		if done {
			delete(m.inference.hubs, id)
			m.inference.attached.Delete(id)
		}
	}
	m.inference.mu.Unlock()
	_, window := m.retention()
	m.inference.mu.Lock()
	readyAt := m.inference.recoveryReadyAt
	m.inference.mu.Unlock()
	if readyAt.IsZero() {
		readyAt = m.startedAt
	}
	for _, w := range rows {
		if isTerminalWorkloadStatus(w.Status) {
			m.inference.attached.Delete(w.Request.ID)
		}
		if !isTerminalWorkloadStatus(w.Status) && m.edgeAwaitingAttachment(w) && !now.Before(readyAt.Add(window)) {
			// Nobody came back for it (the client left during the restart):
			// run it anyway and hold the answer for the client's resend.
			m.inference.attached.Store(w.Request.ID, struct{}{})
			_ = m.HoldInference(ctx, w.Request.ID)
			m.signal()
			continue
		}
		if w.HeldUntil != nil && !now.Before(*w.HeldUntil) {
			_, _ = m.mutateInference(ctx, w.Request.ID, func(current *domain.Workload) error {
				if current.HeldUntil != nil && !now.Before(*current.HeldUntil) {
					current.HeldUntil = nil
					current.HeldConsumed = true
					current.InferenceRevision++
					if isTerminalWorkloadStatus(current.Status) {
						current.InlineOutput = nil
						current.StreamOutput = nil
						current.ResumeDelivered = nil
					}
				}
				return nil
			})
		}
		if isTerminalWorkloadStatus(w.Status) && w.HeldUntil == nil {
			m.inference.mu.Lock()
			delete(m.inference.hubs, w.Request.ID)
			m.inference.mu.Unlock()
		}
	}
}

func (m *Manager) HeldInferenceCount(ctx context.Context) (int, error) {
	if retention, ok := m.store.(store.InferenceRetention); ok {
		return retention.CountHeldInference(ctx, m.inferenceNow())
	}
	rows, err := m.store.QueryWorkloadSummaries(ctx, store.WorkloadSummaryFilter{Retention: true})
	if err != nil {
		return 0, err
	}
	n := 0
	now := m.inferenceNow()
	for _, w := range rows {
		if w.HeldUntil != nil && w.HeldUntil.After(now) && !w.HeldConsumed {
			n++
		}
	}
	return n, nil
}

func (m *Manager) ensureInferenceHub(w *domain.Workload) *inferenceHub {
	m.inference.mu.Lock()
	defer m.inference.mu.Unlock()
	if m.inference.hubs == nil {
		m.inference.hubs = make(map[string]*inferenceHub)
	}
	if h := m.inference.hubs[w.Request.ID]; h != nil {
		return h
	}
	h := &inferenceHub{changed: make(chan struct{})}
	m.inference.hubs[w.Request.ID] = h
	if w.ResumeDelivered != nil {
		for _, event := range w.ResumeDelivered.Events {
			h.data = append(h.data, []byte("data: ")...)
			h.data = append(h.data, event...)
			h.data = append(h.data, '\n', '\n')
		}
	}
	if isTerminalWorkloadStatus(w.Status) {
		h.data = append([]byte(nil), w.StreamOutput...)
		h.done = true
		h.row = w
		return h
	}
	if !m.trackAsync() {
		h.done = true
		h.err = fmt.Errorf("manager is closed")
		return h
	}
	go func() {
		defer m.untrackAsync()
		defer m.streamClients.Delete(w.Request.ID)
		m.lifecycleMu.Lock()
		ctx := m.managerCtx
		m.lifecycleMu.Unlock()
		if ctx == nil {
			ctx = context.Background()
		}
		row, err := m.runStream(ctx, w.Request.ID, func(chunk []byte) error {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.data = append(h.data, chunk...)
			close(h.changed)
			h.changed = make(chan struct{})
			return nil
		})
		h.mu.Lock()
		h.row, h.err, h.done = row, err, true
		close(h.changed)
		h.mu.Unlock()
	}()
	return h
}

// inferenceStreamDelivered reports bytes that an attached edge actually
// accepted. The hub's buffered bytes alone do not mean the client saw them.
func (m *Manager) inferenceStreamDelivered(id string) bool {
	m.inference.mu.Lock()
	h := m.inference.hubs[id]
	m.inference.mu.Unlock()
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.clientDelivered
}

func (m *Manager) resetUndeliveredInferenceStream(id string) bool {
	m.inference.mu.Lock()
	h := m.inference.hubs[id]
	m.inference.mu.Unlock()
	if h == nil {
		return true
	}
	h.deliveryMu.Lock()
	defer h.deliveryMu.Unlock()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.clientDelivered {
		return false
	}
	h.data = nil
	h.deliveryEpoch++
	return true
}

func (m *Manager) RunStream(ctx context.Context, id string, emit func([]byte) error) (*domain.Workload, error) {
	row, err := m.store.GetWorkload(ctx, id)
	if err != nil {
		return nil, err
	}
	if !durableInference(row.Request) {
		return m.runStream(ctx, id, emit)
	}
	return m.AttachInferenceStream(ctx, id, nil, emit)
}

func (m *Manager) AttachInferenceStream(ctx context.Context, id string, delivered *domain.EdgeDelivered, emit func([]byte) error) (*domain.Workload, error) {
	row, err := m.store.GetWorkload(ctx, id)
	if err != nil {
		return nil, err
	}
	h := m.ensureInferenceHub(row)
	offset, skip := 0, 0
	if delivered != nil {
		skip = len(delivered.Events)
		if skip > 0 {
			h.mu.Lock()
			h.clientDelivered = true
			h.mu.Unlock()
		}
	}
	for {
		h.mu.Lock()
		data := append([]byte(nil), h.data[offset:]...)
		epoch := h.deliveryEpoch
		changed, done, result, runErr := h.changed, h.done, h.row, h.err
		h.mu.Unlock()
		// Replay whole events so reconnects cannot cut a JSON delta in two.
		for {
			end := bytes.Index(data, []byte("\n\n"))
			if end < 0 {
				break
			}
			end += 2
			event := data[:end]
			isData := false
			for _, line := range bytes.Split(event, []byte("\n")) {
				if bytes.HasPrefix(bytes.TrimSpace(line), []byte("data:")) {
					isData = true
					break
				}
			}
			if isData && skip > 0 {
				skip--
			} else {
				h.deliveryMu.Lock()
				h.mu.Lock()
				currentEpoch := h.deliveryEpoch
				h.mu.Unlock()
				if currentEpoch != epoch {
					h.deliveryMu.Unlock()
					offset = 0
					data = nil
					break
				}
				if err := emit(event); err != nil {
					h.deliveryMu.Unlock()
					return nil, err
				}
				h.mu.Lock()
				h.clientDelivered = true
				h.mu.Unlock()
				h.deliveryMu.Unlock()
			}
			offset += end
			data = data[end:]
		}
		if done {
			if len(data) > 0 {
				h.deliveryMu.Lock()
				h.mu.Lock()
				currentEpoch := h.deliveryEpoch
				h.mu.Unlock()
				if currentEpoch != epoch {
					h.deliveryMu.Unlock()
					offset = 0
					continue
				}
				if err := emit(data); err != nil {
					h.deliveryMu.Unlock()
					return nil, err
				}
				h.mu.Lock()
				h.clientDelivered = true
				h.mu.Unlock()
				h.deliveryMu.Unlock()
			}
			return result, runErr
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-changed:
		}
	}
}

// DeliveredToolCalls protects the existing no-partial-tool-prefill rule.
func DeliveredToolCalls(d *domain.EdgeDelivered) bool {
	if d == nil {
		return false
	}
	s := newStreamSession(nil)
	for _, e := range d.Events {
		s.recordForwardedLocked(append([]byte("data: "), e...))
	}
	if s.poolUnsafe {
		return true
	}
	if s.partial != nil {
		for _, c := range s.partial.choices {
			if len(c.ToolCalls) > 0 {
				return true
			}
		}
	}
	return false
}

func DecodeDelivered(b []byte) (*domain.EdgeDelivered, error) {
	var d domain.EdgeDelivered
	if err := json.Unmarshal(b, &d); err != nil {
		return nil, err
	}
	for _, e := range d.Events {
		if !json.Valid(e) {
			return nil, fmt.Errorf("invalid delivered event")
		}
	}
	return &d, nil
}

func inferenceStatuses() map[domain.WorkloadStatus]bool {
	return workloadStatuses(domain.WorkloadQueued, domain.WorkloadWaiting, domain.WorkloadRunning, domain.WorkloadSucceeded, domain.WorkloadRejected, domain.WorkloadFailed, domain.WorkloadCancelled, domain.WorkloadPendingApproval)
}

// SetInferenceClock supplies the clock used for retention and replay expiry.
func (m *Manager) SetInferenceClock(now func() time.Time) {
	m.inference.mu.Lock()
	m.inference.now = now
	m.inference.mu.Unlock()
}
func (m *Manager) inferenceNow() time.Time {
	m.inference.mu.Lock()
	now := m.inference.now
	m.inference.mu.Unlock()
	if now != nil {
		return now()
	}
	return time.Now()
}

func (m *Manager) AcknowledgeInference(ctx context.Context, id string) error {
	m.inference.attached.Delete(id)
	_, err := m.mutateInference(ctx, id, func(w *domain.Workload) error {
		if w.HeldUntil != nil {
			w.HeldUntil = nil
			w.HeldConsumed = true
			w.InferenceRevision++
		}
		return nil
	})
	return err
}

func (m *Manager) mutateInference(ctx context.Context, id string, mutate func(*domain.Workload) error) (*domain.Workload, error) {
	for attempt := 0; attempt < 16; attempt++ {
		w, err := m.store.GetWorkload(ctx, id)
		if err != nil {
			return nil, err
		}
		if w.CancellationOwner != "" {
			return w, store.ErrWorkloadConflict
		}
		revision, inferenceRevision, status := w.Revision, w.InferenceRevision, w.Status
		if err = mutate(w); err != nil {
			return nil, err
		}
		if inferenceRevision == w.InferenceRevision {
			return w, nil
		}
		updated, err := m.store.CompareAndSwapWorkload(ctx, w, revision, status, "")
		if errors.Is(err, store.ErrWorkloadConflict) {
			continue
		}
		if err == nil {
			m.noteClientFinished(updated)
		}
		return updated, err
	}
	return nil, store.ErrWorkloadConflict
}

func responseToolEvent(data []byte) bool {
	var event struct {
		Type string `json:"type"`
		Item struct {
			Type string `json:"type"`
		} `json:"item"`
	}
	if json.Unmarshal(data, &event) != nil {
		return false
	}
	return event.Item.Type == "function_call" || event.Type == "response.function_call_arguments.delta" || event.Type == "response.function_call_arguments.done"
}

func combinedResponseOutput(raw json.RawMessage, partial *streamAggregate) json.RawMessage {
	if partial == nil || len(partial.order) != 1 {
		return append(json.RawMessage(nil), raw...)
	}
	choice := partial.choices[partial.order[0]]
	var response map[string]any
	if json.Unmarshal(raw, &response) != nil {
		return append(json.RawMessage(nil), raw...)
	}
	output, _ := response["output"].([]any)
	var textPart map[string]any
	count := 0
	for _, item := range output {
		message, _ := item.(map[string]any)
		content, _ := message["content"].([]any)
		for _, part := range content {
			value, _ := part.(map[string]any)
			if value["type"] == "output_text" {
				textPart = value
				count++
			}
		}
	}
	if count != 1 {
		return append(json.RawMessage(nil), raw...)
	}
	textPart["text"] = choice.Content.String()
	encoded, err := json.Marshal(response)
	if err != nil {
		return append(json.RawMessage(nil), raw...)
	}
	return encoded
}

func mergeInferenceProjection(dst, current *domain.Workload) {
	dst.InferenceRevision = current.InferenceRevision
	dst.HeldUntil, dst.HeldConsumed, dst.ResumeDelivered = current.HeldUntil, current.HeldConsumed, current.ResumeDelivered
	dst.Request.EdgeRequestID = current.Request.EdgeRequestID
	dst.Request.EdgeRequestIDs = append([]string(nil), current.Request.EdgeRequestIDs...)
}

// compareAndSwapWorkload fences every controller terminal write against drain,
// including delayed backend/lease cleanup and admission failures. Successful
// completion during the HTTP grace period and explicitly owned cancellation
// are still allowed to finish.
func (m *Manager) compareAndSwapWorkload(ctx context.Context, w *domain.Workload, revision uint64, status domain.WorkloadStatus, owner string) (*domain.Workload, error) {
	m.drainMu.RLock()
	defer m.drainMu.RUnlock()
	if m.draining.Load() && w.Request.EdgeRequestID != "" && owner == "" && !isTerminalWorkloadStatus(status) && isTerminalWorkloadStatus(w.Status) && w.Status != domain.WorkloadSucceeded {
		return nil, ErrDraining
	}
	if w.Status == domain.WorkloadCancelled && status != domain.WorkloadCancelled {
		actor := owner
		if actor == "" {
			actor = "controller/backend"
		}
		if strings.TrimSpace(w.Error) == "" {
			w.Error = "cancelled by " + actor + ": backend reported cancellation without a reason"
		}
		payload, _ := json.Marshal(map[string]string{"actor": actor, "reason": w.Error})
		if err := m.store.AppendAuditEvent(ctx, &domain.AuditEvent{ID: "cancelled-" + w.Request.ID, Timestamp: time.Now().UTC(), OwnerID: w.Request.OwnerID, WorkloadID: w.Request.ID, Type: "workload.cancelled", Severity: "warn", Payload: payload}); err != nil {
			m.log.Error("cancellation audit persistence failed", "workload_id", w.Request.ID, "error", err)
			return nil, err
		}
	}
	updated, err := m.store.CompareAndSwapWorkload(ctx, w, revision, status, owner)
	if err == nil {
		m.noteClientFinished(updated)
	}
	return updated, err
}

// The edge owns client lifetime. Losing a manager session (including while
// paused without a reservation) must never become a user cancellation.
func (m *Manager) cancelDisconnectedStream(ctx context.Context, w *domain.Workload) error {
	if w.Request.EdgeRequestID != "" {
		return nil
	}
	return m.CancelWithReason(ctx, w.Request.ID, w.Request.OwnerID, false, "HTTP stream client disconnected")
}

// Save complete data events before returning a pool victim to admission. A
// failed continuation must retain the same prefill, even before reattachment.
func (m *Manager) persistStreamPrefix(ctx context.Context, id string, session *streamSession) error {
	session.mu.Lock()
	transcript := append([]byte(nil), session.transcript...)
	session.mu.Unlock()
	delivered := &domain.EdgeDelivered{}
	for _, event := range bytes.Split(transcript, []byte("\n\n")) {
		for _, line := range bytes.Split(event, []byte("\n")) {
			data, ok := bytes.CutPrefix(line, []byte("data:"))
			data = bytes.TrimSpace(data)
			if ok && json.Valid(data) {
				delivered.Events = append(delivered.Events, append(json.RawMessage(nil), data...))
			}
		}
	}
	if len(delivered.Events) == 0 {
		return nil
	}
	_, err := m.mutateInference(ctx, id, func(w *domain.Workload) error {
		if !durableInference(w.Request) {
			return nil
		}
		w.ResumeDelivered = delivered
		w.InferenceRevision++
		return nil
	})
	return err
}
