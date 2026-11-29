package workloads

import (
	"context"
	"errors"
	"maps"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

const pausedPrincipalBlocker = "paused by operator: this client's queued jobs wait until it is resumed"

var (
	ErrClientPauseUnavailable = errors.New("client pauses are unavailable")
	ErrClientPinnedByConfig   = errors.New("client is pinned in controller.yaml")
)

// SetPausedPrincipals sets the always-paused principals from controller.yaml.
func (m *Manager) SetPausedPrincipals(ids []string) {
	paused := make(map[string]bool, len(ids))
	for _, id := range ids {
		if id = strings.TrimSpace(id); id != "" {
			paused[id] = true
		}
	}
	m.clientPauseMu.Lock()
	m.pausedPrincipals.Store(&paused)
	m.clientPauseMu.Unlock()
	m.signal()
}

func (m *Manager) principalPaused(id string) bool {
	pinned := m.pausedPrincipals.Load()
	if pinned != nil && (*pinned)[id] {
		return true
	}
	pauses := m.clientPauses.Load()
	if pauses == nil {
		return false
	}
	pause, found := (*pauses)[id]
	return found && clientPauseActive(pause, time.Now())
}

func clientPauseActive(pause store.ClientPause, now time.Time) bool {
	return pause.PausedUntil == nil || pause.PausedUntil.After(now)
}

func (m *Manager) queuedClientPaused(w *domain.Workload) bool {
	return w != nil && queuedWorkload(w) && m.principalPaused(w.Request.PrincipalID)
}

func (m *Manager) holdPausedWorkload(ctx context.Context, w *domain.Workload) bool {
	if !m.queuedClientPaused(w) {
		return false
	}
	// Recovery recognizes this blocker on jobs that already started before a
	// controller restart. Preserve that marker until their execution is reconciled.
	if w.Decision.Blocker != restartReconciliationBlocker {
		m.simpleLLMWaiting(ctx, w, pausedPrincipalBlocker, false)
	}
	return true
}

// RefreshClientPauses loads the durable pause snapshot before scheduling begins.
func (m *Manager) RefreshClientPauses(ctx context.Context) error {
	backing, ok := m.store.(store.ClientPauseStore)
	if !ok {
		return ErrClientPauseUnavailable
	}
	m.clientPauseMu.Lock()
	defer m.clientPauseMu.Unlock()
	return m.loadClientPauses(ctx, backing)
}

// loadClientPauses replaces the snapshot under clientPauseMu. Admission checks
// the timestamps as it reads, so expiration needs no database write.
func (m *Manager) loadClientPauses(ctx context.Context, backing store.ClientPauseStore) error {
	rows, err := backing.ListClientPauses(ctx)
	if err != nil {
		return err
	}
	pauses := make(map[string]store.ClientPause, len(rows))
	for _, row := range rows {
		pauses[row.PrincipalID] = row
	}
	m.clientPauses.Store(&pauses)
	m.signal()
	return nil
}

func (m *Manager) PutClientPause(ctx context.Context, pause store.ClientPause, key, requestHash string) error {
	backing, ok := m.store.(store.ClientPauseStore)
	if !ok {
		return ErrClientPauseUnavailable
	}
	m.clientPauseMu.Lock()
	applied, err := backing.PutClientPause(ctx, pause, key, requestHash)
	if err == nil {
		m.refreshChangedClientPause(ctx, backing, pause, applied, false)
	}
	m.clientPauseMu.Unlock()
	if applied && err == nil {
		m.auditActor(context.WithoutCancel(ctx), pause.SetBy, "", "", "client.paused", "info",
			map[string]any{"principal_id": pause.PrincipalID, "paused_until": pause.PausedUntil, "reason": pause.Reason, "idempotency_key": key})
	}
	return err
}

func (m *Manager) ResumeClient(ctx context.Context, principal, actor string) error {
	m.clientPauseMu.Lock()
	pinned := m.pausedPrincipals.Load()
	if pinned != nil && (*pinned)[principal] {
		m.clientPauseMu.Unlock()
		return ErrClientPinnedByConfig
	}
	backing, ok := m.store.(store.ClientPauseStore)
	if !ok {
		m.clientPauseMu.Unlock()
		return ErrClientPauseUnavailable
	}
	err := backing.DeleteClientPause(ctx, principal)
	if err == nil {
		m.refreshChangedClientPause(ctx, backing, store.ClientPause{PrincipalID: principal}, true, true)
	}
	m.clientPauseMu.Unlock()
	if err == nil {
		m.auditActor(context.WithoutCancel(ctx), actor, "", "", "client.resumed", "info", map[string]string{"principal_id": principal})
	}
	return err
}

// Keep the committed local change visible if the subsequent list fails (for
// example when the HTTP request disconnects just after the write commits).
func (m *Manager) refreshChangedClientPause(ctx context.Context, backing store.ClientPauseStore, pause store.ClientPause, applied, deleted bool) {
	if err := m.loadClientPauses(ctx, backing); err != nil {
		m.log.Warn("could not refresh client pauses", "error", err)
		if !applied {
			return
		}
		pauses := make(map[string]store.ClientPause)
		if existing := m.clientPauses.Load(); existing != nil {
			maps.Copy(pauses, *existing)
		}
		if deleted {
			delete(pauses, pause.PrincipalID)
		} else {
			pauses[pause.PrincipalID] = pause
		}
		m.clientPauses.Store(&pauses)
		m.signal()
	}
}
