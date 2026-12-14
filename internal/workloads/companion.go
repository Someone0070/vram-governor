package workloads

import (
	"context"
	"fmt"
	"sync"
	"time"

	"vram-governor/internal/domain"
)

// Companion accelerators let one target use several GPUs: a llama.cpp
// router that splits models across both cards of a node (CT200: RTX 4070
// SUPER + RX 6900 XT) next to one router per card. The split target owns its
// primary accelerator through the ordinary target lease and additionally
// holds a lease on each companion while it has work, so a per-card target on
// a companion GPU cannot start beside it (its own lease acquisition finds the
// GPU taken), and vice versa. Reclaim treats any shared GPU as the same
// accelerator, so loading on one evicts the other's resident models.

// targetAccelerators lists every GPU a target uses, primary first.
func targetAccelerators(target Target) []string {
	if target.AcceleratorID == "" {
		return nil
	}
	out := []string{target.AcceleratorID}
	for _, id := range target.CompanionAcceleratorIDs {
		if id != "" && id != target.AcceleratorID {
			out = append(out, id)
		}
	}
	return out
}

// targetsShareAccelerator reports whether two targets use any GPU in common.
func targetsShareAccelerator(a, b Target) bool {
	for _, left := range targetAccelerators(a) {
		for _, right := range targetAccelerators(b) {
			if left == right {
				return true
			}
		}
	}
	return false
}

type companionHold struct {
	leases     []*domain.AcceleratorLease
	lastNeeded time.Time
	releasing  bool
}

type companionLeases struct {
	mu      sync.Mutex
	claims  map[string]int
	holds   map[string]*companionHold
	started sync.Once
}

// companionGrace bounds cleanup of abandoned companion claims. Normal release
// drops idle companions immediately; claims protect admission until its
// reservation is published.
var companionGrace = 5 * time.Second

func companionOwner(targetID string) string { return "companion:" + targetID }

// holdCompanionLeases makes sure target holds a lease on each companion GPU.
// It returns a non-empty reason when a companion is in use by another target.
func (m *Manager) holdCompanionLeases(ctx context.Context, target Target) (string, error) {
	if len(target.CompanionAcceleratorIDs) == 0 {
		return "", nil
	}
	m.companions.started.Do(func() { go m.keepCompanionLeases() })
	m.companions.mu.Lock()
	defer m.companions.mu.Unlock()
	if m.companions.holds == nil {
		m.companions.holds = make(map[string]*companionHold)
	}
	if hold := m.companions.holds[target.ID]; hold != nil {
		if hold.releasing {
			return "companion accelerator release requires reconciliation", nil
		}
		hold.lastNeeded = time.Now()
		return "", nil
	}
	var acquired []*domain.AcceleratorLease
	release := func() {
		for _, lease := range acquired {
			_ = m.store.ReleaseAcceleratorLease(context.WithoutCancel(ctx), lease.AcceleratorID, lease.WorkloadID, lease.FencingToken)
		}
	}
	for _, id := range targetAccelerators(target)[1:] {
		lease, ok, err := m.store.AcquireAcceleratorLease(ctx, id, companionOwner(target.ID), m.leaseTTL)
		if err != nil {
			release()
			return "", err
		}
		if !ok {
			release()
			holder := ""
			if lease != nil {
				holder = lease.WorkloadID
			}
			return fmt.Sprintf("companion accelerator %s is in use by %s", id, holder), nil
		}
		acquired = append(acquired, lease)
	}
	m.companions.holds[target.ID] = &companionHold{leases: acquired, lastNeeded: time.Now()}
	return "", nil
}

// keepCompanionLeases renews companion leases while their target has work.
// The grace period covers abandoned claims; normal completion releases them
// directly. A controller crash leaves leases that simply expire.
func (m *Manager) keepCompanionLeases() {
	interval := m.leaseTTL / 3
	if interval <= 0 || interval > 5*time.Second {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		ctx := m.lifecycleContext()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		m.companions.mu.Lock()
		for targetID, hold := range m.companions.holds {
			if m.targetActiveCount(targetID) > 0 || m.companions.claims[targetID] > 0 {
				hold.lastNeeded = time.Now()
			}
			if hold.releasing || time.Since(hold.lastNeeded) > companionGrace {
				m.releaseCompanionHoldLocked(ctx, targetID, hold)
				continue
			}
			for _, lease := range hold.leases {
				if err := m.store.RenewAcceleratorLease(ctx, lease.AcceleratorID, lease.WorkloadID, lease.FencingToken, m.leaseTTL); err != nil {
					m.log.Warn("companion accelerator lease renewal failed", "target_id", targetID, "accelerator_id", lease.AcceleratorID, "error", err)
				}
			}
		}
		m.companions.mu.Unlock()
	}
}

// dropIdleCompanionHold releases target's companion leases at once when it
// has no work. A failed admission attempt (reclaim refused, own lease busy)
// must not keep them: renewing the hold on every retry deadlocked the
// per-card targets on those GPUs - the 27B's 4070 + 6900 XT route held the
// 6900 XT while the Qwen2.5 14B resident there, protected by its own queued
// jobs, could neither be evicted nor run them, and nothing ran at all.
func (m *Manager) dropIdleCompanionHold(ctx context.Context, targetID string) {
	if ctx == nil {
		ctx = m.lifecycleContext()
	}
	m.companions.mu.Lock()
	hold := m.companions.holds[targetID]
	if hold == nil || m.targetActiveCount(targetID) > 0 || m.companions.claims[targetID] > 0 {
		m.companions.mu.Unlock()
		return
	}
	defer m.companions.mu.Unlock()
	m.releaseCompanionHoldLocked(ctx, targetID, hold)
}

func (m *Manager) releaseCompanionHoldLocked(ctx context.Context, targetID string, hold *companionHold) {
	hold.releasing = true
	remaining := hold.leases[:0]
	for _, lease := range hold.leases {
		if err := m.store.ReleaseAcceleratorLease(context.WithoutCancel(ctx), lease.AcceleratorID, lease.WorkloadID, lease.FencingToken); err != nil {
			remaining = append(remaining, lease)
		}
	}
	hold.leases = remaining
	if len(remaining) == 0 {
		delete(m.companions.holds, targetID)
	}
}

// beginCompanionClaim protects the interval before a reservation is published.
// A finalizer may release idle companions only after every claim has finished.
func (m *Manager) beginCompanionClaim(ctx context.Context, targetID string) func() {
	m.companions.mu.Lock()
	if m.companions.claims == nil {
		m.companions.claims = make(map[string]int)
	}
	m.companions.claims[targetID]++
	m.companions.mu.Unlock()
	return func() {
		m.companions.mu.Lock()
		m.companions.claims[targetID]--
		if m.companions.claims[targetID] == 0 {
			delete(m.companions.claims, targetID)
		}
		m.companions.mu.Unlock()
		m.dropIdleCompanionHold(ctx, targetID)
	}
}
