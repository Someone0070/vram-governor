package workloads

import (
	"context"
	"sort"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type Client struct {
	PrincipalID    string             `json:"principal_id"`
	OwnerID        string             `json:"owner_id"`
	Paused         bool               `json:"paused"`
	PausedUntil    *time.Time         `json:"paused_until"`
	PausedBy       string             `json:"paused_by"`
	PausedReason   string             `json:"paused_reason"`
	PinnedByConfig bool               `json:"pinned_by_config"`
	Queued         int                `json:"queued"`
	Running        int                `json:"running"`
	ByModel        []ClientModelCount `json:"by_model"`
	OldestQueuedAt *time.Time         `json:"oldest_queued_at"`
	LastSeenAt     *time.Time         `json:"last_seen_at"`
}

type ClientModelCount struct {
	Model   string `json:"model"`
	Queued  int    `json:"queued"`
	Running int    `json:"running"`
}

// ListClients uses one active workload listing and the in-memory record of
// clients seen in the last 24 h. When requested, an otherwise unseen principal gets an entry
// so a pause PUT can return its current state even after an idempotent replay.
func (m *Manager) ListClients(ctx context.Context, requested string) ([]Client, error) {
	active, fresh := m.activeClientJobs()
	if !fresh {
		rows, err := m.store.ListControllerWorkloads(ctx)
		if err != nil {
			return nil, err
		}
		m.noteClientsSeen(rows, true)
		active, _ = m.activeClientJobs()
	}
	recent := m.recentClients(time.Now().Add(-clientSeenWindow))

	type clientStats struct {
		Client
		models map[string]ClientModelCount
	}
	stats := make(map[string]*clientStats)
	get := func(id string) *clientStats {
		c := stats[id]
		if c == nil {
			c = &clientStats{Client: Client{PrincipalID: id, ByModel: []ClientModelCount{}}}
			stats[id] = c
		}
		return c
	}
	recordSeen := func(c *clientStats, owner string, at time.Time) {
		if c.LastSeenAt == nil || at.After(*c.LastSeenAt) || at.Equal(*c.LastSeenAt) && owner > c.OwnerID {
			seen := at.UTC()
			c.LastSeenAt = &seen
			c.OwnerID = owner
		}
	}
	if requested != "" {
		get(requested)
	}
	for _, r := range recent {
		if requested == "" || r.PrincipalID == requested {
			recordSeen(get(r.PrincipalID), r.OwnerID, r.CreatedAt)
		}
	}
	for _, w := range active {
		id := w.principal
		if requested != "" && id != requested {
			continue
		}
		c := get(id)
		recordSeen(c, w.owner, w.createdAt)
		model := w.model
		if c.models == nil {
			c.models = make(map[string]ClientModelCount)
		}
		count := c.models[model]
		count.Model = model
		if w.running {
			c.Running++
			count.Running++
		} else {
			c.Queued++
			count.Queued++
			if c.OldestQueuedAt == nil || w.createdAt.Before(*c.OldestQueuedAt) {
				oldest := w.createdAt.UTC()
				c.OldestQueuedAt = &oldest
			}
		}
		c.models[model] = count
	}
	m.clientPauseMu.RLock()
	pauses, pinned := m.clientPauses.Load(), m.pausedPrincipals.Load()
	m.clientPauseMu.RUnlock()
	now := time.Now()
	if pauses != nil {
		for id, pause := range *pauses {
			if (requested == "" || id == requested) && clientPauseActive(pause, now) {
				c := get(id)
				c.Paused, c.PausedBy, c.PausedReason = true, pause.SetBy, pause.Reason
				if pause.PausedUntil != nil {
					until := pause.PausedUntil.UTC()
					c.PausedUntil = &until
				}
			}
		}
	}
	if pinned != nil {
		for id := range *pinned {
			if requested == "" || id == requested {
				c := get(id)
				c.Paused, c.PinnedByConfig, c.PausedUntil = true, true, nil
			}
		}
	}
	out := make([]Client, 0, len(stats))
	for _, c := range stats {
		for _, count := range c.models {
			c.ByModel = append(c.ByModel, count)
		}
		sort.Slice(c.ByModel, func(i, j int) bool { return c.ByModel[i].Model < c.ByModel[j].Model })
		out = append(out, c.Client)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PrincipalID < out[j].PrincipalID })
	return out, nil
}

// clientSeenWindow: a client with only finished jobs stays listed this long.
const clientSeenWindow = 24 * time.Hour

type clientSeen struct {
	PrincipalID string
	OwnerID     string
	CreatedAt   time.Time
	noted       time.Time
}

// noteClientsSeen records each active client's newest job, at most every 10 s
// from the scheduling pass. Last seen lives in memory: reading principal_id
// out of 24 h of workload bodies (24k rows, 3.7 GB) took ~1.3M buffers per
// console refresh (2026-11-29). After a restart, a client with only finished
// jobs reappears when it next sends work.
func (m *Manager) noteClientsSeen(rows []*domain.Workload, force bool) {
	now := time.Now()
	m.clientSeenMu.Lock()
	defer m.clientSeenMu.Unlock()
	if !force && now.Sub(m.clientSeenAt) < 10*time.Second {
		return
	}
	m.clientSeenAt = now
	if m.clientSeen == nil {
		m.clientSeen = make(map[string]clientSeen)
	}
	active := make([]clientJob, 0, len(rows))
	for _, w := range rows {
		if w == nil || w.Request.PrincipalID == "" {
			continue
		}
		switch w.Status {
		case domain.WorkloadQueued, domain.WorkloadWaiting, domain.WorkloadRunning:
			model := workloadModel(w)
			if model == "" {
				model = w.Request.Adapter
			}
			active = append(active, clientJob{principal: w.Request.PrincipalID, owner: w.Request.OwnerID, model: model, running: w.Status == domain.WorkloadRunning, createdAt: w.CreatedAt})
		}
		id := w.Request.PrincipalID
		prev, ok := m.clientSeen[id]
		if !ok || w.CreatedAt.After(prev.CreatedAt) {
			m.clientSeen[id] = clientSeen{PrincipalID: id, OwnerID: w.Request.OwnerID, CreatedAt: w.CreatedAt, noted: now}
		} else {
			prev.noted = now
			m.clientSeen[id] = prev
		}
	}
	m.clientJobs, m.clientJobsAt = active, now
	for id, seen := range m.clientSeen {
		if now.Sub(seen.noted) > clientSeenWindow {
			delete(m.clientSeen, id)
		}
	}
}

func (m *Manager) recentClients(since time.Time) []clientSeen {
	m.clientSeenMu.Lock()
	defer m.clientSeenMu.Unlock()
	out := make([]clientSeen, 0, len(m.clientSeen))
	for _, seen := range m.clientSeen {
		if seen.noted.After(since) {
			out = append(out, seen)
		}
	}
	return out
}

// clientJob is a copy of one active job's client fields from the last
// scheduling pass, so a console refresh needs no database read and never
// touches rows the scheduler is mutating.
type clientJob struct {
	principal, owner, model string
	running                 bool
	createdAt               time.Time
}

// activeClientJobs returns the last pass's active jobs and whether they are
// recent enough (20 s) to show.
func (m *Manager) activeClientJobs() ([]clientJob, bool) {
	m.clientSeenMu.Lock()
	defer m.clientSeenMu.Unlock()
	return m.clientJobs, !m.clientJobsAt.IsZero() && time.Since(m.clientJobsAt) < 20*time.Second
}

// clientFinishedKeep: each client's newest finished jobs the console keeps
// listing, whatever other clients finish meanwhile.
const clientFinishedKeep = 30

type clientFinishedJob struct {
	id string
	at time.Time
}

// noteClientFinished records a job that just reached a terminal status. The
// overview lists the newest 150 finished jobs overall: a bulk client finishing
// a job every few seconds pushed another client's results off the console
// within minutes ("jobs go but then vanish", 2026-11-29).
func (m *Manager) noteClientFinished(w *domain.Workload) {
	if w == nil || w.Request.PrincipalID == "" || !isTerminalWorkloadStatus(w.Status) {
		return
	}
	m.clientSeenMu.Lock()
	defer m.clientSeenMu.Unlock()
	if m.clientFinished == nil {
		m.clientFinished = make(map[string][]clientFinishedJob)
	}
	jobs := m.clientFinished[w.Request.PrincipalID]
	for _, job := range jobs {
		if job.id == w.Request.ID {
			return
		}
	}
	jobs = append(jobs, clientFinishedJob{id: w.Request.ID, at: time.Now()})
	if len(jobs) > clientFinishedKeep {
		jobs = append([]clientFinishedJob(nil), jobs[len(jobs)-clientFinishedKeep:]...)
	}
	m.clientFinished[w.Request.PrincipalID] = jobs
}

// RecentFinishedByClient returns the newest finished job ids of every client
// (up to 30 each, last 24 h).
func (m *Manager) RecentFinishedByClient() []string {
	m.clientSeenMu.Lock()
	defer m.clientSeenMu.Unlock()
	cutoff := time.Now().Add(-clientSeenWindow)
	var ids []string
	for principal, jobs := range m.clientFinished {
		kept := jobs[:0]
		for _, job := range jobs {
			if job.at.After(cutoff) {
				kept = append(kept, job)
				ids = append(ids, job.id)
			}
		}
		if len(kept) == 0 {
			delete(m.clientFinished, principal)
		} else {
			m.clientFinished[principal] = kept
		}
	}
	return ids
}

// ListRecentSummariesPerClient is ListRecentSummaries(finished) plus each
// client's newest finished jobs that fell outside that window.
func (m *Manager) ListRecentSummariesPerClient(ctx context.Context, finished int) ([]*domain.Workload, error) {
	rows, err := m.ListRecentSummaries(ctx, finished)
	if err != nil {
		return rows, err
	}
	listed := make(map[string]bool, len(rows))
	for _, w := range rows {
		listed[w.Request.ID] = true
	}
	var missing []string
	for _, id := range m.RecentFinishedByClient() {
		if !listed[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return rows, nil
	}
	extra, err := m.store.QueryWorkloadSummaries(ctx, store.WorkloadSummaryFilter{IDs: missing})
	if err != nil {
		return rows, nil // the main list still stands
	}
	return append(rows, extra...), nil
}
