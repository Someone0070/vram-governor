package store

import (
	"context"
	"sort"
	"time"

	"vram-governor/internal/domain"
)

// WorkloadHistoryRetentionBatchLimit is 100: a 500-row batch took ~20 s on
// production (deleting ~80 KB jsonb bodies), past the pass's 10 s budget
// (2026-11-22); 100 takes ~4 s.
const WorkloadHistoryRetentionBatchLimit = 100

func historyRetentionLimit(limit int) int {
	if limit <= 0 || limit > WorkloadHistoryRetentionBatchLimit {
		return WorkloadHistoryRetentionBatchLimit
	}
	return limit
}

// PruneFinishedWorkloads deletes compact terminal aggregates after diagnostics
// have had their retention window. Cascades remove accelerator lease rows,
// prompt mappings, transformation approvals, notification outbox entries,
// settled/released budget reservations, transition plans, and trace cards.
// Artifacts, audit_events, and incident analysis links use ON DELETE SET NULL
// and are retained. The live-reference predicates protect leases, unsettled
// budget work, held answers, active transition plans, and edge attachments.
func (m *MemoryStore) PruneFinishedWorkloads(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	limit = historyRetentionLimit(limit)
	m.mu.Lock()
	defer m.mu.Unlock()

	type candidate struct {
		id string
		at time.Time
	}
	var candidates []candidate
	for id, row := range m.workloads {
		if row.FinishedAt == nil || !row.FinishedAt.Before(cutoff) || !historyWorkloadTerminal(row.Status) ||
			row.HeldUntil != nil || row.CancellationOwner != "" || row.BudgetCleanupToken != "" || row.BudgetSettlementPending ||
			m.historyWorkloadReferencedLocked(id, row) {
			continue
		}
		candidates = append(candidates, candidate{id: id, at: *row.FinishedAt})
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].at.Equal(candidates[j].at) {
			return candidates[i].id < candidates[j].id
		}
		return candidates[i].at.Before(candidates[j].at)
	})
	n := min(len(candidates), limit)
	for _, item := range candidates[:n] {
		m.deleteFinishedWorkloadHistoryLocked(item.id)
	}
	return n, nil
}

func historyWorkloadTerminal(status domain.WorkloadStatus) bool {
	switch status {
	case domain.WorkloadSucceeded, domain.WorkloadFailed, domain.WorkloadCancelled, domain.WorkloadRejected:
		return true
	default:
		return false
	}
}

func (m *MemoryStore) historyWorkloadReferencedLocked(id string, row *domain.Workload) bool {
	for _, lease := range m.leases {
		if lease != nil && lease.WorkloadID == id {
			return true
		}
	}
	if budget := m.budgets[id]; budget != nil && budget.Status == "reserved" {
		return true
	}
	for _, notice := range m.notifications {
		if notice != nil && notice.WorkloadID == id && notice.DeliveredAt == nil {
			return true
		}
	}
	for _, plan := range m.transitionPlans {
		if plan != nil && (plan.WorkloadID == id || plan.VictimWorkloadID == id) && (plan.Status == "planned" || plan.Status == "executing") {
			return true
		}
	}
	// Edge ids are soft references. Preserve a completed row while another
	// active request with the same principal still depends on that attachment.
	if row.Request.EdgeRequestID != "" || len(row.Request.EdgeRequestIDs) != 0 {
		for otherID, other := range m.workloads {
			if otherID == id || other == nil || (other.Status != domain.WorkloadQueued && other.Status != domain.WorkloadWaiting && other.Status != domain.WorkloadPendingApproval && other.Status != domain.WorkloadRunning) {
				continue
			}
			if other.Request.PrincipalID != row.Request.PrincipalID {
				continue
			}
			if row.Request.EdgeRequestID != "" && (other.Request.EdgeRequestID == row.Request.EdgeRequestID || containsString(other.Request.EdgeRequestIDs, row.Request.EdgeRequestID)) {
				return true
			}
			for _, edgeID := range row.Request.EdgeRequestIDs {
				if other.Request.EdgeRequestID == edgeID || containsString(other.Request.EdgeRequestIDs, edgeID) {
					return true
				}
			}
		}
	}
	return false
}

func containsString(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

func (m *MemoryStore) deleteFinishedWorkloadHistoryLocked(id string) {
	if row := m.workloads[id]; row != nil {
		cursor := workloadCursor(row)
		m.reporting.terminal = replaceReportCursor(m.reporting.terminal, cursor, nil)
		delete(m.reporting.active, id)
		for _, card := range m.reporting.cardsByWorkload[id] {
			m.reporting.cards[card] = replaceReportCursor(m.reporting.cards[card], cursor, nil)
		}
		delete(m.reporting.cardsByWorkload, id)
	}
	delete(m.workloads, id)
	for key, workloadID := range m.idempotency {
		if workloadID == id {
			delete(m.idempotency, key)
		}
	}
	for acceleratorID, lease := range m.leases {
		if lease != nil && lease.WorkloadID == id {
			delete(m.leases, acceleratorID)
		}
	}
	for promptID, mapping := range m.promptMappings {
		if mapping != nil && mapping.WorkloadID == id {
			delete(m.promptMappings, promptID)
		}
	}
	delete(m.budgets, id)
	delete(m.traceFacts, id)
	delete(m.transformApprovals, id)
	for planID, plan := range m.transitionPlans {
		if plan == nil {
			continue
		}
		if plan.WorkloadID == id {
			delete(m.transitionPlans, planID)
		} else if plan.VictimWorkloadID == id {
			plan.VictimWorkloadID = ""
		}
	}
	for key, notice := range m.notifications {
		if notice != nil && notice.WorkloadID == id {
			delete(m.notifications, key)
			delete(m.notificationKeys, notice.IdempotencyKey)
		}
	}
	for _, event := range m.auditEvents {
		if event != nil && event.WorkloadID == id {
			event.WorkloadID = ""
		}
	}
	for _, incident := range m.incidents {
		if incident != nil && incident.AnalysisWorkloadID == id {
			incident.AnalysisWorkloadID = ""
		}
	}
}

func (p *PostgresWorkloadStore) PruneFinishedWorkloads(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	limit = historyRetentionLimit(limit)
	result, err := p.db.ExecContext(ctx, pruneFinishedWorkloadsSQL, cutoff.UTC(), limit)
	if err != nil {
		return 0, err
	}
	count, err := result.RowsAffected()
	return int(count), err
}

func (m *MemoryStore) PrunePlannerActions(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	limit = historyRetentionLimit(limit)
	m.mu.Lock()
	defer m.mu.Unlock()
	type candidate struct {
		id string
		at time.Time
	}
	var candidates []candidate
	for id, action := range m.plannerActions {
		if action.FinishedAt != nil && action.FinishedAt.Before(cutoff) {
			candidates = append(candidates, candidate{id: id, at: *action.FinishedAt})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].at.Equal(candidates[j].at) {
			return candidates[i].id < candidates[j].id
		}
		return candidates[i].at.Before(candidates[j].at)
	})
	n := min(len(candidates), limit)
	for _, item := range candidates[:n] {
		delete(m.plannerActions, item.id)
	}
	return n, nil
}

func (p *PostgresWorkloadStore) PrunePlannerActions(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	limit = historyRetentionLimit(limit)
	result, err := p.db.ExecContext(ctx, prunePlannerActionsSQL, cutoff.UTC(), limit)
	if err != nil {
		return 0, err
	}
	count, err := result.RowsAffected()
	return int(count), err
}

const prunePlannerActionsSQL = `DELETE FROM planner_actions a USING (
	SELECT id FROM planner_actions WHERE finished_at < $1
	ORDER BY finished_at,id LIMIT $2 FOR UPDATE SKIP LOCKED
) candidates WHERE a.id=candidates.id`

// oldest walks workloads_finished_trace_idx (finished_at, id) and stops after a
// few batches' worth of ids, before any jsonb body is read: filtering first made
// one 500-row batch read and sort all 35k expired bodies (>120 s, 2026-11-22).
// The live-edge-reference check joins two id lists, each read once: checking
// every live body per old job took 96 s with 1,192 queued jobs, so the 10 s
// pass failed ~9k times a day from 2026-11-26 and the table grew to 16 GB
// (2026-11-29; now 0.4 s for the same 100 rows).
const pruneFinishedWorkloadsSQL = `WITH oldest AS MATERIALIZED (
		SELECT id FROM workloads
		WHERE finished_at < $1 AND status IN ('succeeded','failed','cancelled','rejected')
		ORDER BY finished_at, id
		LIMIT $2 * 4
	), active_edges AS MATERIALIZED (
		-- every edge request id a live job carries, read once per pass: the
		-- per-candidate scan of live bodies timed out with 1,191 queued jobs
		-- (retention failed ~9k times a day from 2026-11-26)
		SELECT active.body->'request'->>'principal_id' AS principal_id, edge.id AS edge_id
		FROM workloads active
		CROSS JOIN LATERAL (
			SELECT active.body->'request'->>'edge_request_id'
			UNION ALL
			SELECT jsonb_array_elements_text(CASE WHEN jsonb_typeof(active.body->'request'->'edge_request_ids')='array' THEN active.body->'request'->'edge_request_ids' ELSE '[]'::jsonb END)
		) edge(id)
		WHERE active.status IN ('queued','waiting','pending_approval','running') AND edge.id IS NOT NULL
	), old_edges AS MATERIALIZED (
		-- the same ids of the oldest finished jobs, also read once
		SELECT o.id, w.body->'request'->>'principal_id' AS principal_id, edge.id AS edge_id
		FROM oldest o JOIN workloads w ON w.id = o.id
		CROSS JOIN LATERAL (
			SELECT w.body->'request'->>'edge_request_id'
			UNION ALL
			SELECT jsonb_array_elements_text(CASE WHEN jsonb_typeof(w.body->'request'->'edge_request_ids')='array' THEN w.body->'request'->'edge_request_ids' ELSE '[]'::jsonb END)
		) edge(id)
		WHERE edge.id IS NOT NULL
	), still_referenced AS MATERIALIZED (
		-- a finished job whose edge request a live job still carries (same
		-- principal) is kept: one hash join of two small id lists, not a
		-- body read per (old, live) pair (461k pairs, 21 s, 2026-11-29)
		SELECT DISTINCT oe.id FROM old_edges oe
		JOIN active_edges ae ON ae.principal_id = oe.principal_id AND ae.edge_id = oe.edge_id
	), candidates AS MATERIALIZED (
		SELECT w.id FROM workloads w JOIN oldest o ON o.id = w.id
		WHERE w.status IN ('succeeded','failed','cancelled','rejected')
		  AND w.finished_at < $1
		  AND w.body->>'held_until' IS NULL
		  AND COALESCE(w.body->>'cancellation_owner','')=''
		  AND COALESCE(w.body->>'budget_cleanup_token','')=''
		  AND COALESCE(w.body->>'budget_settlement_pending','false') <> 'true'
		  AND NOT EXISTS (SELECT 1 FROM accelerator_leases l WHERE l.workload_id=w.id)
		  AND NOT EXISTS (SELECT 1 FROM budget_reservations b WHERE b.workload_id=w.id AND b.status='reserved')
		  AND NOT EXISTS (SELECT 1 FROM notification_outbox n WHERE n.workload_id=w.id AND n.delivered_at IS NULL)
		  AND NOT EXISTS (SELECT 1 FROM workload_transition_plans tp WHERE tp.workload_id=w.id AND tp.status IN ('planned','executing'))
		  AND NOT EXISTS (SELECT 1 FROM workload_transition_plans tp WHERE tp.victim_workload_id=w.id AND tp.status IN ('planned','executing'))
		  AND NOT EXISTS (SELECT 1 FROM still_referenced r WHERE r.id = w.id)
		ORDER BY w.finished_at,w.id
		LIMIT $2
		FOR UPDATE OF w SKIP LOCKED
	) DELETE FROM workloads w USING candidates c WHERE w.id=c.id
	  AND w.status IN ('succeeded','failed','cancelled','rejected')`
