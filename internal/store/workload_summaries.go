package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/domain"
)

// WorkloadSummaryFilter applies selection before decoding. FinishedLimit selects
// a history page plus active work on the first page only. Before is exclusive.
type WorkloadSummaryFilter struct {
	AcceleratorIDs  []string
	OwnerID         string
	OwnerScoped     bool // an empty owner is still an exact match when scoped
	Plane           domain.Plane
	Adapter         string
	TargetID        string
	BatchID         string
	Statuses        []domain.WorkloadStatus
	Retention       bool
	CreatorResponse bool // retain only workflow echo and continuation reference
	FinishedLimit   int
	Limit           int
	Before          *WorkloadCursor
	// IDs selects exactly these workloads (primary key), e.g. a client's
	// newest finished jobs the overview window dropped.
	IDs []string
}
type WorkloadCursor struct {
	CreatedAt time.Time
	ID        string
}

const terminalSQL = "status IN ('succeeded','failed','cancelled','rejected')"
const retentionSQL = "(body->>'held_until' IS NOT NULL OR (status IN ('queued','waiting','running') AND COALESCE(body->'request'->>'edge_request_id','') <> ''))"
const summarySQL = "body #- '{request,payload}' #- '{request,transformation_parameters}' #- '{inline_output}' #- '{stream_output}' #- '{resume_delivered}' #- '{plan,material}' #- '{execution,opaque}'"

func projectCreatorResponse(w, out *domain.Workload) {
	var payload, output map[string]json.RawMessage
	_ = json.Unmarshal(w.Request.Payload, &payload)
	_ = json.Unmarshal(w.InlineOutput, &output)
	out.Request.Payload, _ = json.Marshal(map[string]json.RawMessage{"workflow": payload["workflow"]})
	out.InlineOutput, _ = json.Marshal(map[string]json.RawMessage{"continuation_ref": output["continuation_ref"]})
}
func workloadSummary(w *domain.Workload, creator bool) *domain.Workload {
	out := *w
	out.Request.Payload = nil
	out.Request.TransformationParameters = nil
	out.InlineOutput, out.StreamOutput, out.ResumeDelivered = nil, nil, nil
	if w.Plan != nil {
		plan := *w.Plan
		plan.Material = nil
		out.Plan = &plan
	}
	if w.Execution != nil {
		execution := *w.Execution
		execution.Opaque = nil
		out.Execution = &execution
	}
	if creator {
		projectCreatorResponse(w, &out)
	}
	return cloneWorkload(&out)
}
func summaryTerminal(s domain.WorkloadStatus) bool {
	return s == domain.WorkloadSucceeded || s == domain.WorkloadFailed || s == domain.WorkloadCancelled || s == domain.WorkloadRejected
}
func summaryMatches(w *domain.Workload, f WorkloadSummaryFilter) bool {
	if (f.OwnerScoped || f.OwnerID != "") && w.Request.OwnerID != f.OwnerID || f.Plane != "" && w.Request.Plane != f.Plane || f.Adapter != "" && w.Request.Adapter != f.Adapter || f.TargetID != "" && w.Request.PinnedTargetID != f.TargetID || f.BatchID != "" && w.Request.BatchID != f.BatchID {
		return false
	}
	if len(f.IDs) > 0 && !containsSummaryID(f.IDs, w.Request.ID) {
		return false
	}
	if len(f.AcceleratorIDs) > 0 {
		found := false
		for _, id := range f.AcceleratorIDs {
			found = found || w.Decision.AcceleratorID == id || w.Plan != nil && w.Plan.AcceleratorID == id
		}
		if !found {
			return false
		}
	}
	if len(f.Statuses) > 0 {
		found := false
		for _, s := range f.Statuses {
			found = found || w.Status == s
		}
		if !found {
			return false
		}
	}
	if f.Retention && !(w.HeldUntil != nil || w.Request.EdgeRequestID != "" && (w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting || w.Status == domain.WorkloadRunning)) {
		return false
	}
	if f.Before != nil && !(w.CreatedAt.Before(f.Before.CreatedAt) || w.CreatedAt.Equal(f.Before.CreatedAt) && w.Request.ID < f.Before.ID) {
		return false
	}
	if f.FinishedLimit > 0 && f.Before != nil && !summaryTerminal(w.Status) {
		return false
	}
	return true
}
func (m *MemoryStore) QueryWorkloadSummaries(ctx context.Context, f WorkloadSummaryFilter) ([]*domain.Workload, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var selected []*domain.Workload
	for _, w := range m.workloads {
		if summaryMatches(w, f) {
			selected = append(selected, w)
		}
	}
	sort.Slice(selected, func(i, j int) bool {
		if selected[i].CreatedAt.Equal(selected[j].CreatedAt) {
			return selected[i].Request.ID > selected[j].Request.ID
		}
		return selected[i].CreatedAt.After(selected[j].CreatedAt)
	})
	out := make([]*domain.Workload, 0)
	finished := 0
	for _, w := range selected {
		if f.FinishedLimit > 0 && summaryTerminal(w.Status) {
			if finished >= f.FinishedLimit {
				continue
			}
			finished++
		}
		if f.Limit > 0 && len(out) >= f.Limit {
			break
		}
		out = append(out, workloadSummary(w, f.CreatorResponse))
	}
	return out, nil
}
func workloadSummaryQuery(f WorkloadSummaryFilter) (string, []any) {
	var args []any
	predicates := []string{"true"}
	add := func(expr string, v any) {
		args = append(args, v)
		predicates = append(predicates, fmt.Sprintf(expr, len(args)))
	}
	if f.OwnerScoped || f.OwnerID != "" {
		add("owner_id=$%d", f.OwnerID)
	}
	if f.Plane != "" {
		add("body->'request'->>'plane'=$%d", string(f.Plane))
	}
	if f.Adapter != "" {
		add("body->'request'->>'adapter'=$%d", f.Adapter)
	}
	if f.TargetID != "" {
		add("body->'request'->>'pinned_target_id'=$%d", f.TargetID)
	}
	if f.BatchID != "" {
		add("body->'request'->>'batch_id'=$%d", f.BatchID)
	}
	if len(f.Statuses) > 0 {
		// Keep partial active indexes usable even if PostgreSQL chooses a generic
		// prepared plan, where parameter values cannot prove an index predicate.
		active, queueOnly := true, true
		for _, status := range f.Statuses {
			switch status {
			case domain.WorkloadQueued, domain.WorkloadWaiting, domain.WorkloadRunning:
			case domain.WorkloadPendingApproval:
				queueOnly = false
			default:
				active = false
			}
		}
		if active {
			if queueOnly {
				predicates = append(predicates, "status IN ('queued','waiting','running')")
			} else {
				predicates = append(predicates, "status IN ('queued','waiting','running','pending_approval')")
			}
		}
		var statuses []string
		for _, s := range f.Statuses {
			args = append(args, string(s))
			statuses = append(statuses, fmt.Sprintf("$%d", len(args)))
		}
		predicates = append(predicates, "status IN ("+strings.Join(statuses, ",")+")")
	}
	if len(f.IDs) > 0 {
		var ids []string
		for _, id := range f.IDs {
			args = append(args, id)
			ids = append(ids, fmt.Sprintf("$%d", len(args)))
		}
		predicates = append(predicates, "id IN ("+strings.Join(ids, ",")+")")
	}
	if len(f.AcceleratorIDs) > 0 {
		var ids []string
		for _, id := range f.AcceleratorIDs {
			args = append(args, id)
			ids = append(ids, fmt.Sprintf("$%d", len(args)))
		}
		values := strings.Join(ids, ",")
		predicates = append(predicates, "(body->'plan'->>'accelerator_id' IN ("+values+") OR body->'decision'->>'accelerator_id' IN ("+values+"))")
	}
	if f.Retention {
		predicates = append(predicates, retentionSQL)
	}
	if f.Before != nil {
		args = append(args, f.Before.CreatedAt, f.Before.ID)
		predicates = append(predicates, fmt.Sprintf("(created_at,id)<($%d,$%d)", len(args)-1, len(args)))
	}
	column := summarySQL
	if f.CreatorResponse {
		column = "(" + column + ") || jsonb_build_object('request', ((body->'request') - 'payload' - 'transformation_parameters') || jsonb_build_object('payload', jsonb_build_object('workflow',body->'request'->'payload'->'workflow')), 'inline_output', jsonb_build_object('continuation_ref',body->'inline_output'->'continuation_ref'))"
	}
	base := "SELECT " + column + " AS summary,created_at,id FROM workloads WHERE " + strings.Join(predicates, " AND ")
	query := base
	if f.FinishedLimit > 0 {
		args = append(args, f.FinishedLimit)
		finished := base + " AND " + terminalSQL + fmt.Sprintf(" ORDER BY created_at DESC,id DESC LIMIT $%d", len(args))
		if f.Before == nil {
			query = "(" + base + " AND NOT (" + terminalSQL + ")) UNION ALL (" + finished + ")"
		} else {
			query = finished
		}
	}
	query = "SELECT summary FROM (" + query + ") AS selected ORDER BY created_at DESC,id DESC"
	if f.Limit > 0 {
		args = append(args, f.Limit)
		query += fmt.Sprintf(" LIMIT $%d", len(args))
	}
	return query, args
}
func (p *PostgresWorkloadStore) QueryWorkloadSummaries(ctx context.Context, f WorkloadSummaryFilter) ([]*domain.Workload, error) {
	q, args := workloadSummaryQuery(f)
	return p.listFilteredWorkloads(ctx, q, args...)
}

func containsSummaryID(ids []string, id string) bool {
	for _, candidate := range ids {
		if candidate == id {
			return true
		}
	}
	return false
}
