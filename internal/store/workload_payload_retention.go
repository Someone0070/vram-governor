package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"vram-governor/internal/domain"
)

const WorkloadPayloadRetentionBatchLimit = 500

type PayloadRetentionResult struct {
	Workloads        int `json:"workloads"`
	PlannerDecisions int `json:"planner_decisions"`
}

// WorkloadPayloadRetentionStore keeps this maintenance surface separate from
// request-path workload writes.
type WorkloadPayloadRetentionStore interface {
	PruneWorkloadPayloads(context.Context, time.Time, int, int) (int, error)
	PrunePlannerDecisions(context.Context, time.Time, int) (int, error)
}

// WorkloadHistoryRetentionStore removes expired terminal aggregates in small
// batches. The controller supplies the policy cutoff; stores enforce the
// terminal and live-reference guards again at deletion time.
type WorkloadHistoryRetentionStore interface {
	PruneFinishedWorkloads(context.Context, time.Time, int) (int, error)
	PrunePlannerActions(context.Context, time.Time, int) (int, error)
	PrunePlannerDecisions(context.Context, time.Time, int) (int, error)
	PruneControllerHistory(context.Context, time.Time, int) (ControllerRetentionResult, error)
}

func payloadRetentionLimit(limit int) int {
	if limit <= 0 || limit > WorkloadPayloadRetentionBatchLimit {
		return WorkloadPayloadRetentionBatchLimit
	}
	return limit
}

func truncateWorkloadError(message string) string {
	if len(message) <= 1024 {
		return message
	}
	message = string([]rune(message)[:min(len([]rune(message)), 1024)])
	for len(message) > 1024 {
		_, size := utf8.DecodeLastRuneInString(message)
		message = message[:len(message)-size]
	}
	return message
}

func stripWorkloadPayload(row *domain.Workload, at time.Time, days int) {
	card := workloadTraceCard(row)
	row.Request.Payload = nil
	row.Request.ArtifactRefs = nil
	row.Request.ComfyInputPaths = nil
	row.Request.TransformationParameters = nil
	row.OutputRefs = nil
	row.InlineOutput = nil
	row.StreamOutput = nil
	row.ResumeDelivered = nil
	row.Error = truncateWorkloadError(row.Error)
	row.UpdatedAt = at.UTC()
	if row.Plan != nil {
		row.Plan.Material = nil
	}
	if row.Execution != nil {
		row.Execution.Opaque = nil
	}
	row.PayloadRetention = &domain.WorkloadPayloadRetention{PayloadStrippedAt: at.UTC(), PayloadDays: days, Message: fmt.Sprintf("payload expired after %d days", days), TraceCard: card}
}

func workloadTraceCard(row *domain.Workload) domain.WorkloadTraceCard {
	card := domain.WorkloadTraceCard{MaxOutput: row.Request.Bounds.MaxOutput, Stream: row.Request.InteractiveStream}
	var payload map[string]json.RawMessage
	if json.Unmarshal(row.Request.Payload, &payload) != nil {
		return card
	}
	for key, dst := range map[string]*int{"max_tokens": &card.MaxOutput, "max_completion_tokens": &card.MaxOutput, "max_output_tokens": &card.MaxOutput} {
		var value int
		if raw := payload[key]; len(raw) > 0 && json.Unmarshal(raw, &value) == nil && row.Request.Bounds.MaxOutput == 0 {
			*dst = max(*dst, value)
		}
	}
	var stream bool
	if raw := payload["stream"]; len(raw) > 0 && json.Unmarshal(raw, &stream) == nil {
		card.Stream = card.Stream || stream
	}
	_ = json.Unmarshal(payload["model"], &card.Model)
	for _, key := range []string{"prompt", "input"} {
		card.PromptBytes += payloadContentBytes(payload[key])
	}
	var messages []json.RawMessage
	if json.Unmarshal(payload["messages"], &messages) == nil {
		card.Messages = len(messages)
		for _, message := range messages {
			var item map[string]json.RawMessage
			if json.Unmarshal(message, &item) == nil {
				card.PromptBytes += payloadContentBytes(item["content"])
			}
		}
	}
	var items []json.RawMessage
	if json.Unmarshal(payload["input"], &items) == nil {
		card.InputItems = len(items)
	}
	return card
}

func payloadContentBytes(raw json.RawMessage) int {
	var value any
	if json.Unmarshal(raw, &value) != nil {
		return 0
	}
	switch typed := value.(type) {
	case string:
		return len(typed)
	case []any:
		total := 0
		for _, child := range typed {
			b, _ := json.Marshal(child)
			total += payloadContentBytes(b)
		}
		return total
	case map[string]any:
		total := 0
		for _, key := range []string{"text", "content"} {
			b, _ := json.Marshal(typed[key])
			total += payloadContentBytes(b)
		}
		return total
	default:
		return 0
	}
}

func (m *MemoryStore) PruneWorkloadPayloads(ctx context.Context, cutoff time.Time, days, limit int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	limit = payloadRetentionLimit(limit)
	m.mu.Lock()
	defer m.mu.Unlock()
	eligible := make([]*domain.Workload, 0)
	for _, row := range m.workloads {
		if row.FinishedAt == nil || !row.FinishedAt.Before(cutoff) || row.PayloadRetention != nil || row.HeldUntil != nil || row.CancellationOwner != "" {
			continue
		}
		switch row.Status {
		case domain.WorkloadSucceeded, domain.WorkloadFailed, domain.WorkloadCancelled, domain.WorkloadRejected:
			eligible = append(eligible, row)
		}
	}
	sort.Slice(eligible, func(i, j int) bool {
		if eligible[i].FinishedAt.Equal(*eligible[j].FinishedAt) {
			return eligible[i].Request.ID < eligible[j].Request.ID
		}
		return eligible[i].FinishedAt.Before(*eligible[j].FinishedAt)
	})
	for _, row := range eligible[:min(len(eligible), limit)] {
		stripWorkloadPayload(row, time.Now(), days)
		row.Revision++
	}
	return min(len(eligible), limit), nil
}

func (m *MemoryStore) PrunePlannerDecisions(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	limit = payloadRetentionLimit(limit)
	m.mu.Lock()
	defer m.mu.Unlock()
	latest := map[string]string{}
	for id, d := range m.plannerDecisions {
		key := plannerDecisionRetentionKey(d)
		if priorID := latest[key]; priorID == "" || plannerDecisionNewer(d, m.plannerDecisions[priorID]) {
			latest[key] = id
		}
	}
	type candidate struct {
		id string
		at time.Time
	}
	var candidates []candidate
	for id, d := range m.plannerDecisions {
		if d.At.Before(cutoff) && d.ActualFinishedAt != nil && latest[plannerDecisionRetentionKey(d)] != id {
			candidates = append(candidates, candidate{id, d.At})
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].at.Equal(candidates[j].at) {
			return candidates[i].id < candidates[j].id
		}
		return candidates[i].at.Before(candidates[j].at)
	})
	n := min(len(candidates), limit)
	for _, c := range candidates[:n] {
		delete(m.plannerDecisions, c.id)
	}
	return n, nil
}

func plannerDecisionRetentionKey(d PlannerDecision) string {
	return strings.TrimSpace(d.Mode)
}

func plannerDecisionNewer(a, b PlannerDecision) bool {
	if a.At.Equal(b.At) {
		return a.ID > b.ID
	}
	return a.At.After(b.At)
}

// workloadTraceCardSQL computes the trace card (model, prompt size, output
// bound, stream) from a workload body in SQL, so expired or bulk rows never
// have to load their payloads into the controller.
const workloadTraceCardSQL = `jsonb_build_object(
			'model', COALESCE(body->'request'->'payload'->>'model',''),
			'prompt_bytes', workload_payload_content_bytes(body->'request'->'payload'->'prompt')
				+ workload_payload_content_bytes(body->'request'->'payload'->'input')
				+ COALESCE((SELECT sum(workload_payload_content_bytes(message->'content')) FROM jsonb_array_elements(CASE WHEN jsonb_typeof(body->'request'->'payload'->'messages')='array' THEN body->'request'->'payload'->'messages' ELSE '[]'::jsonb END) message),0),
			'messages', CASE WHEN jsonb_typeof(body->'request'->'payload'->'messages')='array' THEN jsonb_array_length(body->'request'->'payload'->'messages') ELSE 0 END,
			'input_items', CASE WHEN jsonb_typeof(body->'request'->'payload'->'input')='array' THEN jsonb_array_length(body->'request'->'payload'->'input') ELSE 0 END,
			'max_output', GREATEST(COALESCE((body->'request'->'bounds'->>'max_output')::integer,0), COALESCE((body->'request'->'payload'->>'max_tokens')::integer,0), COALESCE((body->'request'->'payload'->>'max_completion_tokens')::integer,0), COALESCE((body->'request'->'payload'->>'max_output_tokens')::integer,0)),
			'stream', COALESCE((body->'request'->>'interactive_stream')::boolean,false) OR COALESCE((body->'request'->'payload'->>'stream')::boolean,false)
		)`

func (p *PostgresWorkloadStore) PruneWorkloadPayloads(ctx context.Context, cutoff time.Time, days, limit int) (int, error) {
	limit = payloadRetentionLimit(limit)
	var count int
	err := p.db.QueryRowContext(ctx, `WITH candidates AS (
		SELECT id, `+workloadTraceCardSQL+` AS trace_card FROM workloads
		WHERE status IN ('succeeded','failed','cancelled','rejected')
		  AND body->>'finished_at' < $1
		  AND body->'payload_retention' IS NULL
		  AND body->>'held_until' IS NULL
		  AND COALESCE(body->>'cancellation_owner','')=''
		ORDER BY body->>'finished_at',id
		LIMIT $3
		FOR UPDATE SKIP LOCKED
	), stripped AS (
		UPDATE workloads w SET body = jsonb_set(
			jsonb_set(
				jsonb_set(
					jsonb_set(
						jsonb_set(
			(w.body - 'output_refs' - 'inline_output' - 'stream_output' - 'resume_delivered' - 'outputs' - 'output' - 'results' - 'result' - 'transcripts' - 'transcript' - 'stream_transcripts' - 'stream_transcript' - 'artifacts' - 'artifact' - 'artifact_data')
			|| jsonb_build_object('payload_retention',jsonb_build_object('payload_stripped_at',now(),'payload_days',$2::integer,'message','payload expired after ' || $2::integer::text || ' days','trace_card',c.trace_card)),
							'{request}', ((w.body->'request') - 'payload' - 'artifact_refs' - 'comfy_input_paths' - 'transformation_parameters'), true),
							'{plan}', COALESCE(w.body->'plan','{}'::jsonb) - 'material', true),
							'{execution}', COALESCE(w.body->'execution','{}'::jsonb) - 'opaque', true),
							'{error}', to_jsonb(left(COALESCE(w.body->>'error',''),256)), true),
				'{revision}', to_jsonb(COALESCE((w.body->>'revision')::bigint,0)+1), true), updated_at = now()
		FROM candidates c WHERE w.id=c.id AND w.status IN ('succeeded','failed','cancelled','rejected')
		RETURNING w.id
	) SELECT count(*) FROM stripped`, cutoff.UTC().Format(time.RFC3339Nano), days, limit).Scan(&count)
	return count, err
}

func (p *PostgresWorkloadStore) PrunePlannerDecisions(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	limit = payloadRetentionLimit(limit)
	result, err := p.db.ExecContext(ctx, `WITH newest AS (
		SELECT DISTINCT ON (COALESCE(body->>'mode','')) id
		FROM planner_decisions ORDER BY COALESCE(body->>'mode',''), at DESC, id DESC
	), candidates AS (
		SELECT d.id FROM planner_decisions d
		WHERE d.at < $1 AND d.actual_finished_at IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM newest n WHERE n.id=d.id)
		  AND NOT EXISTS (SELECT 1 FROM planner_actions a WHERE a.plan_id=d.id AND a.state NOT IN ('succeeded','rolled_back','abandoned'))
		ORDER BY d.at,d.id LIMIT $2
		FOR UPDATE SKIP LOCKED
	), finished_actions AS (
		-- A decision's finished actions go with it: they referenced it (FK
		-- planner_actions_plan_id_fkey), so every prune failed and the table
		-- grew to 3 GB (2026-11-21). The FK is checked at statement end.
		DELETE FROM planner_actions a USING candidates c WHERE a.plan_id=c.id
	) DELETE FROM planner_decisions d USING candidates c WHERE d.id=c.id`, cutoff, limit)
	if err != nil {
		return 0, err
	}
	count, err := result.RowsAffected()
	return int(count), err
}
