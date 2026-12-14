// Package trace exports content-free workload facts for replay and reporting.
package trace

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

// Record deliberately has no payload, output, error text, opaque handles or credentials.
// Missing measurements remain zero or null; replay must not mistake them for estimates.
type Record struct {
	CloudProviderID    string                `json:"cloud_provider_id,omitempty"`
	ProviderModel      string                `json:"provider_model,omitempty"`
	CachedTokens       int64                 `json:"cached_tokens,omitempty"`
	ActualCostMicros   int64                 `json:"actual_cost_micros,omitempty"`
	ID                 string                `json:"id"`
	Arrival            time.Time             `json:"arrival"`
	AdmittedAt         *time.Time            `json:"admitted_at"`
	StartedAt          *time.Time            `json:"started_at"`
	FinishedAt         *time.Time            `json:"finished_at"`
	Status             domain.WorkloadStatus `json:"status"`
	ErrorClass         string                `json:"error_class"`
	Plane              domain.Plane          `json:"plane"`
	WorkloadType       string                `json:"workload_type"`
	Adapter            string                `json:"adapter"`
	Model              string                `json:"model"`
	Priority           int                   `json:"priority"`
	QueuePolicy        domain.QueuePolicy    `json:"queue_policy"`
	Stream             bool                  `json:"stream"`
	PromptTokens       int64                 `json:"prompt_tokens"`
	CompletionTokens   int64                 `json:"completion_tokens"`
	MaxOutput          int                   `json:"max_output"`
	ContextTokens      int                   `json:"context_tokens"`
	TargetID           string                `json:"target_id"`
	AcceleratorIDs     []string              `json:"accelerator_ids"`
	PromptTPS          float64               `json:"prompt_tps"`
	DecodeTPS          float64               `json:"decode_tps"`
	Attempts           int                   `json:"attempts"`
	Requeues           int                   `json:"requeues"`
	ConcurrencyAtStart *int                  `json:"concurrency_at_start"`
	RanShared          *bool                 `json:"ran_shared"`
	Shape              PromptShape           `json:"shape"`
}

type PromptShape struct {
	PromptBytes int `json:"prompt_bytes"`
	Messages    int `json:"messages"`
	InputItems  int `json:"input_items"`
}

// Classify uses the manager's stable cancellation/retry strings and blocker codes.
// It never returns raw errors, which can contain backend responses or user content.
func Classify(w *domain.Workload) string {
	text := strings.ToLower(w.Error)
	if strings.Contains(text, "requeue") || strings.Contains(text, "preempted:") || strings.Contains(text, "re-admit") || strings.Contains(text, "running the job again") {
		return "requeue"
	}
	if strings.Contains(text, "controller restart") {
		return "cancelled-by-restart"
	}
	if strings.Contains(text, "client") && (strings.Contains(text, "disconnect") || strings.Contains(text, "connection") || strings.Contains(text, "cancel") || strings.Contains(text, "did not attach")) {
		return "cancelled-by-client"
	}
	if w.Status == domain.WorkloadCancelled {
		return "cancelled-by-client"
	}
	switch w.Decision.BlockerCode {
	case domain.BlockerCapacity, domain.BlockerPinnedResident, domain.BlockerLockedWorkload, domain.BlockerTransitionBusy:
		return "capacity"
	case domain.BlockerNodeOffline, domain.BlockerRuntimeUnsupported:
		return "backend"
	}
	if strings.Contains(text, "capacity") || strings.Contains(text, "concurrency limit") || strings.Contains(text, "no eligible target") || strings.Contains(text, "budget") {
		return "capacity"
	}
	if strings.Contains(text, "backend") || strings.Contains(text, "upstream") || strings.Contains(text, "assigned node lost") || strings.Contains(text, "runtime") || strings.Contains(text, "model not loaded") {
		return "backend"
	}
	if w.Status == domain.WorkloadSucceeded && w.Error == "" {
		return ""
	}
	if w.Status == domain.WorkloadFailed && (w.StartedAt != nil || w.Execution != nil) {
		return "backend"
	}
	return "other"
}

// FromRow copies an explicit allowlist. Payload parsing supplies only model,
// numeric request bounds, stream and counts; no payload subtree can be marshalled.
func FromRow(row store.TraceRow) Record {
	w := row.Workload
	q := w.Request
	r := Record{ID: q.ID, Arrival: w.CreatedAt, StartedAt: w.StartedAt, FinishedAt: w.FinishedAt, Status: w.Status, ErrorClass: Classify(w), Plane: q.Plane, WorkloadType: q.WorkloadType, Adapter: q.Adapter, Priority: q.Priority, QueuePolicy: q.QueuePolicy, Stream: q.InteractiveStream, MaxOutput: q.Bounds.MaxOutput, ContextTokens: q.Bounds.ContextTokens, Attempts: w.ExecutionAttempts, AcceleratorIDs: []string{}}
	var payload struct {
		Model               string          `json:"model"`
		Stream              bool            `json:"stream"`
		MaxTokens           int             `json:"max_tokens"`
		MaxCompletionTokens int             `json:"max_completion_tokens"`
		MaxOutputTokens     int             `json:"max_output_tokens"`
		Prompt              json.RawMessage `json:"prompt"`
		Input               json.RawMessage `json:"input"`
		Messages            []struct {
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	_ = json.Unmarshal(q.Payload, &payload)
	r.Model = payload.Model
	r.Stream = r.Stream || payload.Stream
	if r.MaxOutput == 0 {
		r.MaxOutput = max(payload.MaxTokens, payload.MaxCompletionTokens, payload.MaxOutputTokens)
	}
	r.Shape.Messages = len(payload.Messages)
	r.Shape.PromptBytes = contentBytes(payload.Prompt) + contentBytes(payload.Input)
	for _, message := range payload.Messages {
		r.Shape.PromptBytes += contentBytes(message.Content)
	}
	var items []json.RawMessage
	if json.Unmarshal(payload.Input, &items) == nil {
		r.Shape.InputItems = len(items)
	}
	if w.PayloadRetention != nil {
		card := w.PayloadRetention.TraceCard
		r.Model = card.Model
		r.Stream = r.Stream || card.Stream
		if r.MaxOutput == 0 {
			r.MaxOutput = card.MaxOutput
		}
		r.Shape = PromptShape{PromptBytes: card.PromptBytes, Messages: card.Messages, InputItems: card.InputItems}
	}
	if w.Plan != nil {
		r.CloudProviderID, r.ProviderModel, r.ActualCostMicros = w.Plan.CloudProviderID, w.Plan.ProviderModel, w.Plan.ActualCostMicros
		r.Model = w.Plan.Model
		if r.Model == "" {
			r.Model = payload.Model
			if r.Model == "" && w.PayloadRetention != nil {
				r.Model = w.PayloadRetention.TraceCard.Model
			}
		}
		r.TargetID = w.Plan.TargetID
		if w.Plan.AcceleratorID != "" {
			r.AcceleratorIDs = append(r.AcceleratorIDs, w.Plan.AcceleratorID)
		}
		if !w.Plan.CreatedAt.IsZero() {
			at := w.Plan.CreatedAt
			r.AdmittedAt = &at
		}
	} else {
		r.TargetID = w.Decision.TargetID
		if w.Decision.AcceleratorID != "" {
			r.AcceleratorIDs = append(r.AcceleratorIDs, w.Decision.AcceleratorID)
		}
	}
	if w.Execution != nil {
		if !w.Execution.StartedAt.IsZero() {
			at := w.Execution.StartedAt
			r.StartedAt = &at
		}
		if p := w.Execution.Performance; p != nil {
			r.CachedTokens = p.CachedTokens
			if p.CloudProviderID != "" {
				r.CloudProviderID, r.ProviderModel, r.ActualCostMicros = p.CloudProviderID, p.ProviderModel, p.ActualCostMicros
			}
			r.PromptTokens = p.PromptTokens
			r.CompletionTokens = p.CompletionTokens
			r.PromptTPS = p.PromptTPS
			r.DecodeTPS = p.DecodeTPS
		}
	}
	if n := len(row.Reservations); n > 0 {
		first, last := row.Reservations[0], row.Reservations[n-1]
		r.AdmittedAt = &first.AdmittedAt
		r.AcceleratorIDs = append([]string{}, last.AcceleratorIDs...)
		concurrency := first.Concurrency
		if concurrency > 0 {
			r.ConcurrencyAtStart = &concurrency
			shared := false
			for _, fact := range row.Reservations {
				shared = shared || fact.Concurrency > 1 || fact.SharedObserved
			}
			r.RanShared = &shared
		}
		r.Requeues = n - 1
	}
	r.Requeues = max(r.Requeues, w.ExecutionAttempts-1, w.PreemptionCount)
	sort.Strings(r.AcceleratorIDs)
	ids := r.AcceleratorIDs[:0]
	for _, id := range r.AcceleratorIDs {
		if id != "" && (len(ids) == 0 || ids[len(ids)-1] != id) {
			ids = append(ids, id)
		}
	}
	r.AcceleratorIDs = ids
	return r
}

// contentBytes dispatches on the JSON kind so a large part (an OCR image's
// base64) is scanned once; trying string, array and object decodes in turn
// re-scanned every byte three times on every planner and instance pass.
func contentBytes(raw json.RawMessage) int {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return 0
	}
	switch raw[0] {
	case '"':
		var text string
		if json.Unmarshal(raw, &text) == nil {
			return len(text)
		}
	case '[':
		var parts []json.RawMessage
		if json.Unmarshal(raw, &parts) == nil {
			n := 0
			for _, part := range parts {
				n += contentBytes(part)
			}
			return n
		}
	case '{':
		var object struct {
			Text    json.RawMessage `json:"text"`
			Content json.RawMessage `json:"content"`
		}
		if json.Unmarshal(raw, &object) == nil {
			return contentBytes(object.Text) + contentBytes(object.Content)
		}
	}
	return 0
}

const PageSize = 256

// Walk reads bounded pages in finished_at/id order over [since, until).
func Walk(ctx context.Context, backing store.TraceStore, since, until time.Time, visit func(store.TraceRow) error) error {
	if !until.After(since) {
		return fmt.Errorf("until must be after since")
	}
	cursor := store.TraceCursor{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, err := backing.ListTracePage(ctx, since, until, cursor, PageSize)
		if err != nil {
			return err
		}
		for _, row := range rows {
			if err := visit(row); err != nil {
				return err
			}
		}
		if len(rows) < PageSize {
			return nil
		}
		last := rows[len(rows)-1].Workload
		next := store.TraceCursor{FinishedAt: *last.FinishedAt, ID: last.Request.ID}
		if next == cursor {
			return fmt.Errorf("trace cursor did not advance")
		}
		cursor = next
	}
}

// Export streams one record per terminal workload without accumulating history.
func Export(ctx context.Context, backing store.TraceStore, since, until time.Time, w io.Writer) error {
	encoder := json.NewEncoder(w)
	return Walk(ctx, backing, since, until, func(row store.TraceRow) error { return encoder.Encode(FromRow(row)) })
}

type Arrival struct {
	Offset       time.Duration `json:"offset"`
	Model        string        `json:"model"`
	PromptTokens int64         `json:"prompt_tokens"`
	MaxOutput    int           `json:"max_output"`
	Priority     int           `json:"priority"`
}

// Arrivals is pure: input order and records are preserved. Ties use workload ID.
// Offsets are relative to the earliest arrival, not the first completion.
func Arrivals(records []Record) []Arrival {
	ordered := append([]Record(nil), records...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Arrival.Equal(ordered[j].Arrival) {
			return ordered[i].ID < ordered[j].ID
		}
		return ordered[i].Arrival.Before(ordered[j].Arrival)
	})
	out := make([]Arrival, 0, len(ordered))
	if len(ordered) == 0 {
		return out
	}
	start := ordered[0].Arrival
	for _, r := range ordered {
		out = append(out, Arrival{r.Arrival.Sub(start), r.Model, r.PromptTokens, r.MaxOutput, r.Priority})
	}
	return out
}
