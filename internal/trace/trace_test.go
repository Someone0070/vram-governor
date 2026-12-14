package trace

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type countingStore struct {
	store.TraceStore
	calls   int
	maxPage int
}

func (s *countingStore) ListTracePage(ctx context.Context, since, until time.Time, cursor store.TraceCursor, n int) ([]store.TraceRow, error) {
	s.calls++
	if n > s.maxPage {
		s.maxPage = n
	}
	return s.TraceStore.ListTracePage(ctx, since, until, cursor, n)
}

func TestExportPagesAndNeverExportsContent(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	const sentinel = "PRIVATE_PROMPT_OUTPUT_HEADER_CREDENTIAL_SENTINEL"
	const count = PageSize*3 + 17
	statuses := []domain.WorkloadStatus{domain.WorkloadSucceeded, domain.WorkloadFailed, domain.WorkloadCancelled, domain.WorkloadRejected}
	for i := count - 1; i >= 0; i-- {
		end := base.Add(time.Duration(i/7) * time.Second)
		start := base.Add(-time.Minute)
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprintf("w-%05d", i), Adapter: "llamacpp", Plane: domain.PlaneOpenAI, WorkloadType: "chat", Priority: 3, QueuePolicy: domain.QueueWait, Payload: json.RawMessage(`{"model":"m","messages":[{"role":"user","content":"` + sentinel + `"}],"headers":{"Authorization":"` + sentinel + `"},"max_tokens":128,"stream":true}`)}, Status: statuses[i%len(statuses)], CreatedAt: base.Add(-time.Hour + time.Duration(i)*time.Millisecond), StartedAt: &start, FinishedAt: &end, Error: sentinel, InlineOutput: json.RawMessage(`{"text":"` + sentinel + `"}`), Plan: &domain.ExecutionPlan{Model: "m", TargetID: "t", AcceleratorID: "a", Material: json.RawMessage(`"` + sentinel + `"`)}, Execution: &domain.ExecutionHandle{Opaque: json.RawMessage(`"` + sentinel + `"`), Performance: &domain.ExecutionPerformance{PromptTokens: 25, CompletionTokens: 10, PromptTPS: 200, DecodeTPS: 30}}, ExecutionAttempts: 2}
		if _, _, err := backing.CreateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	// Neither active work nor terminal work at the exclusive upper bound belongs.
	upper := base.Add(time.Hour)
	for _, w := range []*domain.Workload{{Request: domain.WorkloadRequest{ID: "active"}, Status: domain.WorkloadRunning}, {Request: domain.WorkloadRequest{ID: "upper"}, Status: domain.WorkloadFailed, FinishedAt: &upper}} {
		if _, _, err := backing.CreateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	counter := &countingStore{TraceStore: backing}
	var out bytes.Buffer
	if err := Export(ctx, counter, base, upper, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), sentinel) {
		t.Fatal("trace leaked payload, output, opaque material, header, credential or error text")
	}
	for _, forbidden := range []string{`"payload"`, `"inline_output"`, `"headers"`, `"opaque"`, `"material"`} {
		if strings.Contains(out.String(), forbidden) {
			t.Fatalf("forbidden field %s", forbidden)
		}
	}
	decoder := json.NewDecoder(&out)
	records := []Record{}
	for {
		var r Record
		err := decoder.Decode(&r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, r)
	}
	if len(records) != count || counter.calls != 4 || counter.maxPage != PageSize {
		t.Fatalf("records=%d calls=%d max=%d", len(records), counter.calls, counter.maxPage)
	}
	for i, r := range records {
		if r.ID != fmt.Sprintf("w-%05d", i) {
			t.Fatalf("tie paging lost/order changed at %d: %s", i, r.ID)
		}
		if r.Shape.PromptBytes != len(sentinel) || r.Shape.Messages != 1 || r.Model != "m" || r.MaxOutput != 128 || !r.Stream || r.PromptTokens != 25 || r.Requeues != 1 {
			t.Fatalf("bad projection: %+v", r)
		}
	}
}

func TestArrivalsSortByArrivalAndPreserveInput(t *testing.T) {
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	records := []Record{{ID: "b", Arrival: base.Add(2 * time.Second), Model: "large", PromptTokens: 99, MaxOutput: 40, Priority: 8}, {ID: "z", Arrival: base, Model: "small", PromptTokens: 5, MaxOutput: 10, Priority: 1}, {ID: "a", Arrival: base.Add(2 * time.Second), Model: "middle", PromptTokens: 9, MaxOutput: 20, Priority: 4}}
	original := append([]Record(nil), records...)
	want := []Arrival{{0, "small", 5, 10, 1}, {2 * time.Second, "middle", 9, 20, 4}, {2 * time.Second, "large", 99, 40, 8}}
	if got := Arrivals(records); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v want %+v", got, want)
	}
	if !reflect.DeepEqual(records, original) {
		t.Fatal("mutated input")
	}
	if len(Arrivals(nil)) != 0 {
		t.Fatal("empty arrivals")
	}
}

func TestErrorClassificationManagerStrings(t *testing.T) {
	cases := []struct {
		message string
		status  domain.WorkloadStatus
		code    domain.AdmissionBlocker
		want    string
	}{
		{"controller restarted; the client's connection is gone", domain.WorkloadCancelled, "", "cancelled-by-restart"},
		{"controller restarted; running the job again", domain.WorkloadFailed, "", "requeue"},
		{"controller restarted; re-admitting recoverable workload", domain.WorkloadFailed, "", "requeue"},
		{"stream client did not attach within 5 seconds", domain.WorkloadFailed, "", "cancelled-by-client"},
		{"controller restarted during non-recoverable execution", domain.WorkloadFailed, "", "cancelled-by-restart"},
		{"stream client disconnected", domain.WorkloadCancelled, "", "cancelled-by-client"},
		{"", domain.WorkloadCancelled, "", "cancelled-by-client"},
		{"workload cancellation", domain.WorkloadCancelled, "", "cancelled-by-client"},
		{"principal concurrency limit 2 reached", domain.WorkloadCancelled, domain.BlockerCapacity, "cancelled-by-client"},
		{"checkpoint compensation requeued after workload CAS conflict", domain.WorkloadFailed, "", "requeue"},
		{"preempted: cancelled", domain.WorkloadCancelled, "", "requeue"},
		{"assigned node lost; backend cancellation unconfirmed, so execution was not duplicated", domain.WorkloadFailed, "", "backend"},
		{"assigned node lost during non-recoverable execution", domain.WorkloadFailed, "", "backend"},
		{"runtime reported the model not loaded", domain.WorkloadFailed, "", "backend"},
		{"principal concurrency limit 2 reached", domain.WorkloadRejected, domain.BlockerCapacity, "capacity"},
		{"blocked", domain.WorkloadRejected, domain.BlockerPinnedResident, "capacity"},
		{"blocked", domain.WorkloadRejected, domain.BlockerLockedWorkload, "capacity"},
		{"blocked", domain.WorkloadRejected, domain.BlockerTransitionBusy, "capacity"},
		{"blocked", domain.WorkloadRejected, domain.BlockerNodeOffline, "backend"},
		{"blocked", domain.WorkloadRejected, domain.BlockerRuntimeUnsupported, "backend"},
		{"arbitrary failure", domain.WorkloadFailed, "", "other"},
		{"", domain.WorkloadSucceeded, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.message+string(tc.code)+string(tc.status), func(t *testing.T) {
			w := &domain.Workload{Status: tc.status, Error: tc.message, Decision: domain.AdmissionDecision{BlockerCode: tc.code}}
			if got := Classify(w); got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}

type brokenWriter struct{}

func (brokenWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
func TestExportCancellationBoundsAndWriterFailure(t *testing.T) {
	backing := store.NewMemoryStore()
	now := time.Now().UTC()
	end := now.Add(time.Hour)
	_, _, err := backing.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: "one"}, Status: domain.WorkloadRejected, FinishedAt: &now})
	if err != nil {
		t.Fatal(err)
	}
	if err := Export(context.Background(), backing, now, end, brokenWriter{}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("writer error: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := Export(ctx, backing, now, end, io.Discard); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel error: %v", err)
	}
	if err := Export(context.Background(), backing, end, now, io.Discard); err == nil {
		t.Fatal("reversed range accepted")
	}
}

func TestRecordSchedulingFactsAndUnknownMeasurements(t *testing.T) {
	base := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	backendStart := base.Add(time.Second)
	finish := base.Add(time.Minute)
	w := &domain.Workload{Request: domain.WorkloadRequest{ID: "w", Bounds: domain.WorkloadBounds{ContextTokens: 8192, MaxOutput: 128}}, CreatedAt: base.Add(-time.Minute), Status: domain.WorkloadSucceeded, StartedAt: &base, FinishedAt: &finish, Plan: &domain.ExecutionPlan{Model: "m", TargetID: "split", AcceleratorID: "b"}, Execution: &domain.ExecutionHandle{StartedAt: backendStart, Performance: &domain.ExecutionPerformance{PromptTokens: 123, CompletionTokens: 45, PromptTPS: 300, DecodeTPS: 30}}, ExecutionAttempts: 2}
	got := FromRow(store.TraceRow{Workload: w, Reservations: []store.TraceReservation{{AdmittedAt: base, AcceleratorIDs: []string{"b", "a", "a", ""}, Concurrency: 1, SharedObserved: true}, {AdmittedAt: base.Add(30 * time.Second), AcceleratorIDs: []string{"b", "a", "a", ""}, Concurrency: 2}}})
	if got.AdmittedAt == nil || !got.AdmittedAt.Equal(base) || !got.StartedAt.Equal(backendStart) || got.ConcurrencyAtStart == nil || *got.ConcurrencyAtStart != 1 || got.RanShared == nil || !*got.RanShared || !reflect.DeepEqual(got.AcceleratorIDs, []string{"a", "b"}) || got.Attempts != 2 || got.Requeues != 1 || got.ContextTokens != 8192 || got.MaxOutput != 128 || got.PromptTPS != 300 || got.DecodeTPS != 30 {
		t.Fatalf("record=%+v", got)
	}
	unknown := FromRow(store.TraceRow{Workload: &domain.Workload{Status: domain.WorkloadRejected}})
	if unknown.ConcurrencyAtStart != nil || unknown.RanShared != nil || unknown.AdmittedAt != nil || unknown.StartedAt != nil {
		t.Fatalf("invented unknown facts: %+v", unknown)
	}
}
