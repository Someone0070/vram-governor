package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
)

// The SQL contract driver rejects missing selection/projection before returning
// fixture rows; Next counts the bodies actually passed across the SQL boundary.
type summaryContractDriver struct {
	fixture   []*domain.Workload
	selected  func(*domain.Workload) bool
	fragments []string
	args      []any
	decoded   *int
	bytes     *int
}
type summaryContractConn struct{ summaryContractDriver }

func (d summaryContractDriver) Open(string) (driver.Conn, error) { return &summaryContractConn{d}, nil }
func (*summaryContractConn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("unexpected prepare")
}
func (*summaryContractConn) Close() error { return nil }
func (*summaryContractConn) Begin() (driver.Tx, error) {
	return nil, fmt.Errorf("unexpected transaction")
}
func (c *summaryContractConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	projected := strings.Contains(q, "SELECT summary FROM")
	if projected {
		for _, fragment := range append([]string{"#- '{request,payload}'", "#- '{inline_output}'", "#- '{stream_output}'", "#- '{resume_delivered}'", "#- '{plan,material}'", "#- '{execution,opaque}'", "ORDER BY created_at DESC,id DESC"}, c.fragments...) {
			if !strings.Contains(q, fragment) {
				return nil, fmt.Errorf("missing SQL clause: %s", fragment)
			}
		}
		actual := make([]any, len(args))
		for i, a := range args {
			actual[i] = a.Value
		}
		if !reflect.DeepEqual(actual, c.args) {
			return nil, fmt.Errorf("args=%v want=%v", actual, c.args)
		}
	}
	var bodies [][]byte
	for _, w := range c.fixture {
		if projected && !c.selected(w) {
			continue
		}
		b, err := json.Marshal(w)
		if err != nil {
			return nil, err
		}
		if projected {
			// Apply the promised JSONB projection independently to wire-format JSON.
			var object map[string]json.RawMessage
			_ = json.Unmarshal(b, &object)
			for _, key := range []string{"inline_output", "stream_output", "resume_delivered"} {
				delete(object, key)
			}
			for parent, keys := range map[string][]string{"request": {"payload", "transformation_parameters"}, "plan": {"material"}, "execution": {"opaque"}} {
				var child map[string]json.RawMessage
				if json.Unmarshal(object[parent], &child) == nil && child != nil {
					for _, key := range keys {
						delete(child, key)
					}
					object[parent], _ = json.Marshal(child)
				}
			}
			b, _ = json.Marshal(object)
		}
		*c.bytes += len(b)
		bodies = append(bodies, b)
	}
	return &startupScanRows{bodies: bodies, decoded: c.decoded}, nil
}
func TestSummarySQLCallersDecodeOnlySelectedRowsWith5000History(t *testing.T) {
	ctx := context.Background()
	var fixture []*domain.Workload
	for i := 0; i < 5000; i++ {
		fixture = append(fixture, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i), OwnerID: "other", Plane: domain.PlaneAPI, Payload: json.RawMessage("{\"prompt\":\"" + strings.Repeat("x", 2048) + "\"}")}, Status: domain.WorkloadSucceeded, StreamOutput: []byte(strings.Repeat("x", 2048))})
	}
	until := time.Now().Add(time.Hour)
	fixture = append(fixture, &domain.Workload{Request: domain.WorkloadRequest{ID: "selected", OwnerID: "owner", Plane: domain.PlaneComfy, Adapter: "comfy", BatchID: "batch", PinnedTargetID: "target", Payload: json.RawMessage("{\"prompt\":true}")}, Status: domain.WorkloadRunning, HeldUntil: &until, Decision: domain.AdmissionDecision{AcceleratorID: "gpu"}, Plan: &domain.ExecutionPlan{Material: json.RawMessage("{\"secret\":true}")}, Execution: &domain.ExecutionHandle{Opaque: json.RawMessage("{\"secret\":true}")}, InlineOutput: json.RawMessage("{\"secret\":true}")})
	cases := []struct {
		name      string
		f         WorkloadSummaryFilter
		fragments []string
		args      []any
	}{
		{"comfy UI", WorkloadSummaryFilter{OwnerID: "owner", TargetID: "target", Statuses: []domain.WorkloadStatus{domain.WorkloadRunning}}, []string{"owner_id=$1", "pinned_target_id'=$2", "status IN ($3)"}, []any{"owner", "target", "running"}},
		{"creator batch", WorkloadSummaryFilter{OwnerID: "owner", Plane: domain.PlaneCreatorStudio, BatchID: "batch"}, []string{"owner_id=$1", "plane'=$2", "batch_id'=$3"}, []any{"owner", "creator_studio", "batch"}},
		{"smart plug", WorkloadSummaryFilter{AcceleratorIDs: []string{"gpu"}, Statuses: []domain.WorkloadStatus{domain.WorkloadRunning}, Limit: 1}, []string{"status IN ($1)", "plan'->>'accelerator_id' IN ($2)", "decision'->>'accelerator_id' IN ($2)", "LIMIT $3"}, []any{"running", "gpu", int64(1)}},
		{"comfy history", WorkloadSummaryFilter{OwnerID: "owner", Plane: domain.PlaneComfy}, []string{"owner_id=$1", "plane'=$2"}, []any{"owner", "comfy"}},
		{"comfy queue and websocket", WorkloadSummaryFilter{OwnerID: "owner", Plane: domain.PlaneComfy, Statuses: []domain.WorkloadStatus{domain.WorkloadRunning}}, []string{"owner_id=$1", "plane'=$2", "status IN ($3)"}, []any{"owner", "comfy", "running"}},
		{"inference fallbacks", WorkloadSummaryFilter{Retention: true}, []string{retentionSQL}, []any{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decoded, bytes := 0, 0
			name := "summary-contract-" + t.Name()
			sql.Register(name, summaryContractDriver{fixture: fixture, selected: func(w *domain.Workload) bool { return w.Request.ID == "selected" }, fragments: tc.fragments, args: tc.args, decoded: &decoded, bytes: &bytes})
			db, err := sql.Open(name, "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			pg := &PostgresWorkloadStore{db: db}
			rows, err := pg.QueryWorkloadSummaries(ctx, tc.f)
			if err != nil || len(rows) != 1 || decoded != 1 || bytes > 3000 {
				t.Fatalf("rows=%d decoded=%d bytes=%d err=%v", len(rows), decoded, bytes, err)
			}
			w := rows[0]
			if len(w.Request.Payload) > 0 || len(w.InlineOutput) > 0 || len(w.Plan.Material) > 0 || len(w.Execution.Opaque) > 0 || len(w.StreamOutput) > 0 {
				t.Fatal("projection leaked bodies")
			}
			// A broad SELECT remains a positive control for the decode/byte counters.
			decoded, bytes = 0, 0
			rows, err = pg.ListWorkloads(ctx)
			if err != nil || len(rows) != 5001 || decoded != 5001 || bytes < 5000*2048 {
				t.Fatalf("positive control: rows=%d decoded=%d bytes=%d err=%v", len(rows), decoded, bytes, err)
			}
		})
	}
}
func TestHistorySQLKeysetAndOwnerLimit(t *testing.T) {
	before := &WorkloadCursor{CreatedAt: time.Date(2026, 10, 21, 0, 0, 0, 0, time.UTC), ID: "tie"}
	emptyOwnerSQL, emptyOwnerArgs := workloadSummaryQuery(WorkloadSummaryFilter{OwnerScoped: true})
	if !strings.Contains(emptyOwnerSQL, "owner_id=$1") || !reflect.DeepEqual(emptyOwnerArgs, []any{""}) {
		t.Fatal(emptyOwnerSQL, emptyOwnerArgs)
	}
	q, args := workloadSummaryQuery(WorkloadSummaryFilter{OwnerID: "owner", FinishedLimit: 137, Before: before})
	for _, fragment := range []string{"owner_id=$1", "(created_at,id)<($2,$3)", terminalSQL, "ORDER BY created_at DESC,id DESC LIMIT $4"} {
		if !strings.Contains(q, fragment) {
			t.Fatal("missing", fragment, q)
		}
	}
	if strings.Contains(q, "UNION ALL") || !reflect.DeepEqual(args, []any{"owner", before.CreatedAt, "tie", 137}) {
		t.Fatal(q, args)
	}
	first, _ := workloadSummaryQuery(WorkloadSummaryFilter{OwnerID: "owner", FinishedLimit: 137})
	if strings.Count(first, "owner_id=$1") != 2 || !strings.Contains(first, "UNION ALL") {
		t.Fatal(first)
	}
}

func TestCreatorResponseSQLProjectsOnlyEchoAndContinuation(t *testing.T) {
	q, _ := workloadSummaryQuery(WorkloadSummaryFilter{Plane: domain.PlaneCreatorStudio, BatchID: "batch", CreatorResponse: true})
	for _, fragment := range []string{"((body->'request') - 'payload' - 'transformation_parameters')", "'workflow',body->'request'->'payload'->'workflow'", "'continuation_ref',body->'inline_output'->'continuation_ref'"} {
		if !strings.Contains(q, fragment) {
			t.Fatal("missing creator projection", fragment, q)
		}
	}
}
