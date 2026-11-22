package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"
	"vram-governor/internal/domain"
)

type startupScanDriver struct {
	rows    []*domain.Workload
	decoded *int
}
type startupScanConn struct{ startupScanDriver }

func (d startupScanDriver) Open(string) (driver.Conn, error) { return &startupScanConn{d}, nil }
func (*startupScanConn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("unexpected prepare")
}
func (*startupScanConn) Close() error              { return nil }
func (*startupScanConn) Begin() (driver.Tx, error) { return nil, fmt.Errorf("unexpected transaction") }

type startupScanRows struct {
	bodies  [][]byte
	decoded *int
}

func (*startupScanRows) Columns() []string { return []string{"body"} }
func (*startupScanRows) Close() error      { return nil }
func (r *startupScanRows) Next(dest []driver.Value) error {
	if len(r.bodies) == 0 {
		return io.EOF
	}
	dest[0] = r.bodies[0]
	r.bodies = r.bodies[1:]
	*r.decoded++
	return nil
}
func (c *startupScanConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	var bodies [][]byte
	retention := strings.Contains(q, "jsonb_build_object")
	for _, w := range c.rows {
		include := true
		if retention {
			if !strings.Contains(q, "COALESCE(body->'request'->>'edge_request_id','') <> ''") {
				return nil, fmt.Errorf("retention predicate missing")
			}
			include = w.HeldUntil != nil || w.Request.EdgeRequestID != "" && (w.Status == domain.WorkloadQueued || w.Status == domain.WorkloadWaiting || w.Status == domain.WorkloadRunning)
			if include {
				w = inferenceRetentionSummary(w)
			}
		} else if strings.Contains(q, "WHERE") {
			for _, predicate := range []string{"status IN ('queued','waiting','pending_approval','running')", "((COALESCE(body->>'budget_cleanup_token', '') <> '' OR COALESCE(body->>'budget_settlement_pending', '') = 'true' OR COALESCE(body->>'cancellation_owner', '') <> '') IS TRUE)"} {
				if !strings.Contains(q, predicate) {
					return nil, fmt.Errorf("missing recovery predicate %s", predicate)
				}
			}
			include = controllerWorkload(w) || w.CancellationOwner != ""
		}
		if include {
			body, err := json.Marshal(w)
			if err != nil {
				return nil, err
			}
			bodies = append(bodies, body)
		}
	}
	return &startupScanRows{bodies, c.decoded}, nil
}

func TestStartupWorkloadsQueryUsesIndexedBoolean(t *testing.T) {
	want := `SELECT body FROM workloads WHERE status IN ('queued','waiting','pending_approval','running') OR ((COALESCE(body->>'budget_cleanup_token', '') <> '' OR COALESCE(body->>'budget_settlement_pending', '') = 'true' OR COALESCE(body->>'cancellation_owner', '') <> '') IS TRUE) ORDER BY created_at`
	if startupWorkloadsQuery != want {
		t.Fatalf("startup query changed; expected exact indexed form:\n%s\nactual:\n%s", want, startupWorkloadsQuery)
	}
}

func TestStartupAndRetentionDecodeOnlyRelevantRowsWith5000History(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryStore()
	var fixture []*domain.Workload
	for i := 0; i < 5000; i++ {
		fixture = append(fixture, &domain.Workload{Request: domain.WorkloadRequest{ID: fmt.Sprint(i)}, Status: domain.WorkloadSucceeded, StreamOutput: []byte(strings.Repeat("x", 1024))})
	}
	until := time.Now().Add(time.Hour)
	fixture = append(fixture,
		&domain.Workload{Request: domain.WorkloadRequest{ID: "active", EdgeRequestID: "edge"}, Status: domain.WorkloadQueued, StreamOutput: []byte("large-output")},
		&domain.Workload{Request: domain.WorkloadRequest{ID: "cleanup"}, Status: domain.WorkloadFailed, BudgetCleanupToken: "token"},
		&domain.Workload{Request: domain.WorkloadRequest{ID: "cancel"}, Status: domain.WorkloadCancelled, CancellationOwner: "owner"},
		&domain.Workload{Request: domain.WorkloadRequest{ID: "settlement"}, Status: domain.WorkloadSucceeded, BudgetSettlementPending: true},
		&domain.Workload{Request: domain.WorkloadRequest{ID: "held"}, Status: domain.WorkloadSucceeded, HeldUntil: &until, StreamOutput: []byte("large-output")})
	for _, w := range fixture {
		if _, _, err := memory.CreateWorkload(ctx, w); err != nil {
			t.Fatal(err)
		}
	}
	decoded := 0
	name := "startup-history-" + t.Name()
	sql.Register(name, startupScanDriver{fixture, &decoded})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pg := &PostgresWorkloadStore{db: db}
	full, err := pg.ListWorkloads(ctx)
	if err != nil || len(full) != len(fixture) || decoded != len(fixture) {
		t.Fatalf("positive control: rows=%d decoded=%d err=%v", len(full), decoded, err)
	}
	decoded = 0
	recovered, err := pg.ListStartupWorkloads(ctx)
	if err != nil || len(recovered) != 4 || decoded != 4 {
		t.Fatalf("startup rows=%d decoded=%d err=%v", len(recovered), decoded, err)
	}
	memoryRows, err := memory.ListStartupWorkloads(ctx)
	if err != nil || len(memoryRows) != len(recovered) {
		t.Fatalf("memory recovery differs: %d %v", len(memoryRows), err)
	}
	decoded = 0
	retained, err := pg.ListInferenceRetention(ctx)
	if err != nil || len(retained) != 2 || decoded != 2 {
		t.Fatalf("retention rows=%d decoded=%d err=%v", len(retained), decoded, err)
	}
	memoryRows, err = memory.ListInferenceRetention(ctx)
	if err != nil || len(memoryRows) != len(retained) {
		t.Fatalf("memory retention differs: %d %v", len(memoryRows), err)
	}
	for _, w := range append(retained, memoryRows...) {
		if len(w.StreamOutput) != 0 || len(w.InlineOutput) != 0 {
			t.Fatal("retention decoded outputs")
		}
	}
}
