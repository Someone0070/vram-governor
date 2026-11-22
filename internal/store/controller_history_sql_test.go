package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type historySQLDriver struct{ state *historySQLState }
type historySQLState struct {
	fail                       string
	commits, rollbacks, begins int
	statements                 []string
	t                          *testing.T
}
type historySQLConn struct {
	state *historySQLState
	inTx  bool
}
type historySQLTx struct{ conn *historySQLConn }

func (d historySQLDriver) Open(string) (driver.Conn, error) {
	return &historySQLConn{state: d.state}, nil
}
func (c *historySQLConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (c *historySQLConn) Close() error                             { return nil }
func (c *historySQLConn) CheckNamedValue(*driver.NamedValue) error { return nil }
func (c *historySQLConn) Begin() (driver.Tx, error) {
	c.inTx = true
	c.state.begins++
	return &historySQLTx{c}, nil
}
func (tx *historySQLTx) Commit() error   { tx.conn.inTx = false; tx.conn.state.commits++; return nil }
func (tx *historySQLTx) Rollback() error { tx.conn.inTx = false; tx.conn.state.rollbacks++; return nil }
func (c *historySQLConn) record(q string) {
	c.state.statements = append(c.state.statements, q)
	if strings.Contains(q, "LOCK TABLE") || strings.Contains(q, "$.**") || strings.Contains(q, "WITH RECURSIVE") || strings.Contains(q, "row_number()") {
		c.state.t.Fatal("blocking or recursive payload scan", q)
	}
}
func (c *historySQLConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.record(q)
	if !c.inTx && !strings.HasPrefix(q, "DROP TABLE") {
		c.state.t.Fatal("maintenance write outside its short transaction")
	}
	stage := ""
	switch {
	case strings.Contains(q, "UPDATE node_commands c SET body"):
		stage = "backfill"
		if args[0].Value != controllerPruneBatchSize || !strings.Contains(q, "FOR UPDATE SKIP LOCKED") {
			c.state.t.Fatal("unbounded metadata backfill")
		}
	case strings.Contains(q, "CREATE TEMP TABLE"):
		stage = "prepare"
		for _, part := range []string{"AS MATERIALIZED", "CROSS JOIN LATERAL", "LIMIT $2", "LIMIT $3"} {
			if !strings.Contains(q, part) {
				c.state.t.Fatal("missing indexed evidence", part)
			}
		}
	case strings.Contains(q, " DELETE FROM "):
		stage = "delete-" + args[1].Value.(string)
		for _, part := range []string{"id = ANY($3::text[])", "NOT EXISTS(SELECT 1 FROM pg_temp.controller_history_kept", "live_refs", "NOT COALESCE("} {
			if !strings.Contains(q, part) {
				c.state.t.Fatalf("delete missing current protection: %s", part)
			}
		}
	}
	if stage != "" && stage == c.state.fail {
		return nil, errors.New("injected " + stage + " query failure")
	}
	return driver.RowsAffected(1), nil
}
func (c *historySQLConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.record(q)
	if !c.inTx {
		c.state.t.Fatal("candidate selection outside bounded batch transaction")
	}
	if args[1].Value != controllerPruneBatchSize {
		c.state.t.Fatalf("candidate limit=%v", args[1].Value)
	}
	stage := "candidate-" + args[0].Value.(string)
	if stage == c.state.fail {
		return nil, errors.New("injected " + stage + " query failure")
	}
	return &fakePGRows{columns: []string{"id"}, values: [][]driver.Value{{"old-id"}}}, nil
}
func TestControllerHistorySQLBatchesAndQueryFailures(t *testing.T) {
	for _, stage := range []string{"", "backfill", "prepare", "candidate-command", "delete-command", "candidate-transition", "delete-transition"} {
		t.Run(stage, func(t *testing.T) {
			state := &historySQLState{fail: stage, t: t}
			name := fmt.Sprintf("history-contract-%d", fakePGSeq.Add(1))
			sql.Register(name, historySQLDriver{state})
			db, err := sql.Open(name, "")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			result, err := (&PostgresWorkloadStore{db: db}).PruneControllerHistory(context.Background(), time.Now(), 50000)
			if stage == "" {
				if err != nil || result.NodeCommands != 1 || result.ResidencyTransitions != 1 || state.commits != 4 || state.begins != 4 {
					t.Fatalf("independent bounded batches: %+v err=%v state=%+v", result, err, state)
				}
				prepares := 0
				for _, q := range state.statements {
					if strings.Contains(q, "CREATE TEMP TABLE") {
						prepares++
					}
					if strings.Contains(q, " DELETE FROM ") && strings.Contains(q, "command_keys") {
						t.Fatal("evidence recomputed in delete")
					}
				}
				if prepares != 1 {
					t.Fatalf("protection built %d times", prepares)
				}
			} else {
				if err == nil || !strings.Contains(err.Error(), "injected "+stage) {
					t.Fatalf("query failure lost: %v", err)
				}
				if stage != "" {
					if state.rollbacks != 1 {
						t.Fatal("failed transaction not rolled back")
					}
				}
				if strings.HasSuffix(stage, "transition") && result.NodeCommands != 1 {
					t.Fatal("lost earlier committed batch count")
				}
			}
		})
	}
}

func TestControllerHistoryRetentionQueryUsesIndexedWorkloadPredicate(t *testing.T) {
	query := controllerHistoryReferencesSQL()
	want := `WHERE status IN ('queued','waiting','pending_approval','running') OR ((COALESCE(body->>'budget_cleanup_token', '') <> '' OR COALESCE(body->>'budget_settlement_pending', '') = 'true') IS TRUE)`
	if !strings.Contains(query, want) {
		t.Fatalf("history retention reference query missing indexed workload predicate %q:\n%s", want, query)
	}
	if strings.Contains(query, "OR COALESCE(body->>'budget_cleanup_token'") {
		t.Fatalf("history retention query regressed to flattened JSONB OR:\n%s", query)
	}
}
