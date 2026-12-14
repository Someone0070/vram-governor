package store

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Runs against a disposable schema in an explicitly supplied test database.
// The regular suite needs no database; this test exercises real PostgreSQL
// planning, one-level references, bounded deletion, and migration replay.
func TestPostgresControllerHistoryIntegration(t *testing.T) {
	dsn := os.Getenv("VRAM_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("VRAM_TEST_POSTGRES_DSN is unset; real PostgreSQL unavailable")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	schema := fmt.Sprintf("controller_history_%d", time.Now().UnixNano())
	if _, err := db.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer db.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE")
	if _, err := db.ExecContext(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatal(err)
	}
	ddl := []string{
		`CREATE TABLE node_commands(id text PRIMARY KEY,node_id text NOT NULL,idempotency_key text NOT NULL,status text NOT NULL,body jsonb NOT NULL,created_at timestamptz NOT NULL,updated_at timestamptz NOT NULL,expires_at timestamptz NOT NULL,UNIQUE(node_id,idempotency_key))`,
		`CREATE TABLE residency_transitions(id text PRIMARY KEY,idempotency_key text NOT NULL,target_id text NOT NULL,model text NOT NULL,status text NOT NULL,body jsonb NOT NULL,created_at timestamptz NOT NULL,finished_at timestamptz)`,
		`CREATE TABLE workloads(id text PRIMARY KEY,status text,body jsonb)`,
		`CREATE TABLE llm_checkpoint_operations(body jsonb)`,
		`CREATE TABLE llm_displacement_operations(body jsonb)`,
		`CREATE TABLE planner_actions(body jsonb,finished_at timestamptz)`,
		`CREATE TABLE accelerator_leases(accelerator_id text,workload_id text,fencing_token bigint,expires_at timestamptz)`,
	}
	for _, q := range ddl {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	var migration []byte
	for _, name := range []string{"0033_controller_history.sql", "0034_controller_retention.sql"} {
		data, err := os.ReadFile(filepath.Join("..", "..", "migrations", name))
		if err != nil {
			t.Fatal(err)
		}
		migration = append(migration, data...)
	}
	migrate := func() {
		for _, q := range historyMigrationStatements(string(migration)) {
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatalf("migration statement %s: %v", q, err)
			}
		}
	}
	migrate()
	now := time.Now().UTC()
	base := now.Add(-3 * FleetHistoryWindow)
	_, err = db.ExecContext(ctx, `INSERT INTO node_commands(id,node_id,idempotency_key,status,body,created_at,updated_at,expires_at)
 SELECT 'c-'||i,'node','key-'||i,'succeeded',jsonb_build_object(
 'id','c-'||i,'node_id','node','idempotency_key','key-'||i,'command','load_model','status','succeeded',
 'created_at',at,'updated_at',at,'expires_at',at,'sent_at',at-interval '1 second','completed_at',at),at,at,at
 FROM (SELECT i,$1::timestamptz+i*interval '1 second' AS at FROM generate_series(0,49999) i) s`, base)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, `INSERT INTO residency_transitions(id,idempotency_key,target_id,model,status,body,created_at,finished_at)
 SELECT 't-'||i,'tr-key-'||i,'target','model','succeeded',jsonb_build_object(
 'id','t-'||i,'idempotency_key','tr-key-'||i,'target_id','target','model','model','status','succeeded',
 'from_tier','cold_disk','to_tier','hot_vram','created_at',at,'started_at',at-interval '1 second','finished_at',at,
 'fencing_token',i+1,'target_generation',1,'execution_fingerprint','stable'),at,at
 FROM (SELECT i,$1::timestamptz+i*interval '1 second' AS at FROM generate_series(0,21999) i) s`, base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE node_commands SET command=NULL,completed_at=NULL"); err != nil {
		t.Fatal(err)
	}
	// Re-running after data exists must preserve trigger metadata and all indexes.
	migrate()
	patches := []string{
		`UPDATE node_commands SET status='sent',body=body||'{"status":"sent","args":{"original_command_id":"c-4"}}'::jsonb WHERE id='c-0'`,
		`UPDATE node_commands SET body=body||'{"uncertain":true}'::jsonb WHERE id='c-1'`,
		`UPDATE node_commands SET status='failed',body=body||'{"status":"failed","error":"unresolved: runtime"}'::jsonb WHERE id='c-2'`,
		`UPDATE node_commands SET body=body||'{"reconciles_command_id":"c-0"}'::jsonb WHERE id='c-3'`,
		`UPDATE node_commands SET body=body||'{"args":{"transition_id":"t-4"}}'::jsonb WHERE id='c-4'`,
		`UPDATE residency_transitions SET status='running',body=body||'{"status":"running"}'::jsonb WHERE id='t-0'`,
		`UPDATE residency_transitions SET body=body||'{"projection_repair_pending":true}'::jsonb WHERE id='t-1'`,
		`UPDATE residency_transitions SET status='manual_reconciliation_required',body=body||'{"status":"manual_reconciliation_required"}'::jsonb WHERE id='t-2'`,
		`UPDATE residency_transitions SET status='failed',body=body||'{"status":"failed","error":"unresolved: runtime"}'::jsonb WHERE id='t-3'`,
		`UPDATE residency_transitions SET body=body||'{"fencing_token":100000}'::jsonb WHERE id='t-10'`,
		`UPDATE residency_transitions SET body=body||'{"target_generation":10000}'::jsonb WHERE id='t-11'`,
		`INSERT INTO workloads VALUES('active','running','{"plan":{"residency_transition_ids":["t-5"]}}')`,
		`INSERT INTO llm_displacement_operations VALUES('{"phase":"uncertain","command_intents":[{"command_id":"c-5"}]}')`,
	}
	for _, q := range patches {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	p := &PostgresWorkloadStore{db: db}
	commands, err := p.ListNodeCommandRecovery(ctx, "node", "")
	if err != nil || len(commands) != 4 {
		t.Fatalf("recovery bodies=%d err=%v", len(commands), err)
	}
	samples, err := p.ListNodeCommandDurationSamples(ctx, "node", "load_model")
	if err != nil || len(samples) != DurationEvidenceSamples || samples[0].ID != "c-49999" {
		t.Fatalf("duration bodies=%d err=%v", len(samples), err)
	}
	recovery, err := p.ListRecoverableResidencyTransitions(ctx, "target")
	if err != nil || len(recovery) != 2 {
		t.Fatalf("transition recovery bodies=%d err=%v", len(recovery), err)
	}
	target, err := p.ListTargetResidencyTransitions(ctx, "target", "model")
	if err != nil || len(target) != DurationEvidenceSamples+4 {
		t.Fatalf("target bodies=%d err=%v", len(target), err)
	}
	generations, anyGeneration, err := p.ResidencyTargetGenerations(ctx, "target", "stable")
	if err != nil || generations != 10000 || anyGeneration != 10000 {
		t.Fatalf("generation anchors: %d %d %v", generations, anyGeneration, err)
	}

	// Compute candidates first, then publish new protection before DELETE. This
	// deterministically exercises the candidate/delete race without timing sleeps.
	for _, tc := range []struct{ table, kind, id, protect string }{
		{"node_commands", "command", "c-100", "UPDATE node_commands SET status='sent',body=body||'{\"status\":\"sent\"}'::jsonb WHERE id='c-100'"},
		{"node_commands", "command", "c-101", "UPDATE node_commands SET body=body||'{\"args\":{\"original_command_id\":\"c-101\"}}'::jsonb WHERE id='c-0'"},
		{"node_commands", "command", "c-102", "UPDATE node_commands SET body=body||'{\"args\":{\"original_idempotency_key\":\"key-102\"}}'::jsonb WHERE id='c-0'"},
		{"residency_transitions", "transition", "t-100", "UPDATE residency_transitions SET status='running',body=body||'{\"status\":\"running\"}'::jsonb WHERE id='t-100'"},
		{"residency_transitions", "transition", "t-101", "INSERT INTO workloads VALUES('new-reference','running','{\"plan\":{\"residency_transition_ids\":[\"t-101\"]}}')"},
	} {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, "CREATE TEMP TABLE controller_history_kept ON COMMIT DROP AS "+controllerHistoryKeepSQL(), now, DurationEvidenceSamples, ControllerHistoryLimit, now.Add(-FleetHistoryWindow)); err != nil {
			t.Fatal(err)
		}
		ids, err := controllerHistoryCandidates(ctx, tx, 250, tc.table, tc.kind)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, id := range ids {
			found = found || id == tc.id
		}
		if !found {
			t.Fatalf("race fixture %s was not a candidate", tc.id)
		}
		if _, err := tx.ExecContext(ctx, tc.protect); err != nil {
			t.Fatal(err)
		}
		deleted, err := deleteControllerHistoryCandidates(ctx, tx, now, tc.table, tc.kind, []string{tc.id})
		if err != nil || deleted != 0 {
			t.Fatalf("newly protected %s deleted: %d %v", tc.id, deleted, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	// Reset the race fixture's temporary protection, preserving original roots.
	for _, q := range []string{
		"UPDATE node_commands SET status='succeeded',body=body||'{\"status\":\"succeeded\"}'::jsonb WHERE id='c-100'",
		"UPDATE node_commands SET body=body||'{\"args\":{\"original_command_id\":\"c-4\"}}'::jsonb WHERE id='c-0'",
		"UPDATE residency_transitions SET status='succeeded',body=body||'{\"status\":\"succeeded\"}'::jsonb WHERE id='t-100'",
		"DELETE FROM workloads WHERE id='new-reference'",
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// An open workload writer must coexist with the whole prune pass.
	writerDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer writerDB.Close()
	writerDB.SetMaxOpenConns(1)
	if _, err := writerDB.ExecContext(ctx, "SET search_path TO "+schema); err != nil {
		t.Fatal(err)
	}
	writer, err := writerDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, "UPDATE workloads SET body=body WHERE id='active'"); err != nil {
		t.Fatal(err)
	}
	batchStart := time.Now()
	first, err := p.PruneControllerHistory(ctx, now, ControllerHistoryLimit)
	t.Logf("50000 commands + 22000 transitions: one batch (250 per journal) took %s", time.Since(batchStart))
	if elapsed := time.Since(batchStart); elapsed >= 500*time.Millisecond {
		t.Errorf("first pass exceeded 500 ms: %s", elapsed)
	}
	if err != nil || first.NodeCommands != controllerPruneBatchSize || first.ResidencyTransitions != controllerPruneBatchSize {
		t.Fatalf("bounded first batch: %+v %v", first, err)
	}
	if err := writer.Rollback(); err != nil {
		t.Fatal(err)
	}
	var pending int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM node_commands WHERE command IS NULL").Scan(&pending); err != nil || pending < 45000 {
		t.Fatalf("unbounded migration backfill: pending=%d err=%v", pending, err)
	}
	var maxBatch time.Duration
	for pass := 0; pass < 220; pass++ {
		start := time.Now()
		result, err := p.PruneControllerHistory(ctx, now, ControllerHistoryLimit)
		if err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(start)
		maxBatch = max(maxBatch, elapsed)
		if elapsed >= 500*time.Millisecond {
			t.Fatalf("batch %d exceeded 500 ms: %s", pass, elapsed)
		}
		if result.NodeCommands > ControllerHistoryLimit || result.ResidencyTransitions > ControllerHistoryLimit {
			t.Fatalf("batch too large: %+v", result)
		}
		if result == (ControllerRetentionResult{}) {
			break
		}
		if pass == 219 {
			t.Fatal("retention did not converge")
		}
	}
	t.Logf("maximum subsequent pass duration: %s", maxBatch)
	for _, id := range []string{"c-0", "c-1", "c-2", "c-3", "c-4", "c-5", "c-49999"} {
		if _, err := p.GetNodeCommand(ctx, id); err != nil {
			t.Fatalf("deleted protected command %s: %v", id, err)
		}
	}
	for _, id := range []string{"t-0", "t-1", "t-2", "t-3", "t-5", "t-10", "t-11", "t-21999"} {
		if _, err := p.GetResidencyTransition(ctx, id); err != nil {
			t.Fatalf("deleted protected transition %s: %v", id, err)
		}
	}
	if _, err := p.GetResidencyTransition(ctx, "t-4"); err != ErrNotFound {
		t.Fatalf("followed second-level reference: %v", err)
	}
	if _, err := p.GetNodeCommand(ctx, "c-100"); err != ErrNotFound {
		t.Fatalf("old command retained: %v", err)
	}
	if _, err := p.GetResidencyTransition(ctx, "t-100"); err != ErrNotFound {
		t.Fatalf("old transition retained: %v", err)
	}
	again, err := p.PruneControllerHistory(ctx, now, 37)
	if err != nil || again != (ControllerRetentionResult{}) {
		t.Fatalf("non-idempotent rerun: %+v %v", again, err)
	}
}

// Migration 0033 uses dollar-quoted trigger blocks and concurrent index builds.
// Execute each top-level statement separately (concurrent builds cannot run in
// an implicit transaction containing multiple statements).
func historyMigrationStatements(s string) []string {
	var out []string
	start := 0
	quoted, dollar, comment := false, false, false
	for i := 0; i < len(s); i++ {
		if comment {
			if s[i] == '\n' {
				comment = false
			}
			continue
		}
		if !quoted && !dollar && i+1 < len(s) && s[i:i+2] == "--" {
			comment = true
			i++
			continue
		}
		if !quoted && i+1 < len(s) && s[i:i+2] == "$$" {
			dollar = !dollar
			i++
			continue
		}
		if dollar {
			continue
		}
		if s[i] == '\'' {
			if quoted && i+1 < len(s) && s[i+1] == '\'' {
				i++
				continue
			}
			quoted = !quoted
		}
		if s[i] == ';' && !quoted {
			if q := strings.TrimSpace(s[start:i]); q != "" {
				out = append(out, q)
			}
			start = i + 1
		}
	}
	if q := strings.TrimSpace(s[start:]); q != "" {
		out = append(out, q)
	}
	return out
}
