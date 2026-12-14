package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"strings"
	"time"

	"vram-governor/internal/domain"
)

const unsettledCommandSQL = `(status NOT IN ('succeeded','failed','expired') OR (body->>'command'='switch_runtime_profile' AND status='expired' AND COALESCE((body->>'attempts')::int,0)>0) OR body->>'uncertain' = 'true' OR
 (status <> 'succeeded' AND (body->>'completed_at' IS NULL OR body->>'error' LIKE 'unresolved%' OR body->>'error' LIKE 'runtime profile observation rejected%')))`
const protectedTransitionSQL = `(status NOT IN ('succeeded','failed') OR body->>'projection_repair_pending' = 'true' OR
 (status = 'failed' AND (finished_at IS NULL OR body->>'error' LIKE 'unresolved%')))`

func (p *PostgresWorkloadStore) listFilteredCommands(ctx context.Context, query string, args ...any) ([]*domain.NodeCommand, error) {
	rows, err := p.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*domain.NodeCommand
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var c domain.NodeCommand
		if err := json.Unmarshal(b, &c); err != nil {
			return nil, err
		}
		out = append(out, &c)
	}
	return out, rows.Err()
}
func (p *PostgresWorkloadStore) ListNodeCommandDurationSamples(ctx context.Context, nodeID, command string) ([]*domain.NodeCommand, error) {
	// Indexed equality prefix followed by newest completions; no JSON bodies from
	// unrelated commands are read. NULL/uncertain samples cannot feed the estimate.
	return p.listFilteredCommands(ctx, `SELECT body FROM (
 (SELECT id,body,completed_at AS completed FROM node_commands
  WHERE node_id=$1 AND command=$2 AND status='succeeded' AND completed_at IS NOT NULL
  AND body->>'sent_at' IS NOT NULL AND COALESCE(body->>'uncertain','false') <> 'true'
  ORDER BY completed_at DESC,id DESC LIMIT $3)
 UNION ALL
 (SELECT id,body,(body->>'completed_at')::timestamptz AS completed FROM node_commands
  WHERE node_id=$1 AND command IS NULL AND body->>'command'=$2 AND status='succeeded'
  AND body->>'completed_at' IS NOT NULL AND body->>'sent_at' IS NOT NULL
  AND COALESCE(body->>'uncertain','false') <> 'true'
  ORDER BY (body->>'completed_at')::timestamptz DESC,id DESC LIMIT $3)
 ) samples ORDER BY completed DESC,id DESC LIMIT $3`, nodeID, command, DurationEvidenceSamples)
}
func (p *PostgresWorkloadStore) ListRuntimeProfileCommandHistory(ctx context.Context, nodeID string) ([]*domain.NodeCommand, error) {
	return p.listFilteredCommands(ctx, `SELECT body FROM node_commands WHERE node_id=$1 AND body->>'command'='switch_runtime_profile' AND (`+unsettledCommandSQL+` OR id IN (SELECT id FROM (
 SELECT id, rank() OVER (PARTITION BY body->'args'->>'target_id' ORDER BY created_at DESC) AS position
 FROM node_commands WHERE node_id=$1 AND body->>'command'='switch_runtime_profile' AND status='succeeded' AND COALESCE(body->>'uncertain','false') <> 'true'
 ) AS profile_history WHERE position=1)) ORDER BY created_at, id`, nodeID)
}

// Named durable links only; request/material/result payloads may contain images.
var historyReferencePaths = []string{
	"id",
	"idempotency_key",
	"cleanup_operation_id",
	"compensation_of",
	"reconciles_command_id",
	"args.original_command_id",
	"args.original_idempotency_key",
	"args.command_id",
	"args.transition_id",
	"args.idempotency_key",
	"plan.residency_transition_ids[*]",
	"command_intents[*].command_id",
	"observed_results[*].command_id",
	"command_id",
	"transition_id",
	"original_command_id",
	"original_idempotency_key",
}

func historyReferenceSQL(body string) string {
	var parts []string
	for _, path := range historyReferencePaths {
		parts = append(parts, "jsonb_path_query_array("+body+", '$."+path+"')")
	}
	return "jsonb_array_elements(" + strings.Join(parts, " || ") + ")"
}

// Only these small, live owner sets contribute references. Retained history
// never becomes a new root: links are followed exactly one level.
func controllerHistoryReferencesSQL() string {
	return `WITH reference_owners AS MATERIALIZED (
 SELECT body FROM node_commands WHERE ` + unsettledCommandSQL + `
 UNION ALL SELECT body FROM residency_transitions WHERE ` + protectedTransitionSQL + `
 UNION ALL SELECT jsonb_build_object('plan',jsonb_build_object('residency_transition_ids',body #> '{plan,residency_transition_ids}')) FROM workloads
 WHERE status IN ('queued','waiting','pending_approval','running') OR ((COALESCE(body->>'budget_cleanup_token', '') <> '' OR COALESCE(body->>'budget_settlement_pending', '') = 'true') IS TRUE)
 UNION ALL SELECT body FROM llm_checkpoint_operations
 WHERE COALESCE(body->>'phase','') NOT IN ('completed','failed','cancelled','restore_failed') OR COALESCE(body->>'cleanup_state','') NOT IN ('','confirmed') OR COALESCE(body->>'recovery_state','') NOT IN ('','adopted','requeued','terminalized')
 UNION ALL SELECT body FROM llm_displacement_operations WHERE COALESCE(body->>'phase','') <> 'completed'
 UNION ALL SELECT body FROM planner_actions WHERE finished_at IS NULL
 ), live_refs AS MATERIALIZED (
 SELECT DISTINCT value #>> '{}' AS ref FROM reference_owners CROSS JOIN LATERAL ` + historyReferenceSQL("body") + ` AS value
 WHERE jsonb_typeof(value)='string' AND value #>> '{}' <> ''
 ), live_commands AS MATERIALIZED (SELECT id FROM node_commands WHERE ` + unsettledCommandSQL + `)
 `
}

// Metadata key discovery runs once per pass. Each evidence branch uses an
// equality prefix and its reader-sized LIMIT, never a whole-journal window.
func controllerHistoryKeepSQL() string {
	return controllerHistoryReferencesSQL() + `, command_keys AS MATERIALIZED (
 SELECT DISTINCT node_id,COALESCE(command,body->>'command') AS command FROM node_commands
 ), nodes AS MATERIALIZED (SELECT DISTINCT node_id FROM command_keys),
 pairs AS MATERIALIZED (SELECT DISTINCT target_id,model FROM residency_transitions),
 directions AS MATERIALIZED (
 SELECT DISTINCT target_id,model,body->>'from_tier' AS from_tier,body->>'to_tier' AS to_tier
 FROM residency_transitions WHERE status='succeeded' AND body->>'started_at' IS NOT NULL AND finished_at IS NOT NULL
 ), fingerprints AS MATERIALIZED (
 SELECT DISTINCT target_id,COALESCE(body->>'execution_fingerprint','') AS fingerprint FROM residency_transitions
 ), profiles AS MATERIALIZED (
 SELECT DISTINCT node_id,body->'args'->>'target_id' AS target FROM node_commands WHERE body->>'command'='switch_runtime_profile'
 ), kept AS MATERIALIZED (
 SELECT 'command'::text AS kind,id FROM node_commands WHERE ` + unsettledCommandSQL + `
 UNION SELECT 'command',id FROM node_commands WHERE expires_at >= $1
 UNION SELECT 'command',s.id FROM nodes n CROSS JOIN LATERAL (
 SELECT id FROM node_commands WHERE node_id=n.node_id ORDER BY created_at DESC,id DESC LIMIT $3) s
 UNION SELECT 'command',s.id FROM command_keys k CROSS JOIN LATERAL (
 SELECT id FROM (
 (SELECT id,completed_at AS completed FROM node_commands WHERE node_id=k.node_id AND command=k.command AND status='succeeded'
 AND completed_at IS NOT NULL AND body->>'sent_at' IS NOT NULL AND COALESCE(body->>'uncertain','false') <> 'true'
 ORDER BY completed_at DESC,id DESC LIMIT $2)
 UNION ALL
 (SELECT id,(body->>'completed_at')::timestamptz AS completed FROM node_commands WHERE node_id=k.node_id AND command IS NULL AND body->>'command'=k.command AND status='succeeded'
 AND body->>'completed_at' IS NOT NULL AND body->>'sent_at' IS NOT NULL AND COALESCE(body->>'uncertain','false') <> 'true'
 ORDER BY (body->>'completed_at')::timestamptz DESC,id DESC LIMIT $2)
 ) samples ORDER BY completed DESC,id DESC LIMIT $2) s
 UNION SELECT 'command',s.id FROM profiles k CROSS JOIN LATERAL (
 SELECT id FROM node_commands WHERE node_id=k.node_id AND body->>'command'='switch_runtime_profile'
 AND COALESCE(body->'args'->>'target_id','')=COALESCE(k.target,'') AND status='succeeded' AND COALESCE(body->>'uncertain','false') <> 'true'
 ORDER BY created_at DESC FETCH FIRST 1 ROW WITH TIES) s
 UNION SELECT 'command',c.id FROM live_commands u JOIN node_commands c ON c.body->>'reconciles_command_id'=u.id
 UNION SELECT 'command',c.id FROM live_refs r JOIN node_commands c ON c.id=r.ref
 UNION SELECT 'command',c.id FROM live_refs r JOIN node_commands c ON c.idempotency_key=r.ref
 UNION SELECT 'transition',id FROM residency_transitions WHERE ` + protectedTransitionSQL + `
 UNION SELECT 'transition',id FROM residency_transitions WHERE finished_at >= $4
 UNION SELECT 'transition',s.id FROM (SELECT id FROM residency_transitions ORDER BY created_at DESC,id DESC LIMIT $3) s
 UNION SELECT 'transition',s.id FROM pairs p CROSS JOIN LATERAL (
 SELECT id FROM residency_transitions WHERE target_id=p.target_id AND model=p.model ORDER BY created_at DESC,id DESC LIMIT 2) s
 UNION SELECT 'transition',s.id FROM pairs p CROSS JOIN LATERAL (
 SELECT id FROM residency_transitions WHERE target_id=p.target_id AND model=p.model AND finished_at IS NOT NULL
 ORDER BY finished_at DESC,created_at DESC,id DESC LIMIT 1) s
 UNION SELECT 'transition',s.id FROM pairs p CROSS JOIN LATERAL (
 SELECT id FROM residency_transitions WHERE target_id=p.target_id AND model=p.model
 ORDER BY NULLIF(body->>'fencing_token','')::bigint DESC NULLS LAST LIMIT 1) s
 UNION SELECT 'transition',s.id FROM fingerprints f CROSS JOIN LATERAL (
 SELECT id FROM residency_transitions WHERE target_id=f.target_id AND COALESCE(body->>'execution_fingerprint','')=f.fingerprint
 ORDER BY COALESCE((body->>'target_generation')::bigint,0) DESC LIMIT 1) s
 UNION SELECT 'transition',s.id FROM directions d CROSS JOIN LATERAL (
 SELECT id FROM residency_transitions WHERE target_id=d.target_id AND model=d.model AND status='succeeded'
 AND body->>'from_tier'=d.from_tier AND body->>'to_tier'=d.to_tier AND body->>'started_at' IS NOT NULL AND finished_at IS NOT NULL
 ORDER BY created_at DESC,id DESC LIMIT $2) s
 UNION SELECT 'transition',tr.id FROM accelerator_leases l JOIN residency_transitions tr
 ON tr.body->>'lease_origin_accelerator_id'=l.accelerator_id AND tr.body->>'lease_origin_workload_id'=l.workload_id
 AND COALESCE((tr.body->>'lease_origin_fencing_token')::bigint,0)=l.fencing_token WHERE l.expires_at >= $1
 UNION SELECT 'transition',t.id FROM live_refs r JOIN residency_transitions t ON t.id=r.ref
 UNION SELECT 'transition',t.id FROM live_refs r JOIN residency_transitions t ON t.idempotency_key=r.ref
 ) SELECT kind,id FROM kept`
}

const controllerPruneBatchSize = 250
const controllerPruneTimeout = 5 * time.Second

// One connection owns the temporary protected set across independently committed
// journal batches. No workload locks or long-lived transaction span the pass.
func (p *PostgresWorkloadStore) PruneControllerHistory(ctx context.Context, now time.Time, batchSize int) (ControllerRetentionResult, error) {
	var result ControllerRetentionResult
	if batchSize <= 0 {
		return result, nil
	}
	batchSize = min(batchSize, controllerPruneBatchSize)
	ctx, cancel := context.WithTimeout(ctx, controllerPruneTimeout)
	defer cancel()
	if err := p.backfillControllerHistory(ctx, batchSize); err != nil {
		return result, err
	}
	conn, err := p.db.Conn(ctx)
	if err != nil {
		return result, err
	}
	defer conn.Close()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := conn.ExecContext(cleanup, "DROP TABLE IF EXISTS pg_temp.controller_history_kept"); err != nil {
			// Never return a session carrying stale protection to the pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	if err := historyConnTransaction(ctx, conn, func(tx *sql.Tx) error {
		// The 2 s statement cap is for row deletes on busy journals. Building
		// the keep set is one read-only statement that took 3-5 s on the
		// production journals, so every pass failed "statement timeout"
		// (~9k times a day, 2026-11-29); the caller's context still bounds it.
		if _, err := tx.ExecContext(ctx, "SET LOCAL statement_timeout = '30s'"); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, "CREATE TEMP TABLE controller_history_kept ON COMMIT PRESERVE ROWS AS "+controllerHistoryKeepSQL(), now, DurationEvidenceSamples, ControllerHistoryLimit, now.Add(-FleetHistoryWindow))
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "CREATE UNIQUE INDEX ON controller_history_kept(kind,id)")
		return err
	}); err != nil {
		return result, err
	}
	for _, j := range []struct {
		table, kind string
		count       *int64
	}{
		{"node_commands", "command", &result.NodeCommands},
		{"residency_transitions", "transition", &result.ResidencyTransitions},
	} {
		err := historyConnTransaction(ctx, conn, func(tx *sql.Tx) error {
			ids, err := controllerHistoryCandidates(ctx, tx, batchSize, j.table, j.kind)
			if err != nil || len(ids) == 0 {
				return err
			}
			count, err := deleteControllerHistoryCandidates(ctx, tx, now, j.table, j.kind, ids)
			if err == nil {
				*j.count = count
			}
			return err
		})
		if err != nil {
			*j.count = 0
			return result, err
		}
	}
	return result, nil
}

func controllerHistoryCandidates(ctx context.Context, tx *sql.Tx, batchSize int, table, kind string) ([]string, error) {
	// LIMIT applies before JSON/state inspection in DELETE; candidates come only
	// from the immutable pass snapshot. Ordering uses the journal history index.
	rows, err := tx.QueryContext(ctx, "SELECT id FROM "+table+" c WHERE NOT EXISTS(SELECT 1 FROM pg_temp.controller_history_kept k WHERE k.kind=$1 AND k.id=c.id) ORDER BY created_at,id LIMIT $2", kind, batchSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func historyConnTransaction(ctx context.Context, conn *sql.Conn, run func(*sql.Tx) error) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return runHistoryTransaction(ctx, tx, run)
}

func (p *PostgresWorkloadStore) historyTransaction(ctx context.Context, run func(*sql.Tx) error) error {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	return runHistoryTransaction(ctx, tx, run)
}

func runHistoryTransaction(ctx context.Context, tx *sql.Tx, run func(*sql.Tx) error) error {
	defer tx.Rollback()
	var err error
	// Fail fast on busy journal rows. SET LOCAL cannot leak to pooled sessions.
	if _, err = tx.ExecContext(ctx, "SET LOCAL lock_timeout = '50ms'"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "SET LOCAL statement_timeout = '2s'"); err != nil {
		return err
	}
	if err = run(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (p *PostgresWorkloadStore) backfillControllerHistory(ctx context.Context, batchSize int) error {
	return p.historyTransaction(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, "WITH batch AS (SELECT id FROM node_commands WHERE command IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED) UPDATE node_commands c SET body=c.body FROM batch WHERE c.id=batch.id", batchSize)
		return err
	})
}

// Recheck direct state and fresh one-level links in DELETE's own snapshot.
// The expensive reader evidence selection is never repeated here. New successful
// samples can only make a prior sample less necessary; prior anchors stay kept.
func deleteControllerHistoryCandidates(ctx context.Context, tx *sql.Tx, now time.Time, table, kind string, ids []string) (int64, error) {
	direct := "NOT COALESCE(" + unsettledCommandSQL + ",false) AND expires_at < $1"
	extra := "AND NOT EXISTS(SELECT 1 FROM live_commands u WHERE u.id=c.body->>'reconciles_command_id')"
	args := []any{now, kind, ids}
	if kind == "transition" {
		args = append(args, now.Add(-FleetHistoryWindow))
		direct = "NOT COALESCE(" + protectedTransitionSQL + ",false) AND (finished_at IS NULL OR finished_at < $4)"
		extra = `AND NOT EXISTS(SELECT 1 FROM accelerator_leases l WHERE l.accelerator_id=c.body->>'lease_origin_accelerator_id'
 AND l.workload_id=c.body->>'lease_origin_workload_id' AND l.fencing_token=COALESCE((c.body->>'lease_origin_fencing_token')::bigint,0) AND l.expires_at >= $1)`
	}
	q := controllerHistoryReferencesSQL() + " DELETE FROM " + table + " c WHERE id = ANY($3::text[]) AND " + direct +
		" AND NOT EXISTS(SELECT 1 FROM pg_temp.controller_history_kept k WHERE k.kind=$2 AND k.id=c.id)" +
		" AND NOT EXISTS(SELECT 1 FROM live_refs r WHERE r.ref=c.id OR r.ref=c.idempotency_key) " + extra
	res, err := tx.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}
