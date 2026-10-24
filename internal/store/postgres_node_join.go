package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func (p *PostgresWorkloadStore) CreateNodeJoinCode(ctx context.Context, v *NodeJoinCode) error {
	created := v.CreatedAt
	if created.IsZero() {
		created = time.Now().UTC()
	}
	_, e := p.db.ExecContext(ctx, `INSERT INTO node_join_codes(code_hash,cert_sha256,code_prefix,expires_at,created_at) VALUES($1,$2,$3,$4,$5)`, v.Hash, v.CertSHA256, v.CodePrefix, v.ExpiresAt, created)
	var pgError *pgconn.PgError
	if errors.As(e, &pgError) && pgError.Code == "23505" {
		return ErrAlreadyExists
	}
	return e
}
func (p *PostgresWorkloadStore) ListNodeJoinCodes(ctx context.Context) ([]NodeJoinCode, error) {
	rows, e := p.db.QueryContext(ctx, `SELECT code_hash,cert_sha256,COALESCE(code_prefix,''),expires_at,used_at,revoked_at,failure_count,created_at,COALESCE(used_node_id,'') FROM node_join_codes ORDER BY created_at DESC`)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []NodeJoinCode{}
	for rows.Next() {
		var v NodeJoinCode
		var u, r sql.NullTime
		if e = rows.Scan(&v.Hash, &v.CertSHA256, &v.CodePrefix, &v.ExpiresAt, &u, &r, &v.Failures, &v.CreatedAt, &v.UsedNodeID); e != nil {
			return nil, e
		}
		if u.Valid {
			v.UsedAt = &u.Time
		}
		if r.Valid {
			v.RevokedAt = &r.Time
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
func (p *PostgresWorkloadStore) RevokeNodeJoinCode(ctx context.Context, h string, now time.Time) error {
	res, e := p.db.ExecContext(ctx, `UPDATE node_join_codes SET revoked_at=$2 WHERE code_hash=$1 AND revoked_at IS NULL AND used_at IS NULL`, h, now)
	if e != nil {
		return e
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return ErrNotFound
	}
	return nil
}
func (p *PostgresWorkloadStore) ConsumeNodeJoinCode(ctx context.Context, h string, nodeID string, now time.Time) (*NodeJoinCode, error) {
	var v NodeJoinCode
	e := p.db.QueryRowContext(ctx, `UPDATE node_join_codes SET used_at=$2,used_node_id=$3 WHERE code_hash=$1 AND used_at IS NULL AND revoked_at IS NULL AND expires_at > $2 RETURNING code_hash,cert_sha256,COALESCE(code_prefix,''),expires_at,used_at,revoked_at,failure_count,created_at,COALESCE(used_node_id,'')`, h, now, nodeID).Scan(&v.Hash, &v.CertSHA256, &v.CodePrefix, &v.ExpiresAt, &v.UsedAt, &v.RevokedAt, &v.Failures, &v.CreatedAt, &v.UsedNodeID)
	if e == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	return &v, e
}
func (p *PostgresWorkloadStore) RecordNodeJoinFailure(ctx context.Context, key string, threshold int, now, lockUntil time.Time) (int, error) {
	var count int
	e := p.db.QueryRowContext(ctx, `INSERT INTO node_join_failures(failure_key,failure_count,locked_until) VALUES($1,1,CASE WHEN $2 <= 1 THEN $3 ELSE NULL END) ON CONFLICT(failure_key) DO UPDATE SET failure_count=LEAST(node_join_failures.failure_count+1,$2),locked_until=CASE WHEN node_join_failures.failure_count+1 >= $2 THEN $3 ELSE node_join_failures.locked_until END RETURNING failure_count`, key, threshold, lockUntil).Scan(&count)
	_ = now
	return count, e
}
func (p *PostgresWorkloadStore) NodeJoinLocked(ctx context.Context, key string, now time.Time) (bool, error) {
	var locked bool
	e := p.db.QueryRowContext(ctx, `SELECT COALESCE(locked_until > $2,FALSE) FROM node_join_failures WHERE failure_key=$1`, key, now).Scan(&locked)
	if e == sql.ErrNoRows {
		return false, nil
	}
	return locked, e
}

func (p *PostgresWorkloadStore) AllocateNodeRuntimeTunnelRange(ctx context.Context, nodeID string) (NodeRuntimeTunnelRange, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return NodeRuntimeTunnelRange{}, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(482719302)`); err != nil {
		return NodeRuntimeTunnelRange{}, err
	}
	var allocated NodeRuntimeTunnelRange
	err = tx.QueryRowContext(ctx, `SELECT port_start,port_end FROM node_runtime_tunnel_ranges WHERE node_id=$1`, nodeID).Scan(&allocated.Start, &allocated.End)
	if err == nil {
		return allocated, tx.Commit()
	}
	if err != sql.ErrNoRows {
		return NodeRuntimeTunnelRange{}, err
	}
	var maxEnd sql.NullInt64
	if err = tx.QueryRowContext(ctx, `SELECT MAX(port_end) FROM node_runtime_tunnel_ranges`).Scan(&maxEnd); err != nil {
		return NodeRuntimeTunnelRange{}, err
	}
	start := 9500
	if maxEnd.Valid && int(maxEnd.Int64)+1 > start {
		start = int(maxEnd.Int64) + 1
	}
	allocated = NodeRuntimeTunnelRange{Start: start, End: start + 14}
	if allocated.End > 65535 {
		return NodeRuntimeTunnelRange{}, ErrNodeTunnelRangeExhausted
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO node_runtime_tunnel_ranges(node_id,port_start,port_end) VALUES($1,$2,$3)`, nodeID, allocated.Start, allocated.End); err != nil {
		return NodeRuntimeTunnelRange{}, err
	}
	return allocated, tx.Commit()
}
