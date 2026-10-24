package store

import (
	"context"
	"database/sql"
)

func scanNodeSetupPlan(row interface{ Scan(...any) error }) (*NodeSetupPlan, error) {
	var value NodeSetupPlan
	err := row.Scan(&value.NodeID, &value.IdempotencyKey, &value.RequestDigest, &value.Issuer, &value.Body, &value.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	return &value, err
}

func (p *PostgresWorkloadStore) CreateNodeSetupPlan(ctx context.Context, value *NodeSetupPlan) (*NodeSetupPlan, bool, error) {
	row := p.db.QueryRowContext(ctx, `INSERT INTO node_setup_plans(node_id,idempotency_key,request_digest,issuer,body,created_at) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(node_id,idempotency_key) DO NOTHING RETURNING node_id,idempotency_key,request_digest,issuer,body,created_at`, value.NodeID, value.IdempotencyKey, value.RequestDigest, value.Issuer, value.Body, value.CreatedAt)
	stored, err := scanNodeSetupPlan(row)
	if err == nil {
		return stored, true, nil
	}
	if err != ErrNotFound {
		return nil, false, err
	}
	stored, err = scanNodeSetupPlan(p.db.QueryRowContext(ctx, `SELECT node_id,idempotency_key,request_digest,issuer,body,created_at FROM node_setup_plans WHERE node_id=$1 AND idempotency_key=$2`, value.NodeID, value.IdempotencyKey))
	return stored, false, err
}

func (p *PostgresWorkloadStore) GetLatestNodeSetupPlan(ctx context.Context, nodeID string) (*NodeSetupPlan, error) {
	return scanNodeSetupPlan(p.db.QueryRowContext(ctx, `SELECT node_id,idempotency_key,request_digest,issuer,body,created_at FROM node_setup_plans WHERE node_id=$1 ORDER BY created_at DESC,idempotency_key DESC LIMIT 1`, nodeID))
}

func (p *PostgresWorkloadStore) ListNodeSetupPlans(ctx context.Context, nodeID string, limit int) ([]*NodeSetupPlan, error) {
	if limit <= 0 {
		limit = 10
	}
	rows, err := p.db.QueryContext(ctx, `SELECT node_id,idempotency_key,request_digest,issuer,body,created_at FROM node_setup_plans WHERE node_id=$1 ORDER BY created_at DESC,idempotency_key DESC LIMIT $2`, nodeID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*NodeSetupPlan
	for rows.Next() {
		value, scanErr := scanNodeSetupPlan(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		out = append(out, value)
	}
	return out, rows.Err()
}
