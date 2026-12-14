package store

import (
	"context"
	"database/sql"
	"time"
)

func (p *PostgresWorkloadStore) UpsertCalibration(ctx context.Context, nodeID, runID string, started time.Time, finished *time.Time, outcome string, body []byte) error {
	_, err := p.db.ExecContext(ctx, `INSERT INTO node_calibrations(node_id,run_id,started_at,finished_at,outcome,body,updated_at) VALUES($1,$2,$3,$4,$5,$6,now()) ON CONFLICT(node_id,run_id) DO UPDATE SET finished_at=EXCLUDED.finished_at,outcome=EXCLUDED.outcome,body=EXCLUDED.body,updated_at=now()`, nodeID, runID, started, finished, outcome, body)
	if err != nil {
		return err
	}
	_, err = p.db.ExecContext(ctx, `DELETE FROM node_calibrations WHERE node_id=$1 AND run_id NOT IN (SELECT run_id FROM node_calibrations WHERE node_id=$1 ORDER BY started_at DESC LIMIT 20)`, nodeID)
	return err
}

func (p *PostgresWorkloadStore) ListCalibrations(ctx context.Context, nodeID string, limit int) ([][]byte, error) {
	if limit <= 0 || limit > 20 {
		limit = 20
	}
	rows, err := p.db.QueryContext(ctx, `SELECT body FROM node_calibrations WHERE node_id=$1 ORDER BY started_at DESC LIMIT $2`, nodeID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var reverse [][]byte
	for rows.Next() {
		var body []byte
		if err := rows.Scan(&body); err != nil {
			return nil, err
		}
		reverse = append(reverse, body)
	}
	if err := rows.Err(); err != nil && err != sql.ErrNoRows {
		return nil, err
	}
	result := make([][]byte, len(reverse))
	for i := range reverse {
		result[len(reverse)-1-i] = reverse[i]
	}
	return result, nil
}
