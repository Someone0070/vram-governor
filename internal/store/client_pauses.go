package store

import (
	"context"
	"errors"
	"sort"
	"time"
)

type ClientPause struct {
	PrincipalID string
	PausedUntil *time.Time
	SetBy       string
	SetAt       time.Time
	Reason      string
}

type ClientPauseStore interface {
	ListClientPauses(context.Context) ([]ClientPause, error)
	// PutClientPause returns false on a replay. The request hash represents the
	// original input, before a relative duration is converted to a timestamp.
	PutClientPause(ctx context.Context, pause ClientPause, key, requestHash string) (bool, error)
	DeleteClientPause(context.Context, string) error
}

var ErrClientPauseKeyConflict = errors.New("Idempotency-Key was already used for a different client pause")

func cloneClientPause(pause ClientPause) ClientPause {
	if pause.PausedUntil != nil {
		until := *pause.PausedUntil
		pause.PausedUntil = &until
	}
	return pause
}

func (m *MemoryStore) ListClientPauses(ctx context.Context) ([]ClientPause, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]ClientPause, 0, len(m.clientPauses))
	for _, pause := range m.clientPauses {
		out = append(out, cloneClientPause(pause))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].PrincipalID < out[j].PrincipalID })
	return out, nil
}

func (m *MemoryStore) PutClientPause(ctx context.Context, pause ClientPause, key, requestHash string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if key != "" {
		if previous, ok := m.clientPauseKeys[key]; ok {
			if previous != requestHash {
				return false, ErrClientPauseKeyConflict
			}
			return false, nil
		}
		m.clientPauseKeys[key] = requestHash
	}
	m.clientPauses[pause.PrincipalID] = cloneClientPause(pause)
	return true, nil
}

func (m *MemoryStore) DeleteClientPause(ctx context.Context, principal string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.clientPauses, principal)
	return nil
}

func (p *PostgresWorkloadStore) ListClientPauses(ctx context.Context) ([]ClientPause, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT principal_id, paused_until, set_by, set_at, reason FROM client_pauses ORDER BY principal_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]ClientPause, 0)
	for rows.Next() {
		var pause ClientPause
		if err := rows.Scan(&pause.PrincipalID, &pause.PausedUntil, &pause.SetBy, &pause.SetAt, &pause.Reason); err != nil {
			return nil, err
		}
		out = append(out, pause)
	}
	return out, rows.Err()
}

func (p *PostgresWorkloadStore) PutClientPause(ctx context.Context, pause ClientPause, key, requestHash string) (bool, error) {
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if key != "" {
		result, err := tx.ExecContext(ctx, `INSERT INTO client_pause_idempotency (idempotency_key, request_hash)
			VALUES ($1, $2) ON CONFLICT (idempotency_key) DO NOTHING`, key, requestHash)
		if err != nil {
			return false, err
		}
		inserted, err := result.RowsAffected()
		if err != nil {
			return false, err
		}
		if inserted == 0 {
			var previous string
			if err := tx.QueryRowContext(ctx, `SELECT request_hash FROM client_pause_idempotency WHERE idempotency_key=$1`, key).Scan(&previous); err != nil {
				return false, err
			}
			if previous != requestHash {
				return false, ErrClientPauseKeyConflict
			}
			return false, nil
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO client_pauses (principal_id, paused_until, set_by, set_at, reason)
		VALUES ($1, $2, $3, $4, $5) ON CONFLICT (principal_id) DO UPDATE
		SET paused_until=EXCLUDED.paused_until, set_by=EXCLUDED.set_by, set_at=EXCLUDED.set_at, reason=EXCLUDED.reason`,
		pause.PrincipalID, pause.PausedUntil, pause.SetBy, pause.SetAt, pause.Reason)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func (p *PostgresWorkloadStore) DeleteClientPause(ctx context.Context, principal string) error {
	_, err := p.db.ExecContext(ctx, `DELETE FROM client_pauses WHERE principal_id=$1`, principal)
	return err
}
