package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// AcceleratorModels records the model allowlist for one physical accelerator.
// An empty Models slice means that any model may use the accelerator.
type AcceleratorModels struct {
	AcceleratorID string    `json:"accelerator_id"`
	Models        []string  `json:"models"`
	SetBy         string    `json:"set_by"`
	SetAt         time.Time `json:"set_at"`
}

// AcceleratorModelsStore is optional to preserve compatibility with narrow
// embedders that provide only workload persistence.
type AcceleratorModelsStore interface {
	GetAcceleratorModels(context.Context, string) (*AcceleratorModels, error)
	ListAcceleratorModels(context.Context) ([]*AcceleratorModels, error)
	PutAcceleratorModels(context.Context, *AcceleratorModels, string) (*AcceleratorModels, error)
}

func cloneAcceleratorModels(row *AcceleratorModels) *AcceleratorModels {
	if row == nil {
		return nil
	}
	copy := *row
	copy.Models = append([]string{}, row.Models...)
	return &copy
}

func prepareAcceleratorModels(row *AcceleratorModels) (*AcceleratorModels, error) {
	if row == nil || strings.TrimSpace(row.AcceleratorID) == "" {
		return nil, errors.New("accelerator_id is required")
	}
	if strings.TrimSpace(row.SetBy) == "" {
		return nil, errors.New("set_by is required")
	}
	if len(row.Models) > 64 {
		return nil, errors.New("models must contain at most 64 entries")
	}
	prepared := cloneAcceleratorModels(row)
	seen := make(map[string]struct{}, len(prepared.Models))
	for _, model := range prepared.Models {
		if strings.TrimSpace(model) == "" || utf8.RuneCountInString(model) > 200 {
			return nil, errors.New("models must contain non-empty strings of at most 200 characters")
		}
		if _, ok := seen[model]; ok {
			return nil, fmt.Errorf("models must be unique")
		}
		seen[model] = struct{}{}
	}
	return prepared, nil
}

func (m *MemoryStore) GetAcceleratorModels(_ context.Context, id string) (*AcceleratorModels, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	row := m.acceleratorModels[id]
	if row == nil {
		return nil, ErrNotFound
	}
	return cloneAcceleratorModels(row), nil
}

func (m *MemoryStore) ListAcceleratorModels(_ context.Context) ([]*AcceleratorModels, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*AcceleratorModels, 0, len(m.acceleratorModels))
	for _, row := range m.acceleratorModels {
		out = append(out, cloneAcceleratorModels(row))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AcceleratorID < out[j].AcceleratorID })
	return out, nil
}

func (m *MemoryStore) PutAcceleratorModels(_ context.Context, row *AcceleratorModels, key string) (*AcceleratorModels, error) {
	prepared, err := prepareAcceleratorModels(row)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if key != "" {
		if previous := m.acceleratorModelKeys[key]; previous != nil {
			if previous.AcceleratorID != prepared.AcceleratorID || previous.SetBy != prepared.SetBy || !equalStrings(previous.Models, prepared.Models) {
				return nil, fmt.Errorf("idempotency key reused with different accelerator models")
			}
			return cloneAcceleratorModels(previous), nil
		}
	}
	if prepared.SetAt.IsZero() {
		prepared.SetAt = time.Now().UTC()
	}
	m.acceleratorModels[prepared.AcceleratorID] = cloneAcceleratorModels(prepared)
	if key != "" {
		m.acceleratorModelKeys[key] = cloneAcceleratorModels(prepared)
	}
	return cloneAcceleratorModels(prepared), nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (p *PostgresWorkloadStore) GetAcceleratorModels(ctx context.Context, id string) (*AcceleratorModels, error) {
	var row AcceleratorModels
	var models []byte
	err := p.db.QueryRowContext(ctx, `SELECT accelerator_id,models,set_by,set_at FROM accelerator_models WHERE accelerator_id=$1`, id).Scan(&row.AcceleratorID, &models, &row.SetBy, &row.SetAt)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(models, &row.Models); err != nil {
		return nil, err
	}
	if row.Models == nil {
		row.Models = []string{}
	}
	return &row, nil
}

func (p *PostgresWorkloadStore) ListAcceleratorModels(ctx context.Context) ([]*AcceleratorModels, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT accelerator_id,models,set_by,set_at FROM accelerator_models ORDER BY accelerator_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*AcceleratorModels
	for rows.Next() {
		var row AcceleratorModels
		var models []byte
		if err := rows.Scan(&row.AcceleratorID, &models, &row.SetBy, &row.SetAt); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(models, &row.Models); err != nil {
			return nil, err
		}
		if row.Models == nil {
			row.Models = []string{}
		}
		out = append(out, &row)
	}
	return out, rows.Err()
}

func (p *PostgresWorkloadStore) PutAcceleratorModels(ctx context.Context, row *AcceleratorModels, key string) (*AcceleratorModels, error) {
	prepared, err := prepareAcceleratorModels(row)
	if err != nil {
		return nil, err
	}
	if prepared.SetAt.IsZero() {
		prepared.SetAt = time.Now().UTC()
	}
	encoded, err := json.Marshal(prepared.Models)
	if err != nil {
		return nil, err
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if key != "" {
		result, insertErr := tx.ExecContext(ctx, `INSERT INTO accelerator_model_idempotency(idempotency_key,accelerator_id,models,set_by,set_at) VALUES($1,$2,$3,$4,$5) ON CONFLICT(idempotency_key) DO NOTHING`, key, prepared.AcceleratorID, encoded, prepared.SetBy, prepared.SetAt)
		if insertErr != nil {
			return nil, insertErr
		}
		inserted, countErr := result.RowsAffected()
		if countErr != nil {
			return nil, countErr
		}
		if inserted == 0 {
			var previous AcceleratorModels
			var oldModels []byte
			err = tx.QueryRowContext(ctx, `SELECT accelerator_id,models,set_by,set_at FROM accelerator_model_idempotency WHERE idempotency_key=$1`, key).Scan(&previous.AcceleratorID, &oldModels, &previous.SetBy, &previous.SetAt)
			if err != nil {
				return nil, err
			}
			if err := json.Unmarshal(oldModels, &previous.Models); err != nil {
				return nil, err
			}
			if previous.AcceleratorID != prepared.AcceleratorID || previous.SetBy != prepared.SetBy || !equalStrings(previous.Models, prepared.Models) {
				return nil, fmt.Errorf("idempotency key reused with different accelerator models")
			}
			return &previous, nil
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO accelerator_models(accelerator_id,models,set_by,set_at,idempotency_key) VALUES($1,$2,$3,$4,$5) ON CONFLICT(accelerator_id) DO UPDATE SET models=EXCLUDED.models,set_by=EXCLUDED.set_by,set_at=EXCLUDED.set_at,idempotency_key=EXCLUDED.idempotency_key`, prepared.AcceleratorID, encoded, prepared.SetBy, prepared.SetAt, key)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return cloneAcceleratorModels(prepared), nil
}
