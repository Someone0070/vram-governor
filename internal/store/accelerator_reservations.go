package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// AcceleratorReservation records the workload class allowed to use a card.
// ReservedFor is "none" when the card is unreserved.
type AcceleratorReservation struct {
	AcceleratorID string    `json:"accelerator_id"`
	Uses          []string  `json:"uses"`
	ReservedFor   string    `json:"reserved_for"`
	SetBy         string    `json:"set_by"`
	SetAt         time.Time `json:"set_at"`
}

// AcceleratorReservationStore is optional to preserve compatibility with
// narrow embedders that provide only workload persistence.
type AcceleratorReservationStore interface {
	GetAcceleratorReservation(context.Context, string) (*AcceleratorReservation, error)
	ListAcceleratorReservations(context.Context) ([]*AcceleratorReservation, error)
	PutAcceleratorReservation(context.Context, *AcceleratorReservation, string) (*AcceleratorReservation, error)
}

func validateAcceleratorReservation(row *AcceleratorReservation) error {
	if row == nil || strings.TrimSpace(row.AcceleratorID) == "" {
		return errors.New("accelerator_id is required")
	}
	if strings.TrimSpace(row.SetBy) == "" {
		return errors.New("set_by is required")
	}
	return nil
}

func prepareAcceleratorReservation(row *AcceleratorReservation) (*AcceleratorReservation, error) {
	prepared := cloneAcceleratorReservation(row)
	if prepared != nil {
		prepared.AcceleratorID = strings.TrimSpace(prepared.AcceleratorID)
		prepared.SetBy = strings.TrimSpace(prepared.SetBy)
		if prepared.Uses == nil {
			legacy := strings.ToLower(strings.TrimSpace(prepared.ReservedFor))
			switch legacy {
			case "", "none":
				prepared.Uses = []string{}
			case "comfy", "llm", "mining":
				prepared.Uses = []string{legacy}
			default:
				return nil, fmt.Errorf("reserved_for must be none, comfy, llm, or mining")
			}
		}
		uses := make(map[string]bool, len(prepared.Uses))
		for _, use := range prepared.Uses {
			use = strings.ToLower(strings.TrimSpace(use))
			switch use {
			case "llm", "comfy", "speech", "mining":
			default:
				return nil, fmt.Errorf("uses must contain only llm, comfy, speech, or mining")
			}
			uses[use] = true
		}
		prepared.Uses = prepared.Uses[:0]
		for use := range uses {
			prepared.Uses = append(prepared.Uses, use)
		}
		sort.Strings(prepared.Uses)
		prepared.ReservedFor = deriveReservedFor(prepared.Uses)
	}
	if err := validateAcceleratorReservation(prepared); err != nil {
		return nil, err
	}
	return prepared, nil
}

func cloneAcceleratorReservation(row *AcceleratorReservation) *AcceleratorReservation {
	if row == nil {
		return nil
	}
	copy := *row
	if row.Uses != nil {
		copy.Uses = append([]string{}, row.Uses...)
	}
	return &copy
}

func deriveReservedFor(uses []string) string {
	for _, use := range uses {
		if use == "llm" {
			return "llm"
		}
	}
	for _, use := range uses {
		if use == "comfy" {
			return "comfy"
		}
	}
	if len(uses) == 0 {
		return "none"
	}
	return "mining"
}

func (m *MemoryStore) GetAcceleratorReservation(_ context.Context, id string) (*AcceleratorReservation, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	row := m.acceleratorReservations[id]
	if row == nil {
		return nil, ErrNotFound
	}
	return cloneAcceleratorReservation(row), nil
}
func (m *MemoryStore) ListAcceleratorReservations(_ context.Context) ([]*AcceleratorReservation, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*AcceleratorReservation, 0, len(m.acceleratorReservations))
	for _, row := range m.acceleratorReservations {
		out = append(out, cloneAcceleratorReservation(row))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].AcceleratorID < out[j].AcceleratorID })
	return out, nil
}

func (m *MemoryStore) PutAcceleratorReservation(_ context.Context, row *AcceleratorReservation, key string) (*AcceleratorReservation, error) {
	prepared, err := prepareAcceleratorReservation(row)
	if err != nil {
		return nil, err
	}
	row = prepared
	m.mu.Lock()
	defer m.mu.Unlock()
	if key != "" {
		if previous := m.acceleratorReservationKeys[key]; previous != nil {
			if previous.AcceleratorID != row.AcceleratorID || !equalStrings(previous.Uses, row.Uses) || previous.SetBy != row.SetBy {
				return nil, fmt.Errorf("idempotency key reused with different reservation")
			}
			return cloneAcceleratorReservation(previous), nil
		}
	}
	copy := cloneAcceleratorReservation(row)
	if copy.SetAt.IsZero() {
		copy.SetAt = time.Now().UTC()
	}
	m.acceleratorReservations[copy.AcceleratorID] = copy
	if key != "" {
		m.acceleratorReservationKeys[key] = cloneAcceleratorReservation(copy)
	}
	return cloneAcceleratorReservation(copy), nil
}

func (p *PostgresWorkloadStore) GetAcceleratorReservation(ctx context.Context, id string) (*AcceleratorReservation, error) {
	var row AcceleratorReservation
	err := p.db.QueryRowContext(ctx, `SELECT accelerator_id,array_to_string(uses, ','),reserved_for,set_by,set_at FROM accelerator_reservations WHERE accelerator_id=$1`, id).Scan(&row.AcceleratorID, (*usesColumn)(&row.Uses), &row.ReservedFor, &row.SetBy, &row.SetAt)
	if err == sql.ErrNoRows {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func (p *PostgresWorkloadStore) ListAcceleratorReservations(ctx context.Context) ([]*AcceleratorReservation, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT accelerator_id,array_to_string(uses, ','),reserved_for,set_by,set_at FROM accelerator_reservations ORDER BY accelerator_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*AcceleratorReservation
	for rows.Next() {
		var row AcceleratorReservation
		if err := rows.Scan(&row.AcceleratorID, (*usesColumn)(&row.Uses), &row.ReservedFor, &row.SetBy, &row.SetAt); err != nil {
			return nil, err
		}
		out = append(out, &row)
	}
	return out, rows.Err()
}

func (p *PostgresWorkloadStore) PutAcceleratorReservation(ctx context.Context, row *AcceleratorReservation, key string) (*AcceleratorReservation, error) {
	prepared, err := prepareAcceleratorReservation(row)
	if err != nil {
		return nil, err
	}
	row = prepared
	if row.SetAt.IsZero() {
		row = cloneAcceleratorReservation(row)
		row.SetAt = time.Now().UTC()
	}
	tx, err := p.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if key != "" {
		result, insertErr := tx.ExecContext(ctx, `INSERT INTO accelerator_reservation_idempotency(idempotency_key,accelerator_id,uses,reserved_for,set_by,set_at) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(idempotency_key) DO NOTHING`, key, row.AcceleratorID, row.Uses, row.ReservedFor, row.SetBy, row.SetAt)
		if insertErr != nil {
			return nil, insertErr
		}
		inserted, countErr := result.RowsAffected()
		if countErr != nil {
			return nil, countErr
		}
		if inserted == 0 {
			var old AcceleratorReservation
			err = tx.QueryRowContext(ctx, `SELECT accelerator_id,array_to_string(uses, ','),reserved_for,set_by,set_at FROM accelerator_reservation_idempotency WHERE idempotency_key=$1`, key).Scan(&old.AcceleratorID, (*usesColumn)(&old.Uses), &old.ReservedFor, &old.SetBy, &old.SetAt)
			if err != nil {
				return nil, err
			}
			if old.AcceleratorID != row.AcceleratorID || !equalStrings(old.Uses, row.Uses) || old.SetBy != row.SetBy {
				return nil, fmt.Errorf("idempotency key reused with different reservation")
			}
			return &old, nil
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO accelerator_reservations(accelerator_id,uses,reserved_for,set_by,set_at,idempotency_key) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(accelerator_id) DO UPDATE SET uses=EXCLUDED.uses,reserved_for=EXCLUDED.reserved_for,set_by=EXCLUDED.set_by,set_at=EXCLUDED.set_at,idempotency_key=EXCLUDED.idempotency_key`, row.AcceleratorID, row.Uses, row.ReservedFor, row.SetBy, row.SetAt, key)
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return cloneAcceleratorReservation(row), nil
}

// usesColumn scans array_to_string(uses, ','): the pgx database/sql driver
// cannot scan a text[] column into []string ("unsupported Scan, storing
// driver.Value type string"), which would have left every reservation
// unreadable in production while the memory-store tests passed.
type usesColumn []string

func (u *usesColumn) Scan(src any) error {
	var text string
	switch v := src.(type) {
	case nil:
		*u = []string{}
		return nil
	case string:
		text = v
	case []byte:
		text = string(v)
	default:
		return fmt.Errorf("uses: unexpected %T", src)
	}
	out := []string{}
	for _, part := range strings.Split(text, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	*u = out
	return nil
}
