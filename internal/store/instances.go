package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
	"vram-governor/internal/domain"
)

type InstanceStore interface {
	CreateInstance(context.Context, domain.InstanceSpec) (*domain.ModelInstance, error)
	GetInstance(context.Context, string) (*domain.ModelInstance, error)
	ListInstances(context.Context) ([]*domain.ModelInstance, error)
	UpdateInstance(context.Context, *domain.ModelInstance, uint64) error
}

func copyInstance(v *domain.ModelInstance) *domain.ModelInstance {
	if v == nil {
		return nil
	}
	b, _ := json.Marshal(v)
	var out domain.ModelInstance
	_ = json.Unmarshal(b, &out)
	return &out
}
func newInstance(s domain.InstanceSpec, g uint64) *domain.ModelInstance {
	now := time.Now().UTC()
	id := s.InstanceID(g)
	return &domain.ModelInstance{ID: id, Generation: g, Revision: 1, Spec: s, NodeID: s.NodeID, State: "draining_cards", DesiredState: "running", CreatedAt: now, UpdatedAt: now, TargetID: s.NodeID + "-inst-" + id}
}
func (m *MemoryStore) CreateInstance(ctx context.Context, s domain.InstanceSpec) (*domain.ModelInstance, error) {
	if err := s.Validate(true); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.instances == nil {
		m.instances = map[string]*domain.ModelInstance{}
	}
	m.instanceGeneration++
	v := newInstance(s, m.instanceGeneration)
	m.instances[v.ID] = copyInstance(v)
	return v, nil
}
func (m *MemoryStore) GetInstance(ctx context.Context, id string) (*domain.ModelInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v := m.instances[id]
	if v == nil {
		return nil, ErrNotFound
	}
	return copyInstance(v), ctx.Err()
}
func (m *MemoryStore) ListInstances(ctx context.Context) ([]*domain.ModelInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []*domain.ModelInstance{}
	for _, v := range m.instances {
		out = append(out, copyInstance(v))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Generation < out[j].Generation })
	return out, ctx.Err()
}
func (m *MemoryStore) UpdateInstance(ctx context.Context, v *domain.ModelInstance, rev uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	old := m.instances[v.ID]
	if old == nil {
		return ErrNotFound
	}
	if old.Revision != rev || old.Spec.Hash() != v.Spec.Hash() || old.Generation != v.Generation {
		return fmt.Errorf("instance revision conflict")
	}
	v.Revision = rev + 1
	v.UpdatedAt = time.Now().UTC()
	m.instances[v.ID] = copyInstance(v)
	return nil
}
func (p *PostgresWorkloadStore) CreateInstance(ctx context.Context, s domain.InstanceSpec) (*domain.ModelInstance, error) {
	if err := s.Validate(true); err != nil {
		return nil, err
	}
	var g uint64
	if err := p.db.QueryRowContext(ctx, "SELECT nextval('model_instance_generation')").Scan(&g); err != nil {
		return nil, err
	}
	v := newInstance(s, g)
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	_, err = p.db.ExecContext(ctx, "INSERT INTO model_instances(id,node_id,spec,state,created_at,updated_at,last_error,revision,body) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)", v.ID, v.NodeID, mustInstanceSpec(s), v.State, v.CreatedAt, v.UpdatedAt, v.LastError, v.Revision, b)
	return v, err
}
func mustInstanceSpec(s domain.InstanceSpec) []byte { b, _ := json.Marshal(s); return b }
func (p *PostgresWorkloadStore) GetInstance(ctx context.Context, id string) (*domain.ModelInstance, error) {
	var b []byte
	err := p.db.QueryRowContext(ctx, "SELECT body FROM model_instances WHERE id=$1", id).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var v domain.ModelInstance
	err = json.Unmarshal(b, &v)
	return &v, err
}
func (p *PostgresWorkloadStore) ListInstances(ctx context.Context) ([]*domain.ModelInstance, error) {
	rows, err := p.db.QueryContext(ctx, "SELECT body FROM model_instances ORDER BY created_at,id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*domain.ModelInstance{}
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		var v domain.ModelInstance
		if err := json.Unmarshal(b, &v); err != nil {
			return nil, err
		}
		out = append(out, &v)
	}
	return out, rows.Err()
}
func (p *PostgresWorkloadStore) UpdateInstance(ctx context.Context, v *domain.ModelInstance, rev uint64) error {
	next := *v
	next.Revision = rev + 1
	next.UpdatedAt = time.Now().UTC()
	b, err := json.Marshal(next)
	if err != nil {
		return err
	}
	r, err := p.db.ExecContext(ctx, "UPDATE model_instances SET state=$1,updated_at=$2,last_error=$3,revision=$4,body=$5 WHERE id=$6 AND revision=$7 AND spec=$8::jsonb", next.State, next.UpdatedAt, next.LastError, next.Revision, b, next.ID, rev, mustInstanceSpec(next.Spec))
	if err != nil {
		return err
	}
	n, err := r.RowsAffected()
	if err == nil && n != 1 {
		return fmt.Errorf("instance revision conflict")
	}
	if err == nil {
		*v = next
	}
	return err
}
