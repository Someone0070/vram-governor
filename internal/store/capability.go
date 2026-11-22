package store

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"vram-governor/internal/capability"
)

// Full-history capability walks were re-read and re-decoded on every
// scheduling pass (load estimates per card x model, progress reclaim): ~28%
// of controller CPU with a deep queue, and 5 s dispatch passes (2026-11-22).
// A whole-history walk is cached briefly; any append invalidates it.
const capabilityWalkTTL = 15 * time.Second

var capabilityGeneration atomic.Int64

type capabilityWalkKey struct {
	store                   CapabilityStore
	identity, cardSet, kind string
}

type capabilityWalkEntry struct {
	at         time.Time
	generation int64
	records    []capability.Record
}

var capabilityWalks = struct {
	sync.Mutex
	entries map[capabilityWalkKey]capabilityWalkEntry
}{entries: make(map[capabilityWalkKey]capabilityWalkEntry)}

type CapabilityQuery struct {
	Identity string
	CardSet  string
	Kind     string
	Since    time.Time
	After    int64
	Limit    int
}
type CapabilityStore interface {
	AppendCapability(context.Context, capability.Record) error
	ListCapability(context.Context, CapabilityQuery) ([]capability.Record, error)
}

func capabilityLimit(n int) int {
	if n < 1 || n > 1000 {
		return 1000
	}
	return n
}
func validateCapability(r capability.Record) error {
	if r.ID == "" || r.At.IsZero() {
		return fmt.Errorf("capability id and time required")
	}
	if r.Kind == "load" && r.Load != nil && r.Speed == nil {
		if r.Load.Model == "" || len(r.Load.Cards) == 0 {
			return fmt.Errorf("capability model and cards required")
		}
		_, err := json.Marshal(r)
		return err
	}
	if r.Kind == "speed" && r.Speed != nil && r.Load == nil && r.Score == nil {
		if r.Speed.TargetID == "" || r.Speed.Concurrency < 1 {
			return fmt.Errorf("capability target and concurrency required")
		}
		_, err := json.Marshal(r)
		return err
	}
	return fmt.Errorf("invalid capability record")
}
func copyCapability(r capability.Record) capability.Record {
	b, _ := json.Marshal(r)
	var c capability.Record
	_ = json.Unmarshal(b, &c)
	return c
}
func (m *MemoryStore) AppendCapability(ctx context.Context, r capability.Record) error {
	defer capabilityGeneration.Add(1)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateCapability(r); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, existing := range m.capabilityRecords {
		if existing.ID == r.ID {
			return nil
		}
	}
	r.Sequence = int64(len(m.capabilityRecords) + 1)
	m.capabilityRecords = append(m.capabilityRecords, copyCapability(r))
	return nil
}
func (m *MemoryStore) ListCapability(ctx context.Context, q CapabilityQuery) ([]capability.Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := []capability.Record{}
	for _, r := range m.capabilityRecords {
		if r.Sequence <= q.After || (!q.Since.IsZero() && r.At.Before(q.Since)) || (q.Kind != "" && r.Kind != q.Kind) {
			continue
		}
		if q.Identity != "" && (r.Load == nil || r.Load.Identity.Key() != q.Identity) {
			continue
		}
		if q.CardSet != "" && (r.Load == nil || capability.CardKey(r.Load.Cards) != q.CardSet) {
			continue
		}
		out = append(out, copyCapability(r))
		if len(out) == capabilityLimit(q.Limit) {
			break
		}
	}
	return out, nil
}
func (p *PostgresWorkloadStore) AppendCapability(ctx context.Context, r capability.Record) error {
	defer capabilityGeneration.Add(1)
	if err := validateCapability(r); err != nil {
		return err
	}
	r.Sequence = 0
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	identity, cards := "", ""
	if r.Load != nil {
		identity = r.Load.Identity.Key()
		cards = capability.CardKey(r.Load.Cards)
	}
	_, err = p.db.ExecContext(ctx, `INSERT INTO capability_observations(id,observed_at,kind,model_identity,card_set,body) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(id) DO NOTHING`, r.ID, r.At, r.Kind, identity, cards, b)
	return err
}
func (p *PostgresWorkloadStore) ListCapability(ctx context.Context, q CapabilityQuery) ([]capability.Record, error) {
	rows, err := p.db.QueryContext(ctx, `SELECT sequence,body FROM capability_observations WHERE sequence>$1 AND ($2='' OR model_identity=$2) AND ($3='' OR card_set=$3) AND ($4='' OR kind=$4) AND observed_at >= $5 ORDER BY sequence LIMIT $6`, q.After, q.Identity, q.CardSet, q.Kind, q.Since, capabilityLimit(q.Limit))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []capability.Record{}
	for rows.Next() {
		var seq int64
		var b []byte
		if err := rows.Scan(&seq, &b); err != nil {
			return nil, err
		}
		var r capability.Record
		if err := json.Unmarshal(b, &r); err != nil {
			return nil, err
		}
		r.Sequence = seq
		out = append(out, r)
	}
	return out, rows.Err()
}

// WalkCapability pages without truncating history when a controller restarts.
func WalkCapability(ctx context.Context, s CapabilityStore, q CapabilityQuery, visit func(capability.Record)) error {
	if !q.Since.IsZero() || q.After != 0 {
		return walkCapability(ctx, s, q, visit)
	}
	key := capabilityWalkKey{store: s, identity: q.Identity, cardSet: q.CardSet, kind: q.Kind}
	generation := capabilityGeneration.Load()
	capabilityWalks.Lock()
	entry, ok := capabilityWalks.entries[key]
	capabilityWalks.Unlock()
	if !ok || entry.generation != generation || time.Since(entry.at) > capabilityWalkTTL {
		var records []capability.Record
		if err := walkCapability(ctx, s, q, func(r capability.Record) { records = append(records, r) }); err != nil {
			return err
		}
		entry = capabilityWalkEntry{at: time.Now(), generation: generation, records: records}
		capabilityWalks.Lock()
		if len(capabilityWalks.entries) > 256 {
			capabilityWalks.entries = make(map[capabilityWalkKey]capabilityWalkEntry)
		}
		capabilityWalks.entries[key] = entry
		capabilityWalks.Unlock()
	}
	for _, r := range entry.records {
		visit(r)
	}
	return nil
}

func walkCapability(ctx context.Context, s CapabilityStore, q CapabilityQuery, visit func(capability.Record)) error {
	q.Limit = 1000
	for {
		rows, err := s.ListCapability(ctx, q)
		if err != nil {
			return err
		}
		for _, r := range rows {
			visit(r)
			q.After = r.Sequence
		}
		if len(rows) < q.Limit {
			return nil
		}
	}
}
