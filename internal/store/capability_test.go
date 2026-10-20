package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"vram-governor/internal/capability"
)

type capabilityPGState struct {
	mu      sync.Mutex
	rows    []capability.Record
	queries []string
}

var capabilityPGStates sync.Map
var capabilityPGID atomic.Uint64

type capabilityPGDriver struct{}

func (capabilityPGDriver) Open(name string) (driver.Conn, error) {
	s, ok := capabilityPGStates.Load(name)
	if !ok {
		return nil, fmt.Errorf("unknown database")
	}
	return &capabilityPGConn{s.(*capabilityPGState)}, nil
}

type capabilityPGConn struct{ s *capabilityPGState }

func (*capabilityPGConn) Prepare(string) (driver.Stmt, error) { return nil, fmt.Errorf("unsupported") }
func (*capabilityPGConn) Close() error                        { return nil }
func (*capabilityPGConn) Begin() (driver.Tx, error)           { return nil, fmt.Errorf("unsupported") }
func (c *capabilityPGConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.queries = append(c.s.queries, q)
	if !strings.HasPrefix(q, "INSERT INTO capability_observations(") || !strings.Contains(q, "ON CONFLICT(id) DO NOTHING") {
		return nil, fmt.Errorf("unexpected SQL %s", q)
	}
	var r capability.Record
	if err := json.Unmarshal(args[5].Value.([]byte), &r); err != nil {
		return nil, err
	}
	for _, row := range c.s.rows {
		if row.ID == r.ID {
			return driver.RowsAffected(0), nil
		}
	}
	if args[0].Value != r.ID || args[2].Value != r.Kind {
		return nil, fmt.Errorf("index metadata mismatch")
	}
	if r.Load != nil && (args[3].Value != r.Load.Identity.Key() || args[4].Value != capability.CardKey(r.Load.Cards)) {
		return nil, fmt.Errorf("identity index mismatch")
	}
	r.Sequence = int64(len(c.s.rows) + 1)
	c.s.rows = append(c.s.rows, r)
	return driver.RowsAffected(1), nil
}
func (c *capabilityPGConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	c.s.queries = append(c.s.queries, q)
	for _, fragment := range []string{"sequence>$1", "model_identity=$2", "card_set=$3", "kind=$4", "observed_at >= $5", "ORDER BY sequence LIMIT $6"} {
		if !strings.Contains(q, fragment) {
			return nil, fmt.Errorf("missing SQL predicate %s", fragment)
		}
	}
	after := args[0].Value.(int64)
	identity := args[1].Value.(string)
	cards := args[2].Value.(string)
	kind := args[3].Value.(string)
	since := args[4].Value.(time.Time)
	limit := args[5].Value.(int64)
	out := &capabilityPGRows{}
	for _, r := range c.s.rows {
		if r.Sequence <= after || r.At.Before(since) || (kind != "" && kind != r.Kind) {
			continue
		}
		if identity != "" && (r.Load == nil || r.Load.Identity.Key() != identity) {
			continue
		}
		if cards != "" && (r.Load == nil || capability.CardKey(r.Load.Cards) != cards) {
			continue
		}
		body, _ := json.Marshal(r)
		out.values = append(out.values, []driver.Value{r.Sequence, body})
		if int64(len(out.values)) >= limit {
			break
		}
	}
	return out, nil
}

type capabilityPGRows struct{ values [][]driver.Value }

func (*capabilityPGRows) Columns() []string { return []string{"sequence", "body"} }
func (*capabilityPGRows) Close() error      { return nil }
func (r *capabilityPGRows) Next(v []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}
	copy(v, r.values[0])
	r.values = r.values[1:]
	return nil
}
func init() { sql.Register("capability-contract", capabilityPGDriver{}) }
func TestCapabilityStoreParity(t *testing.T) {
	name := fmt.Sprint(capabilityPGID.Add(1))
	state := &capabilityPGState{}
	capabilityPGStates.Store(name, state)
	defer capabilityPGStates.Delete(name)
	db, err := sql.Open("capability-contract", name)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stores := []CapabilityStore{NewMemoryStore(), &PostgresWorkloadStore{db: db}}
	ctx := context.Background()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	identity := capability.Identity{GGUF: capability.File{Path: "/m.gguf", Size: 10, MTimeNS: 3}}
	load := capability.LoadObservation{Model: "m", Identity: identity, Cards: []string{"g1", "g0"}, Config: capability.Config{Context: 4096, Slots: 2}, Buffers: map[string]capability.Buffers{"g0": {Model: 100}}}
	sample := capability.Record{ID: "load1", At: at, Kind: "load", Load: &load, Score: &capability.Score{ActualFits: true}}
	for _, s := range stores {
		if err := s.AppendCapability(ctx, sample); err != nil {
			t.Fatal(err)
		}
		changed := sample
		changed.Load = &capability.LoadObservation{Model: "other", Cards: []string{"g0"}}
		if err := s.AppendCapability(ctx, changed); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 3; i++ {
			r := capability.Record{ID: fmt.Sprint("speed", i), At: at.Add(time.Duration(i+1) * time.Second), Kind: "speed", Speed: &capability.SpeedObservation{Model: "m", TargetID: "t", Concurrency: i + 1, DecodeTPS: 30}}
			if err := s.AppendCapability(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, q := range []CapabilityQuery{{}, {Identity: identity.Key(), CardSet: "g0;g1"}, {Kind: "speed", Limit: 1}, {Since: at.Add(2 * time.Second)}, {After: 2}, {Identity: "missing"}, {Limit: 5001}} {
		a, err := stores[0].ListCapability(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		b, err := stores[1].ListCapability(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(a, b) {
			t.Fatalf("query %+v mismatch\n%+v\n%+v", q, a, b)
		}
	}
	rows, _ := stores[0].ListCapability(ctx, CapabilityQuery{})
	if len(rows) != 4 || rows[0].Load.Model != "m" {
		t.Fatal("append replaced existing record")
	}
	rows[0].Load.Buffers["g0"] = capability.Buffers{}
	fresh, _ := stores[0].ListCapability(ctx, CapabilityQuery{})
	if fresh[0].Load.Buffers["g0"].Model != 100 {
		t.Fatal("mutable store snapshot")
	}
	for _, s := range stores {
		if err := s.AppendCapability(ctx, capability.Record{}); err == nil {
			t.Fatal("invalid record accepted")
		}
		c, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := s.ListCapability(c, CapabilityQuery{}); err == nil {
			t.Fatal("canceled query succeeded")
		}
	}
}
func TestCapabilityWalkDoesNotTruncate(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	for i := 0; i < 1005; i++ {
		if err := s.AppendCapability(ctx, capability.Record{ID: fmt.Sprint(i), At: time.Now(), Kind: "speed", Speed: &capability.SpeedObservation{TargetID: "t", Concurrency: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	if err := WalkCapability(ctx, s, CapabilityQuery{}, func(capability.Record) { n++ }); err != nil {
		t.Fatal(err)
	}
	if n != 1005 {
		t.Fatal(n)
	}
}
