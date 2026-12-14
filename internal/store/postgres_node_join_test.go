package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type nodeJoinPGFixture struct {
	mu       sync.Mutex
	codes    map[string]NodeJoinCode
	failures map[string]int
	locks    map[string]time.Time
}

var nodeJoinPGFixtures sync.Map
var nodeJoinPGSequence atomic.Uint64

type nodeJoinPGDriver struct{}
type nodeJoinPGConn struct{ state *nodeJoinPGFixture }
type nodeJoinPGRows struct {
	cols []string
	rows [][]driver.Value
	at   int
}

func (nodeJoinPGDriver) Open(name string) (driver.Conn, error) {
	state, ok := nodeJoinPGFixtures.Load(name)
	if !ok {
		return nil, errors.New("unknown node join postgres fixture")
	}
	return &nodeJoinPGConn{state: state.(*nodeJoinPGFixture)}, nil
}
func (*nodeJoinPGConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare unsupported")
}
func (*nodeJoinPGConn) Close() error              { return nil }
func (*nodeJoinPGConn) Begin() (driver.Tx, error) { return nil, errors.New("transactions unsupported") }
func (c *nodeJoinPGConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v := pgArgs(args)
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	query = strings.ToLower(query)
	switch {
	case strings.HasPrefix(query, "insert into node_join_codes"):
		hash := fmt.Sprint(v[0])
		if _, exists := c.state.codes[hash]; exists {
			return nil, errors.New("duplicate key")
		}
		c.state.codes[hash] = NodeJoinCode{Hash: hash, CertSHA256: fmt.Sprint(v[1]), CodePrefix: fmt.Sprint(v[2]), ExpiresAt: v[3].(time.Time), CreatedAt: v[4].(time.Time)}
		return driver.RowsAffected(1), nil
	case strings.HasPrefix(query, "update node_join_codes set revoked"):
		hash := fmt.Sprint(v[0])
		code, ok := c.state.codes[hash]
		if !ok || code.UsedAt != nil || code.RevokedAt != nil {
			return driver.RowsAffected(0), nil
		}
		now := v[1].(time.Time)
		code.RevokedAt = &now
		c.state.codes[hash] = code
		return driver.RowsAffected(1), nil
	default:
		return nil, fmt.Errorf("unexpected node join postgres Exec: %s", query)
	}
}
func (c *nodeJoinPGConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v := pgArgs(args)
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	query = strings.ToLower(query)
	switch {
	case strings.HasPrefix(query, "update node_join_codes set used_at"):
		hash, now, nodeID := fmt.Sprint(v[0]), v[1].(time.Time), fmt.Sprint(v[2])
		code, ok := c.state.codes[hash]
		if !ok || code.UsedAt != nil || code.RevokedAt != nil || !code.ExpiresAt.After(now) {
			return &nodeJoinPGRows{cols: []string{"code_hash", "cert_sha256", "code_prefix", "expires_at", "used_at", "revoked_at", "failure_count", "created_at", "used_node_id"}}, nil
		}
		code.UsedAt = &now
		code.UsedNodeID = nodeID
		c.state.codes[hash] = code
		return nodeJoinCodeRows(code), nil
	case strings.HasPrefix(query, "select code_hash,cert_sha256"):
		out := make([][]driver.Value, 0, len(c.state.codes))
		for _, code := range c.state.codes {
			var used, revoked driver.Value
			if code.UsedAt != nil {
				used = *code.UsedAt
			}
			if code.RevokedAt != nil {
				revoked = *code.RevokedAt
			}
			out = append(out, []driver.Value{code.Hash, code.CertSHA256, code.CodePrefix, code.ExpiresAt, used, revoked, int64(code.Failures), code.CreatedAt, code.UsedNodeID})
		}
		return &nodeJoinPGRows{cols: []string{"code_hash", "cert_sha256", "code_prefix", "expires_at", "used_at", "revoked_at", "failure_count", "created_at", "used_node_id"}, rows: out}, nil
	case strings.HasPrefix(query, "insert into node_join_failures"):
		key, threshold, until := fmt.Sprint(v[0]), int(v[1].(int64)), v[2].(time.Time)
		c.state.failures[key]++
		if c.state.failures[key] >= threshold {
			c.state.failures[key] = threshold
			c.state.locks[key] = until
		}
		return &nodeJoinPGRows{cols: []string{"failure_count"}, rows: [][]driver.Value{{int64(c.state.failures[key])}}}, nil
	case strings.HasPrefix(query, "select"):
		key, now := fmt.Sprint(v[0]), v[1].(time.Time)
		return &nodeJoinPGRows{cols: []string{"coalesce"}, rows: [][]driver.Value{{c.state.locks[key].After(now)}}}, nil
	default:
		return nil, fmt.Errorf("unexpected node join postgres Query: %s", query)
	}
}
func nodeJoinCodeRows(code NodeJoinCode) *nodeJoinPGRows {
	var used, revoked driver.Value
	if code.UsedAt != nil {
		used = *code.UsedAt
	}
	if code.RevokedAt != nil {
		revoked = *code.RevokedAt
	}
	return &nodeJoinPGRows{cols: []string{"code_hash", "cert_sha256", "code_prefix", "expires_at", "used_at", "revoked_at", "failure_count", "created_at", "used_node_id"}, rows: [][]driver.Value{{code.Hash, code.CertSHA256, code.CodePrefix, code.ExpiresAt, used, revoked, int64(code.Failures), code.CreatedAt, code.UsedNodeID}}}
}
func (r *nodeJoinPGRows) Columns() []string { return r.cols }
func (*nodeJoinPGRows) Close() error        { return nil }
func (r *nodeJoinPGRows) Next(dst []driver.Value) error {
	if r.at >= len(r.rows) {
		return io.EOF
	}
	copy(dst, r.rows[r.at])
	r.at++
	return nil
}

func TestPostgresNodeJoinCodeContract(t *testing.T) {
	name := fmt.Sprintf("node-join-postgres-%d", nodeJoinPGSequence.Add(1))
	state := &nodeJoinPGFixture{codes: map[string]NodeJoinCode{}, failures: map[string]int{}, locks: map[string]time.Time{}}
	nodeJoinPGFixtures.Store(name, state)
	t.Cleanup(func() { nodeJoinPGFixtures.Delete(name) })
	sql.Register(name, nodeJoinPGDriver{})
	db, err := sql.Open(name, name)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	s := &PostgresWorkloadStore{db: db}
	now := time.Now().UTC()
	if err := s.CreateNodeJoinCode(ctx, &NodeJoinCode{Hash: "one-use", CertSHA256: "cert", ExpiresAt: now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	var successes atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.ConsumeNodeJoinCode(ctx, "one-use", "node", now); err == nil {
				successes.Add(1)
			}
		}()
	}
	wg.Wait()
	if successes.Load() != 1 {
		t.Fatalf("consume succeeded %d times", successes.Load())
	}
	if err := s.CreateNodeJoinCode(ctx, &NodeJoinCode{Hash: "expired", ExpiresAt: now.Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ConsumeNodeJoinCode(ctx, "expired", "node", now); err != ErrNotFound {
		t.Fatalf("expired consume error=%v", err)
	}
	if err := s.CreateNodeJoinCode(ctx, &NodeJoinCode{Hash: "revoke", ExpiresAt: now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if err := s.RevokeNodeJoinCode(ctx, "revoke", now); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ConsumeNodeJoinCode(ctx, "revoke", "node", now); err != ErrNotFound {
		t.Fatalf("revoked consume error=%v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := s.RecordNodeJoinFailure(ctx, "ip", 3, now, now.Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	restarted := &PostgresWorkloadStore{db: db}
	if locked, err := restarted.NodeJoinLocked(ctx, "ip", now); err != nil || !locked {
		t.Fatalf("durable lockout locked=%v err=%v", locked, err)
	}
}
