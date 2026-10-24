package store

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemoryNodeJoinCodeSingleUseExpiryRevokeAndLockout(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	now := time.Now().UTC()
	v := &NodeJoinCode{Hash: "hash", CertSHA256: "cert", ExpiresAt: now.Add(time.Minute)}
	if err := s.CreateNodeJoinCode(ctx, v); err != nil {
		t.Fatal(err)
	}
	got, err := s.ConsumeNodeJoinCode(ctx, v.Hash, "node-a", now)
	if err != nil || got.UsedAt == nil {
		t.Fatalf("consume = %#v, %v", got, err)
	}
	if _, err = s.ConsumeNodeJoinCode(ctx, v.Hash, "node-b", now); err != ErrNotFound {
		t.Fatalf("replay err=%v", err)
	}
	if _, err = s.RecordNodeJoinFailure(ctx, "remote", 2, now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if locked, _ := s.NodeJoinLocked(ctx, "remote", now); locked {
		t.Fatal("locked before threshold")
	}
	if _, err = s.RecordNodeJoinFailure(ctx, "remote", 2, now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if locked, _ := s.NodeJoinLocked(ctx, "remote", now); !locked {
		t.Fatal("expected durable lock")
	}
	if err = s.CreateNodeJoinCode(ctx, &NodeJoinCode{Hash: "expired", ExpiresAt: now.Add(-time.Second)}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ConsumeNodeJoinCode(ctx, "expired", "node", now); err != ErrNotFound {
		t.Fatalf("expired code err=%v", err)
	}
	if err = s.CreateNodeJoinCode(ctx, &NodeJoinCode{Hash: "revoked", ExpiresAt: now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if err = s.RevokeNodeJoinCode(ctx, "revoked", now); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ConsumeNodeJoinCode(ctx, "revoked", "node", now); err != ErrNotFound {
		t.Fatalf("revoked code err=%v", err)
	}
}

func TestMemoryNodeJoinConsumeIsAtomic(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	now := time.Now().UTC()
	if err := s.CreateNodeJoinCode(ctx, &NodeJoinCode{Hash: "concurrent", ExpiresAt: now.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	var consumed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.ConsumeNodeJoinCode(ctx, "concurrent", "node", now); err == nil {
				consumed.Add(1)
			}
		}()
	}
	wg.Wait()
	if consumed.Load() != 1 {
		t.Fatalf("single-use consume succeeded %d times", consumed.Load())
	}
}

func TestMemoryNodeRuntimeTunnelRangesAreIdempotentAndNeverOverlap(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	first, err := s.AllocateNodeRuntimeTunnelRange(ctx, "node-a")
	if err != nil {
		t.Fatal(err)
	}
	retry, err := s.AllocateNodeRuntimeTunnelRange(ctx, "node-a")
	if err != nil || retry != first {
		t.Fatalf("retry=%+v first=%+v err=%v", retry, first, err)
	}
	second, err := s.AllocateNodeRuntimeTunnelRange(ctx, "node-b")
	if err != nil {
		t.Fatal(err)
	}
	if first.End >= second.Start || second.End < second.Start {
		t.Fatalf("overlapping or invalid ranges: %+v %+v", first, second)
	}
}
