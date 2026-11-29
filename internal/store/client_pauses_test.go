package store

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestMemoryClientPauseRoundTrip(t *testing.T) {
	ctx := context.Background()
	backing := NewMemoryStore()
	now := time.Now().UTC()
	until := now.Add(time.Hour)
	pause := ClientPause{PrincipalID: "client", PausedUntil: &until, SetBy: "admin", SetAt: now, Reason: "maintenance"}
	if applied, err := backing.PutClientPause(ctx, pause, "key", "timed"); err != nil || !applied {
		t.Fatalf("put applied=%v err=%v", applied, err)
	}
	rows, err := backing.ListClientPauses(ctx)
	if err != nil || len(rows) != 1 {
		t.Fatalf("list rows=%+v err=%v", rows, err)
	}
	got := rows[0]
	if got.PrincipalID != pause.PrincipalID || got.SetBy != pause.SetBy || got.Reason != pause.Reason ||
		!got.SetAt.Equal(now) || got.PausedUntil == nil || !got.PausedUntil.Equal(until) {
		t.Fatalf("unexpected pause %+v", got)
	}
	*got.PausedUntil = time.Time{}
	reloaded, err := backing.ListClientPauses(ctx)
	if err != nil || len(reloaded) != 1 || !reloaded[0].PausedUntil.Equal(until) {
		t.Fatalf("list exposed stored timestamp: %+v, %v", reloaded, err)
	}

	pause.PausedUntil = nil
	if applied, err := backing.PutClientPause(ctx, pause, "key", "indefinite"); applied || !errors.Is(err, ErrClientPauseKeyConflict) {
		t.Fatalf("different request applied=%v err=%v", applied, err)
	}
	if applied, err := backing.PutClientPause(ctx, pause, "new-key", "indefinite"); err != nil || !applied {
		t.Fatalf("overwrite applied=%v err=%v", applied, err)
	}
	rows, err = backing.ListClientPauses(ctx)
	if err != nil || len(rows) != 1 || rows[0].PausedUntil != nil {
		t.Fatalf("indefinite rows=%+v err=%v", rows, err)
	}
	if err := backing.DeleteClientPause(ctx, pause.PrincipalID); err != nil {
		t.Fatal(err)
	}
	if applied, err := backing.PutClientPause(ctx, pause, "new-key", "indefinite"); applied || err != nil {
		t.Fatalf("replay applied=%v err=%v", applied, err)
	}
	rows, err = backing.ListClientPauses(ctx)
	if err != nil || len(rows) != 0 {
		t.Fatalf("rows after delete and replay=%+v err=%v", rows, err)
	}
}
