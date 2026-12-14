package workloads

import (
	"context"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestHistoryRetentionDefaultsToSevenDaysAndZeroDisables(t *testing.T) {
	if days, enabled := HistoryRetentionDays(nil); !enabled || days != 7 {
		t.Fatalf("default policy=(%d,%v), want (7,true)", days, enabled)
	}
	zero := 0
	if days, enabled := HistoryRetentionDays(&zero); enabled || days != 0 {
		t.Fatalf("zero policy=(%d,%v), want (0,false)", days, enabled)
	}
	invalid := -1
	if days, enabled := HistoryRetentionDays(&invalid); enabled || days != 0 {
		t.Fatalf("invalid policy=(%d,%v), want (0,false)", days, enabled)
	}
}

func TestHistoryRetentionPassDeletesExpiredFinishedWorkloads(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	now := time.Now().UTC()
	old := now.Add(-8 * 24 * time.Hour)
	recent := now.Add(-6 * 24 * time.Hour)
	for id, finished := range map[string]time.Time{"old": old, "recent": recent} {
		row := &domain.Workload{Request: domain.WorkloadRequest{ID: id}, Status: domain.WorkloadSucceeded, FinishedAt: &finished}
		if _, _, err := backing.CreateWorkload(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	deleted, err := RunHistoryRetentionPass(ctx, nil, backing, nil, now)
	if err != nil || deleted != 1 {
		t.Fatalf("deleted=%d err=%v, want one workload", deleted, err)
	}
	if _, err := backing.GetWorkload(ctx, "old"); err == nil {
		t.Fatal("old finished workload remains")
	}
	if _, err := backing.GetWorkload(ctx, "recent"); err != nil {
		t.Fatalf("recent workload was deleted: %v", err)
	}
	rows, err := backing.ListTracePage(ctx, time.Time{}, now.Add(time.Hour), store.TraceCursor{}, 10)
	if err != nil || len(rows) != 1 || rows[0].Workload.Request.ID != "recent" {
		t.Fatalf("trace index retained deleted history: rows=%+v err=%v", rows, err)
	}
	zero := 0
	deleted, err = RunHistoryRetentionPass(ctx, nil, backing, &zero, now.Add(time.Hour))
	if err != nil || deleted != 0 {
		t.Fatalf("disabled pass deleted=%d err=%v", deleted, err)
	}
}
