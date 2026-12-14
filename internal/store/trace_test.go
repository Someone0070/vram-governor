package store

import (
	"context"
	"testing"
	"time"

	"vram-governor/internal/domain"
)

func TestTraceFactsSurviveWorkloadCASAndClone(t *testing.T) {
	ctx := context.Background()
	backing := NewMemoryStore()
	now := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	start := now.Add(-time.Minute)
	w, _, err := backing.CreateWorkload(ctx, &domain.Workload{Request: domain.WorkloadRequest{ID: "w"}, Status: domain.WorkloadRunning, CreatedAt: start, StartedAt: &start})
	if err != nil {
		t.Fatal(err)
	}
	fact := TraceReservation{AdmittedAt: start, Model: "m", TargetID: "split", AcceleratorIDs: []string{"a", "b"}, Concurrency: 2}
	if err := backing.RecordTraceAdmission(ctx, "w", fact); err != nil {
		t.Fatal(err)
	}
	if err := backing.RecordTraceAdmission(ctx, "w", fact); err != nil {
		t.Fatal(err)
	}
	if err := backing.RecordTraceShared(ctx, "w"); err != nil {
		t.Fatal(err)
	}
	if err := backing.RecordTraceRelease(ctx, "w", now); err != nil {
		t.Fatal(err)
	}
	w.Status = domain.WorkloadSucceeded
	w.FinishedAt = &now
	if _, err := backing.CompareAndSwapWorkload(ctx, w, w.Revision, domain.WorkloadRunning, ""); err != nil {
		t.Fatal(err)
	}
	rows, err := backing.ListTracePage(ctx, start, now.Add(time.Second), TraceCursor{}, 1)
	if err != nil || len(rows) != 1 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	if len(rows[0].Reservations) != 1 || !rows[0].Reservations[0].SharedObserved || rows[0].Reservations[0].ReleasedAt == nil || rows[0].Reservations[0].Concurrency != 2 {
		t.Fatalf("facts lost or duplicated: %+v", rows)
	}
	rows[0].Reservations[0].AcceleratorIDs[0] = "mutated"
	*rows[0].Reservations[0].ReleasedAt = start
	anchors, err := backing.ListFleetAnchors(ctx, now.Add(time.Second), []string{"a", "b"})
	if err != nil || len(anchors) != 1 {
		t.Fatalf("split anchors duplicated: %+v err=%v", anchors, err)
	}
	if anchors[0].Reservations[0].AcceleratorIDs[0] != "a" || !anchors[0].Reservations[0].ReleasedAt.Equal(now) {
		t.Fatal("facts aliased a caller")
	}
	active, err := backing.ListFleetActive(ctx)
	if err != nil || len(active) != 0 {
		t.Fatalf("terminal row in active: %+v %v", active, err)
	}
}
