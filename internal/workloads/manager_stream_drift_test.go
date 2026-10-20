package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestStreamPreDispatchDriftKeepsAttachedClient(t *testing.T) {
	for _, generationOnly := range []bool{false, true} {
		name := "facts"
		if generationOnly {
			name = "generation"
		}
		t.Run(name, func(t *testing.T) {
			const answer = "data: {\"choices\":[{\"delta\":{\"content\":\"full answer\"}}]}\n\ndata: [DONE]\n\n"
			var requests atomic.Int32
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, answer)
			}))
			defer backend.Close()
			backing := store.NewMemoryStore()
			mgr := newStreamAttachmentManager(t, backing)
			target := mgr.targetByID("llm")
			target.Endpoint = backend.URL
			mgr.RegisterTarget(target)
			if _, err := mgr.SetModelCapacity(context.Background(), measuredCapacityWithProfile(mgr.targetByID("llm"), "model", 2<<30, 1<<30)); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			payload, err := json.Marshal(map[string]any{"model": "model", "stream": true, "messages": []map[string]string{{"role": "user", "content": "hi"}}})
			if err != nil {
				t.Fatal(err)
			}
			row, _, err := mgr.Submit(ctx, domain.WorkloadRequest{ID: "stream-drift", OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: payload})
			if err != nil || row == nil || row.Status != domain.WorkloadRunning {
				t.Fatalf("admission: row=%+v err=%v", row, err)
			}
			// Refresh after admission, before the attached client starts its segment.
			target = mgr.targetByID("llm")
			changed := target
			changed.ResidentModels = append(append([]string(nil), target.ResidentModels...), "reloaded-model")
			mgr.RegisterTarget(changed)
			if generationOnly {
				mgr.RegisterTarget(target)
			}
			var output strings.Builder
			type result struct {
				row *domain.Workload
				err error
			}
			done := make(chan result, 1)
			go func() {
				row, err := mgr.RunStream(ctx, row.Request.ID, func(chunk []byte) error { _, err := output.Write(chunk); return err })
				done <- result{row, err}
			}()
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				saved, err := mgr.Get(ctx, row.Request.ID)
				if err != nil {
					t.Fatal(err)
				}
				if saved.Status == domain.WorkloadQueued {
					break
				}
				select {
				case result := <-done:
					t.Fatalf("stream returned before re-admission: row=%+v err=%v", result.row, result.err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-ticker.C:
				}
			}
			mgr.mu.RLock()
			session, pending, reservation := mgr.streamSessions[row.Request.ID], mgr.pendingStreams[row.Request.ID], mgr.reservations[row.Request.ID]
			mgr.mu.RUnlock()
			if session == nil || pending != nil || reservation != nil || requests.Load() != 0 {
				t.Fatalf("drift lost session or retained admission: session=%v pending=%v reservation=%v requests=%d", session, pending, reservation, requests.Load())
			}
			mgr.placementMu.Lock()
			active, placements, leases := mgr.targetActive["llm"], len(mgr.activePlacements), len(mgr.targetLeases)
			mgr.placementMu.Unlock()
			lease, err := backing.GetAcceleratorLease(ctx, "gpu")
			if active != 0 || placements != 0 || leases != 0 || lease != nil || !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("drift retained capacity: active=%d placements=%d leases=%d lease=%+v err=%v", active, placements, leases, lease, err)
			}
			if _, err := mgr.SetModelCapacity(ctx, measuredCapacityWithProfile(mgr.targetByID("llm"), "model", 2<<30, 1<<30)); err != nil {
				t.Fatal(err)
			}
			mgr.Start(ctx)
			select {
			case result := <-done:
				if result.err != nil || result.row == nil || result.row.Status != domain.WorkloadSucceeded || result.row.ExecutionAttempts != 2 || requests.Load() != 1 || output.String() != answer {
					t.Fatalf("attached retry: row=%+v requests=%d output=%q err=%v", result.row, requests.Load(), output.String(), result.err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
}

func TestStreamPreDispatchDriftAfterOutputFails(t *testing.T) {
	adapter := &ghostStreamAdapter{MockAdapter: NewMockAdapter()}
	adapter.start = func(context.Context, func([]byte) error) (*domain.ExecutionHandle, error) {
		t.Fatal("stale admission reached backend")
		return nil, nil
	}
	mgr, backing, row, pending := ghostPending(t, adapter)
	target := mgr.targetByID("ghost-target")
	target.Endpoint = "http://reloaded"
	mgr.RegisterTarget(target)
	session := newStreamSession(func([]byte) error { return nil })
	session.delivered = true
	result, err := mgr.executeStreamSegment(context.Background(), row.Request.ID, pending.target, pending.reservation, session)
	if err != nil || result == nil || result.Status != domain.WorkloadFailed || result.Error != "target facts changed before execution" {
		t.Fatalf("stream with prior output was retried: row=%+v err=%v", result, err)
	}
	assertGhostReleased(t, mgr, backing)
}
