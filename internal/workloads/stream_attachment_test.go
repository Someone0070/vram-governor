package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

type streamAdmissionGateStore struct {
	*store.MemoryStore
	published chan string
	release   chan struct{}
	once      sync.Once
}

func (s *streamAdmissionGateStore) CompareAndSwapWorkload(ctx context.Context, w *domain.Workload, revision uint64, status domain.WorkloadStatus, owner string) (*domain.Workload, error) {
	row, err := s.MemoryStore.CompareAndSwapWorkload(ctx, w, revision, status, owner)
	if err == nil && status != domain.WorkloadRunning && row.Status == domain.WorkloadRunning {
		s.once.Do(func() {
			s.published <- row.Request.ID
			select {
			case <-s.release:
			case <-ctx.Done():
			}
		})
	}
	return row, err
}

func TestConcurrentStreamsWaitForAdmissionPublication(t *testing.T) {
	testConcurrentStreamAttachments(t, true)
}

func TestConcurrentStreamsSurviveDelayedAttachment(t *testing.T) {
	testConcurrentStreamAttachments(t, false)
}

func testConcurrentStreamAttachments(t *testing.T, publicationGap bool) {
	t.Helper()
	const count = 13
	backing := &streamAdmissionGateStore{MemoryStore: store.NewMemoryStore(), published: make(chan string, 1), release: make(chan struct{})}
	mgr := newStreamAttachmentManager(t, backing)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer mgr.Close()
	defer cancel()
	mgr.reconcileMu.Lock()
	var submitWG sync.WaitGroup
	submitErrors := make(chan error, count)
	for i := 0; i < count; i++ {
		submitWG.Add(1)
		go func(i int) {
			defer submitWG.Done()
			_, _, err := mgr.Submit(ctx, domain.WorkloadRequest{ID: fmt.Sprintf("stream-%02d", i), OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, QueuePolicy: domain.QueueWait, Payload: json.RawMessage(`{"model":"model","messages":[{"role":"user","content":"hi"}],"stream":true}`)})
			submitErrors <- err
		}(i)
	}
	submitWG.Wait()
	mgr.reconcileMu.Unlock()
	close(submitErrors)
	for err := range submitErrors {
		if err != nil {
			t.Fatal(err)
		}
	}
	mgr.Start(ctx)
	var first string
	select {
	case first = <-backing.published:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	results := make(chan error, count)
	attach := func(id string) {
		var output strings.Builder
		row, err := mgr.RunStream(ctx, id, func(chunk []byte) error { _, e := output.Write(chunk); return e })
		if err == nil && (row == nil || row.Status != domain.WorkloadSucceeded || !strings.Contains(output.String(), "[DONE]")) {
			err = fmt.Errorf("%s: row=%+v output=%q", id, row, output.String())
		}
		results <- err
	}
	if publicationGap {
		go attach(first)
		select {
		case err := <-results:
			close(backing.release)
			t.Fatalf("attachment returned before publication: %v", err)
		case <-time.After(150 * time.Millisecond):
		}
	}
	close(backing.release)
	// Submit and admission polling may remain blocked beyond five seconds.
	time.Sleep(5500 * time.Millisecond)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("stream-%02d", i)
		if id != first || !publicationGap {
			go attach(id)
		}
	}
	for i := 0; i < count; i++ {
		select {
		case err := <-results:
			if err != nil {
				t.Error(err)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func newStreamAttachmentManager(t *testing.T, backing store.WorkloadStore) *Manager {
	t.Helper()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(backend.Close)
	mgr := NewManager(quietLogger(), backing, time.Minute)
	mgr.RegisterAdapter(NewHTTPAdapter("llamacpp", "llama", backend.Client()))
	target := Target{
		ID: "llm", Adapter: "llamacpp", Endpoint: backend.URL, AcceleratorID: "gpu", Models: []string{"model"},
		ContextLimit: 8192, Slots: 11, ActiveRuntimeProfile: "stream-profile",
		RuntimeProfiles:   []RuntimeCapacityProfile{{ID: "stream-profile", ContextLimit: 8192, Slots: 11}},
		CapabilityVersion: "stream-runtime-v1", CapabilityRevision: domain.CapabilityContractVersion, ModelFingerprint: "stream-model-fp",
		Capacity:         domain.CapacityBudget{VRAMTotalBytes: 32 << 30, VRAMReserveBytes: 1 << 30, VRAMHardCapBytes: 32 << 30},
		CapacityVerified: true, CapacitySource: "runtime:/slots", Enabled: true,
	}
	mgr.RegisterTarget(target)
	if _, err := mgr.SetModelCapacity(context.Background(), measuredCapacityWithProfile(mgr.targetByID(target.ID), "model", 2<<30, 1<<30)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mgr.Close)
	return mgr
}

func TestDisconnectedPendingStreamExpires(t *testing.T) {
	backing := store.NewMemoryStore()
	mgr := newStreamAttachmentManager(t, backing)
	mgr.Start(context.Background())
	clientCtx, disconnect := context.WithCancel(context.Background())
	defer disconnect()
	row, _, err := mgr.Submit(clientCtx, domain.WorkloadRequest{ID: "abandoned-stream", OwnerID: "u", Adapter: "llamacpp", InteractiveStream: true, Payload: json.RawMessage(`{"model":"model","messages":[{"role":"user","content":"hi"}],"stream":true}`)})
	if err != nil || row.Status != domain.WorkloadRunning {
		t.Fatalf("admission: row=%+v err=%v", row, err)
	}
	disconnectedAt := time.Now()
	disconnect()
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		row, err = mgr.Get(context.Background(), row.Request.ID)
		if err != nil {
			t.Fatal(err)
		}
		if row.Status == domain.WorkloadFailed {
			if !strings.Contains(row.Error, "stream client did not attach within 5 seconds") {
				t.Fatalf("unexpected failure: %+v", row)
			}
			if time.Since(disconnectedAt) < 5*time.Second {
				t.Fatal("disconnected stream expired before its grace period")
			}
			mgr.mu.RLock()
			pending := mgr.pendingStreams[row.Request.ID]
			reservation := mgr.reservations[row.Request.ID]
			mgr.mu.RUnlock()
			if pending != nil || reservation != nil {
				t.Fatalf("expired stream retained pending=%v reservation=%v", pending, reservation)
			}
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("disconnected stream did not expire: %+v", row)
		case <-ticker.C:
		}
	}
}

func TestStreamAttachmentWaitEndsWithClientOrManager(t *testing.T) {
	for _, closeManager := range []bool{false, true} {
		t.Run(fmt.Sprintf("close=%t", closeManager), func(t *testing.T) {
			backing := store.NewMemoryStore()
			mgr := NewManager(quietLogger(), backing, time.Minute)
			defer mgr.Close()
			_, _, err := backing.CreateWorkload(context.Background(), &domain.Workload{Request: domain.WorkloadRequest{ID: "queued-stream", InteractiveStream: true}, Status: domain.WorkloadQueued, Revision: 1})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() { _, err := mgr.RunStream(ctx, "queued-stream", func([]byte) error { return nil }); done <- err }()
			select {
			case err := <-done:
				t.Fatalf("queued attachment returned early: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			if closeManager {
				mgr.Close()
			} else {
				cancel()
			}
			select {
			case err := <-done:
				if err == nil {
					t.Fatal("attachment wait succeeded without a stream")
				}
				if !closeManager && !errors.Is(err, context.Canceled) {
					t.Fatalf("cancellation: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("attachment wait did not stop")
			}
		})
	}
}
