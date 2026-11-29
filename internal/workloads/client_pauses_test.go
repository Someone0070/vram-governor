package workloads

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestClientPauseEffectiveUnionAndExpiry(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	mgr := NewManager(quietLogger(), backing, time.Second)
	t.Cleanup(mgr.Close)
	mgr.SetPausedPrincipals([]string{" pinned ", "overlap"})
	now := time.Now().UTC()
	past, future := now.Add(-time.Hour), now.Add(time.Hour)
	for id, until := range map[string]*time.Time{"expired": &past, "overlap": &past, "future": &future, "indefinite": nil} {
		if _, err := backing.PutClientPause(ctx, store.ClientPause{PrincipalID: id, PausedUntil: until, SetBy: "ops", SetAt: now}, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	if err := mgr.RefreshClientPauses(ctx); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]bool{"pinned": true, "overlap": true, "expired": false, "future": true, "indefinite": true, "other": false} {
		if got := mgr.principalPaused(id); got != want {
			t.Errorf("%s paused=%v, want %v", id, got, want)
		}
	}
	pause := store.ClientPause{PausedUntil: &future}
	if !clientPauseActive(pause, now) || clientPauseActive(pause, future) {
		t.Fatal("pause should end at its deadline using the same stored row")
	}
	if err := mgr.ResumeClient(ctx, "overlap", "ops"); !errors.Is(err, ErrClientPinnedByConfig) {
		t.Fatalf("resume of config-pinned client: %v", err)
	}
	mgr.SetPausedPrincipals(nil)
	if mgr.principalPaused("overlap") || !mgr.principalPaused("indefinite") {
		t.Fatal("updating the config must preserve durable pauses and their expiry")
	}
}

func TestClientPauseAdmissionAndResume(t *testing.T) {
	for _, adapter := range []string{"mock", "llamacpp"} {
		t.Run(adapter, func(t *testing.T) {
			ctx := context.Background()
			backing := store.NewMemoryStore()
			var mgr *Manager
			if adapter == "llamacpp" {
				gate := make(chan struct{})
				defer close(gate)
				probe := newSimpleBackendProbe(t, gate, nil)
				mgr = newSimpleSchedulerManager(t, backing, simpleTestTarget("route", probe.server.URL, "test-model", []string{"test-model"}, 2))
			} else {
				mgr = NewManager(quietLogger(), backing, time.Second)
				t.Cleanup(mgr.Close)
				mgr.RegisterAdapter(NewMockAdapter())
				mgr.RegisterTarget(Target{ID: "mock", Adapter: "mock", Endpoint: "in-process", Enabled: true, Slots: 2})
			}
			now := time.Now().UTC()
			for _, principal := range []string{"paused", "other"} {
				seedSnapshotWorkload(t, backing, &domain.Workload{
					Request: domain.WorkloadRequest{
						ID: principal, ItemID: principal, OwnerID: "owner", PrincipalID: principal, Adapter: adapter,
						WorkloadType: "llm.chat", QueuePolicy: domain.QueueWait, Egress: domain.EgressLocalOnly,
						Payload: []byte(`{"model":"test-model","messages":[{"role":"user","content":"test"}],"max_tokens":1}`),
					},
					Status: domain.WorkloadQueued, CreatedAt: now,
				})
			}
			if err := mgr.PutClientPause(ctx, store.ClientPause{PrincipalID: "paused", SetBy: "ops", SetAt: now}, "", ""); err != nil {
				t.Fatal(err)
			}
			mgr.reconcilePass(ctx, false)
			paused, err := backing.GetWorkload(ctx, "paused")
			if err != nil || paused.Status != domain.WorkloadWaiting || paused.Decision.Blocker != pausedPrincipalBlocker {
				t.Fatalf("paused job=%+v err=%v", paused, err)
			}
			other, err := backing.GetWorkload(ctx, "other")
			if err != nil || !other.Decision.Admitted {
				t.Fatalf("other job=%+v err=%v", other, err)
			}
			if adapter == "llamacpp" {
				if err := mgr.PutClientPause(ctx, store.ClientPause{PrincipalID: "other", SetBy: "ops", SetAt: now}, "", ""); err != nil {
					t.Fatal(err)
				}
				mgr.reconcilePass(ctx, false)
				running, err := backing.GetWorkload(ctx, "other")
				if err != nil || running.Status != domain.WorkloadRunning || !running.Decision.Admitted {
					t.Fatalf("pause changed the running job: %+v err=%v", running, err)
				}
			}
			select {
			case <-mgr.kick:
			default:
			}
			if err := mgr.ResumeClient(ctx, "paused", "ops"); err != nil {
				t.Fatal(err)
			}
			select {
			case <-mgr.kick:
			default:
				t.Fatal("resume did not signal admission")
			}
			mgr.reconcilePass(ctx, false)
			resumed, err := backing.GetWorkload(ctx, "paused")
			if err != nil || !resumed.Decision.Admitted {
				t.Fatalf("resumed job=%+v err=%v", resumed, err)
			}
		})
	}
}

// A bulk client finishing 200 jobs must not push another client's finished
// job off the console's overview (which lists the newest 150 finished jobs).
func TestOverviewKeepsEachClientsNewestFinishedJobs(t *testing.T) {
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	ctx := context.Background()
	base := time.Now().Add(-time.Hour)
	finish := func(id, principal string, at time.Time) {
		t.Helper()
		done := at.Add(time.Second)
		w := &domain.Workload{Request: domain.WorkloadRequest{ID: id, PrincipalID: principal, OwnerID: "home", Adapter: "llamacpp", Payload: []byte(`{"model":"m"}`)}, Status: domain.WorkloadSucceeded, CreatedAt: at, UpdatedAt: done, FinishedAt: &done}
		if _, ok, err := backing.CreateWorkload(ctx, w); err != nil || !ok {
			t.Fatalf("create %s: %v", id, err)
		}
		m.noteClientFinished(w)
	}
	finish("lan-1", "lan", base)
	for i := 0; i < 200; i++ {
		finish(fmt.Sprintf("bulk-%03d", i), "bulk", base.Add(time.Duration(i+1)*time.Second))
	}
	plain, _ := m.ListRecentSummaries(ctx, 150)
	for _, w := range plain {
		if w.Request.ID == "lan-1" {
			t.Fatal("test premise: the plain window should have dropped lan-1")
		}
	}
	rows, err := m.ListRecentSummariesPerClient(ctx, 150)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, w := range rows {
		found = found || w.Request.ID == "lan-1"
	}
	if !found {
		t.Fatalf("lan-1 missing from %d overview rows", len(rows))
	}
}
