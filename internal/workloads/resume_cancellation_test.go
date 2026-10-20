package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func TestResumeWithLeaseCancellationDuringReuseKeepsHandle(t *testing.T) {
	for _, watchProtocol := range []bool{false, true} {
		for _, cleanupFails := range []bool{false, true} {
			name := "confirmed cleanup"
			if cleanupFails {
				name = "unconfirmed cleanup"
			}
			if watchProtocol {
				name += " after protocol failure"
			}
			t.Run(name, func(t *testing.T) {
				backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
					if !watchProtocol {
						<-r.Context().Done()
					}
				}))
				defer backend.Close()
				snapshots, err := NewSnapshotStore(t.TempDir(), 1<<20, 4)
				if err != nil {
					t.Fatal(err)
				}
				proof := testLiveProof()
				proof.AcceleratorID = "gpu-a"
				coordinator := NewCheckpointCoordinator(&checkpointFakeRuntime{}, snapshots, proof)
				coordinator.Operations = store.NewMemoryStore()
				command, lease := testCheckpointCommand()
				lease.NodeID = proof.NodeID
				lease.SlotID = 2
				if err := coordinator.PrepareOperation(context.Background(), command, lease); err != nil {
					t.Fatal(err)
				}
				for _, phase := range []string{"assigned", "started"} {
					if err := coordinator.RecordOperationPhase(context.Background(), command, lease, phase); err != nil {
						t.Fatal(err)
					}
				}
				checkpoint, err := coordinator.Checkpoint(context.Background(), command, lease)
				if err != nil {
					t.Fatal(err)
				}
				command.ID, command.IdempotencyKey = "restore-test", "restore-test"
				command.Fence++
				lease.Fence++
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				var cleanup []string
				stopErr := errors.New("signed cancel unavailable")
				control := NodeControl(func(callCtx context.Context, _ string, action string, _ map[string]any, _ string) (map[string]any, error) {
					switch action {
					case "checkpoint_slot_assign":
						return map[string]any{"slot_id": 2}, nil
					case "checkpoint_reuse_verify":
						// Cancel inside the reuse call, after the continuation has
						// started and before ResumeWithLease can publish its handle.
						if watchProtocol {
							<-callCtx.Done()
						} else {
							cancel()
						}
						return nil, callCtx.Err()
					case "checkpoint_cancel", "checkpoint_release":
						if err := callCtx.Err(); err != nil {
							t.Fatalf("cleanup inherited cancelled reuse context: %v", err)
						}
						cleanup = append(cleanup, action)
						if cleanupFails && action == "checkpoint_cancel" {
							return nil, stopErr
						}
					}
					return map[string]any{}, nil
				})
				adapter := NewHTTPAdapter("llamacpp", "llama", backend.Client())
				adapter.SetLLMCheckpointCoordinator(coordinator)
				adapter.ConfigureCheckpointChannel(func(context.Context, Target) (NodeControl, string, bool) { return control, proof.NodeID, true })
				target := Target{ID: lease.TargetID, NodeID: proof.NodeID, AcceleratorID: lease.AcceleratorID, Endpoint: backend.URL, RuntimeIdentity: command.RuntimeIdentity, ModelFingerprint: command.ModelFingerprint, ContextLimit: command.ContextLimit}
				adapter.SetTargetCheckpointProof(target.ID, proof)
				req := domain.WorkloadRequest{ID: command.WorkloadID, OwnerID: command.OwnerID, Payload: json.RawMessage(`{"model":"model-a","messages":[{"role":"user","content":"continue"}]}`)}
				var handle *domain.ExecutionHandle
				var cleanupResult resumeProtocolCleanupResult
				if watchProtocol {
					handle, err, cleanupResult = resumeWithLeaseWatchingProtocol(ctx, adapter, req, nil, checkpoint, target, lease, command)
				} else {
					handle, err = adapter.ResumeWithLease(ctx, req, nil, checkpoint, target, lease, command)
					cleanupResult = checkpointResumeCleanup(err)
				}
				var wantCleanupErr error
				if cleanupFails {
					wantCleanupErr = stopErr
				}
				if cleanupResult.confirmed == cleanupFails || !errors.Is(cleanupResult.err, wantCleanupErr) {
					t.Fatalf("manager cleanup result = %+v, cleanupFails=%v", cleanupResult, cleanupFails)
				}
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("resume error = %v, want cancellation during reuse", err)
				}
				if handle == nil || handle.ExternalID == "" {
					t.Fatalf("resume discarded the live handle after reuse cancellation: handle=%+v err=%v", handle, err)
				}
				var binding struct {
					OperationID string `json:"operation_id"`
					Fence       uint64 `json:"fence"`
					SlotID      int    `json:"slot_id"`
				}
				if err := json.Unmarshal(handle.Opaque, &binding); err != nil || binding.OperationID != command.ID || binding.Fence != lease.Fence || binding.SlotID != 2 {
					t.Fatalf("resume lost the exact cleanup binding: %s err=%v", handle.Opaque, err)
				}
				want := []string{"checkpoint_cancel", "checkpoint_release"}
				if cleanupFails {
					want = want[:1]
					if !errors.Is(err, stopErr) {
						t.Fatalf("resume hid the unconfirmed stop: %v", err)
					}
				}
				if !reflect.DeepEqual(cleanup, want) {
					t.Fatalf("cleanup commands = %v, want %v", cleanup, want)
				}
				operations, err := coordinator.Operations.ListLLMCheckpointOperations(context.Background(), command.OwnerID)
				if err != nil || len(operations) != 2 {
					t.Fatalf("source and restore operations = %+v err=%v", operations, err)
				}
				for _, operation := range operations {
					if !cleanupFails && operation.Phase != "cancelled" {
						t.Fatalf("confirmed cancellation left a nonterminal operation: %+v", operation)
					}
					if cleanupFails && operation.Phase == "cancelled" {
						t.Fatalf("unconfirmed stop was terminalized: %+v", operation)
					}
				}
			})
		}
	}
}

func TestCheckpointCleanupRecoveryWaitsForResumeHandoff(t *testing.T) {
	ctx := context.Background()
	backing := store.NewMemoryStore()
	adapter := &checkpointRecoveryCrashAdapter{}
	target := Target{ID: "resume-target", NodeID: "resume-node", Adapter: "preempt", AcceleratorID: "resume-gpu", RuntimeIdentity: "runtime", Enabled: true}
	manager := NewManager(quietLogger(), backing, time.Minute)
	manager.RegisterAdapter(adapter)
	manager.RegisterTarget(target)
	lease, acquired, err := backing.AcquireAcceleratorLease(ctx, target.AcceleratorID, "resuming-workload", time.Minute)
	if err != nil || !acquired {
		t.Fatalf("acquire resume lease: lease=%+v acquired=%v err=%v", lease, acquired, err)
	}
	operation := &store.LLMCheckpointOperation{
		ID: "resuming-operation", IdempotencyKey: "resuming-operation", OwnerID: "owner", WorkloadID: lease.WorkloadID,
		NodeID: target.NodeID, AcceleratorID: target.AcceleratorID, TargetID: target.ID, Model: "model", ModelFingerprint: "model",
		RuntimeIdentity: target.RuntimeIdentity, ProfileFingerprint: "profile", ContextFingerprint: "ctx:4096", ConversationID: "source-conversation",
		ContinuationConversationID: "resumed-conversation", CompensationOf: "checkpoint-source", WorkloadRevision: 1,
		SnapshotName: "resume.kv", SlotID: 0, Generation: 1, Fence: uint64(lease.FencingToken), Phase: "restore_planned",
		PhaseOrdinal: checkpointRecoveryOrdinal("restore_planned"), CleanupOperationID: "resuming-operation", CleanupSlotID: 0,
		CleanupConversationID: "source-conversation", CleanupContinuationConversationID: "resumed-conversation", CleanupState: "pending",
		CleanupTargetID: target.ID, CleanupNodeID: target.NodeID, CleanupAcceleratorID: target.AcceleratorID,
		CleanupGeneration: 1, CleanupFence: uint64(lease.FencingToken), CleanupTerminalDisposition: "failure",
	}
	created, inserted, err := backing.CreateLLMCheckpointOperation(ctx, operation)
	if err != nil || !inserted {
		t.Fatalf("create resume custody: inserted=%v err=%v", inserted, err)
	}
	reservation := &targetReservation{workloadID: lease.WorkloadID, targetID: target.ID, lease: lease, checkpointOperationID: operation.ID}
	manager.reservations[lease.WorkloadID] = reservation
	// The durable handle is absent while reuse verification is in flight.
	// Recovery must leave the live executor in charge of its exact fence.
	manager.recoverCheckpointCleanupIntents(ctx)
	current, err := backing.GetLLMCheckpointOperation(ctx, operation.ID)
	if err != nil || current.Revision != created.Revision || current.CleanupState != "pending" || len(adapter.cancelled) != 0 {
		t.Fatalf("recovery interfered with active resume: operation=%+v cancelled=%v err=%v", current, adapter.cancelled, err)
	}
	if live, err := backing.GetAcceleratorLease(ctx, target.AcceleratorID); err != nil || live.FencingToken != lease.FencingToken {
		t.Fatalf("recovery released the active resume fence: lease=%+v err=%v", live, err)
	}
	// Once execution hands cleanup to recovery, the same journal must converge.
	manager.placementMu.Lock()
	reservation.releaseRequested = true
	manager.placementMu.Unlock()
	manager.recoverCheckpointCleanupIntents(ctx)
	current, err = backing.GetLLMCheckpointOperation(ctx, operation.ID)
	if err != nil || current.CleanupState != "confirmed" || len(adapter.cancelled) != 1 {
		t.Fatalf("recovery did not accept cleanup handoff: operation=%+v cancelled=%v err=%v", current, adapter.cancelled, err)
	}
	if lease, err := backing.GetAcceleratorLease(ctx, target.AcceleratorID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("cleanup handoff retained its lease: lease=%+v err=%v", lease, err)
	}
}
