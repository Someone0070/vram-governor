package workloads

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/artifacts"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func speechPlacementManager(t *testing.T, free []int64) (*Manager, *store.MemoryStore, []Target) {
	t.Helper()
	backing := store.NewMemoryStore()
	m := NewManager(quietLogger(), backing, time.Second)
	m.SetNodeStore(backing)
	targets := make([]Target, 0, len(free))
	accelerators := make([]domain.Accelerator, 0, len(free))
	for i, capacity := range free {
		id := fmt.Sprintf("n-gpu%d", i)
		target := Target{ID: fmt.Sprintf("host-speech-gpu%d", i), NodeID: "n", Adapter: "speech", Endpoint: "http://127.0.0.1", AcceleratorID: id, Enabled: true, Slots: 2}
		targets = append(targets, target)
		accelerators = append(accelerators, domain.Accelerator{ID: id, NodeID: "n", VRAMTotalMB: 16000, VRAMFreeMB: capacity})
		m.RegisterTarget(target)
	}
	_, err := backing.UpsertNode(context.Background(), &domain.Node{ID: "n", SchedulingState: domain.SchedulingEnabled, Desired: domain.Desired{SchedulingEnabled: true}, Observed: domain.Observed{Connectivity: domain.ConnectivityConnected, Ready: true}, Accelerators: accelerators})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close() })
	return m, backing, targets
}

func TestSpeechDynamicPicksMostFreeCardAndWarmModel(t *testing.T) {
	m, _, targets := speechPlacementManager(t, []int64{5000, 9000})
	m.RegisterAdapter(NewSpeechAdapter(nil))
	got := m.SpeechPlacementTargets(context.Background(), targets, "whisper-small", 3000)
	if len(got) != 2 || got[0].ID != targets[1].ID {
		t.Fatalf("capacity order = %v", speechTargetIDs(got))
	}
	targets[0].ResidentModels = []string{"whisper-small"}
	got = m.SpeechPlacementTargets(context.Background(), targets, "whisper-small", 3000)
	if got[0].ID != targets[0].ID {
		t.Fatalf("warm card not preferred: %v", targetIDs(got))
	}
}

func TestSpeechDynamicScalesToEveryCard(t *testing.T) {
	for _, count := range []int{2, 10} {
		t.Run(fmt.Sprintf("cards_%d", count), func(t *testing.T) {
			free := make([]int64, count)
			for i := range free {
				free[i] = 8000
			}
			m, _, targets := speechPlacementManager(t, free)
			got := m.SpeechPlacementTargets(context.Background(), targets, "whisper", 3000)
			if len(got) != count {
				t.Fatalf("eligible cards=%d, want %d", len(got), count)
			}
		})
	}
}

func TestSpeechDynamicSkipsMiningAndComfyReservations(t *testing.T) {
	m, _, targets := speechPlacementManager(t, []int64{9000, 8000, 7000, 6000})
	m.SetAcceleratorReservations([]*store.AcceleratorReservation{
		{AcceleratorID: targets[0].AcceleratorID, ReservedFor: "mining"},
		{AcceleratorID: targets[1].AcceleratorID, ReservedFor: "comfy"},
		{AcceleratorID: targets[2].AcceleratorID, ReservedFor: "llm"},
	})
	got := m.SpeechPlacementTargets(context.Background(), targets, "whisper", 3000)
	if len(got) != 1 || got[0].ID != targets[3].ID {
		t.Fatalf("reserved cards not filtered: %v", speechTargetIDs(got))
	}
}

func TestSpeechDynamicDrainsOneLLMCardAndReleasesAfterHysteresis(t *testing.T) {
	m, _, _ := speechPlacementManager(t, nil)
	llm := Target{ID: "n-llm-gpu0", NodeID: "n", Adapter: "llamacpp", Enabled: true}
	m.RegisterTarget(llm)
	m.SetLLMScheduler(LLMSchedulerSimple)
	if !SpeechShouldDrainLLM(time.Now().Add(-speechDrainWait-time.Second), time.Now(), false) {
		t.Fatal("aged backlog without room did not trigger drain")
	}
	if !m.RequestSpeechLLMDrain("n", llm.ID) {
		t.Fatal("first LLM route was not reserved")
	}
	if m.RequestSpeechLLMDrain("n", llm.ID) {
		t.Fatal("more than one route began draining")
	}
	if m.ReleaseSpeechLLMDrain(llm.ID, speechDrainHysteresis-time.Second) {
		t.Fatal("drain released before hysteresis")
	}
	if !m.ReleaseSpeechLLMDrain(llm.ID, speechDrainHysteresis) {
		t.Fatal("drain did not release after empty-queue hysteresis")
	}
}

func TestSpeechDynamicGpuBusy503MovesAttemptToAnotherCard(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `{"error":{"message":"GPU busy: out of memory"}}`, http.StatusServiceUnavailable)
	}))
	defer server.Close()
	storeArtifacts, err := artifacts.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := storeArtifacts.Put(context.Background(), "owner", "work", "audio.wav", "audio/wav", strings.NewReader("audio"))
	if err != nil {
		t.Fatal(err)
	}
	a := NewSpeechAdapter(storeArtifacts)
	body := SpeechRequest{Operation: "transcribe", Model: "whisper", Artifact: artifact.ID}
	_, err = a.execute(context.Background(), body, Target{ID: "busy", Endpoint: server.URL}, "run")
	backend, ok := err.(*BackendError)
	if !ok || !backend.Retryable {
		t.Fatalf("503 result = %#v, want retryable BackendError", err)
	}
	if !a.targetBusy("busy", time.Now()) {
		t.Fatal("503 did not quarantine busy target for retry")
	}
	m, _, targets := speechPlacementManager(t, []int64{9000, 8000})
	targets[0].ID = "busy"
	m.RegisterTarget(targets[0])
	m.RegisterTarget(targets[1])
	m.RegisterAdapter(a)
	got := m.SpeechPlacementTargets(context.Background(), targets, "whisper", 3000)
	if len(got) != 1 || got[0].ID != targets[1].ID {
		t.Fatalf("retry candidates = %v, want alternate card %s", speechTargetIDs(got), targets[1].ID)
	}
}

func speechTargetIDs(targets []Target) []string {
	ids := make([]string, len(targets))
	for i := range targets {
		ids[i] = targets[i].ID
	}
	return ids
}

func TestSpeechDynamicDefaultAndLearnedMemoryNeed(t *testing.T) {
	if got := speechModelNeed("whisper-large-v3", 0); got != 6144 {
		t.Fatalf("large default = %d", got)
	}
	if got := speechModelNeed("parakeet-tdt", 5200); got != 5200 {
		t.Fatalf("learned need = %d", got)
	}
}
