package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/artifacts"
	"vram-governor/internal/domain"
)

func TestSpeechAdapterSendsArtifactAndReturnsReply(t *testing.T) {
	store, err := artifacts.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := store.Put(context.Background(), "owner", "", "clip.wav", "audio/wav", bytes.NewReader([]byte("RIFFfake")))
	if err != nil {
		t.Fatal(err)
	}
	var gotPath, gotModel, gotFile string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			t.Errorf("multipart: %v", err)
		}
		gotModel = r.FormValue("model")
		file, _, _ := r.FormFile("file")
		data, _ := io.ReadAll(file)
		gotFile = string(data)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"text":"hello there","duration":1.5}`))
	}))
	defer server.Close()
	adapter := NewSpeechAdapter(store)
	payload, _ := json.Marshal(SpeechRequest{Operation: "translate", Model: "whisper-large-v3", Artifact: artifact.ID})
	req := domain.WorkloadRequest{Payload: payload}
	target := Target{ID: "speech", Endpoint: server.URL}
	h, err := adapter.Start(context.Background(), req, nil, target)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		obs, err := adapter.Observe(context.Background(), req, nil, h, target)
		if err != nil {
			t.Fatal(err)
		}
		if obs.Status == domain.WorkloadSucceeded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("speech job did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	out, _, err := adapter.CollectOutputs(context.Background(), req, nil, h, target)
	if err != nil || !strings.Contains(string(out), "hello there") {
		t.Fatalf("output %s err %v", out, err)
	}
	if gotPath != "/v1/audio/translations" || gotModel != "whisper-large-v3" || gotFile != "RIFFfake" {
		t.Fatalf("server saw path=%s model=%s file=%q", gotPath, gotModel, gotFile)
	}
}

func TestSpeechAdapterReportsServerErrors(t *testing.T) {
	store, _ := artifacts.NewFileStore(t.TempDir())
	artifact, _ := store.Put(context.Background(), "owner", "", "a.png", "image/png", bytes.NewReader([]byte("png")))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":{"message":"OutOfMemoryError: CUDA out of memory"}}`))
	}))
	defer server.Close()
	adapter := NewSpeechAdapter(store)
	out, err := adapter.execute(context.Background(), SpeechRequest{Operation: "ocr", Model: "pp-ocrv5", Artifact: artifact.ID}, Target{ID: "speech", Endpoint: server.URL})
	var backend *BackendError
	if out != nil || err == nil || !errors.As(err, &backend) || !backend.Retryable || !strings.Contains(backend.Message, "out of memory") {
		t.Fatalf("out %s err %v", out, err)
	}
	if _, err := speechPayload(domain.WorkloadRequest{Payload: json.RawMessage(`{"operation":"sing","model":"m","artifact":"a"}`)}); err == nil {
		t.Fatal("unknown operation accepted")
	}
}

func TestSpeechSpeedPreferenceNeedsSamplesThenPicksFaster(t *testing.T) {
	adapter := NewSpeechAdapter(nil)
	fast, slow := Target{ID: "gpu1"}, Target{ID: "gpu0"}
	reply := json.RawMessage(`{"duration":10}`)
	adapter.observeSpeed("gpu1", "whisper", reply, 2*time.Second) // 5x
	adapter.observeSpeed("gpu0", "whisper", reply, 5*time.Second) // 2x
	if got := speechSpeedPreference(adapter, fast, slow, "whisper"); got != 0 {
		t.Fatalf("one sample each should not decide, got %d", got)
	}
	adapter.observeSpeed("gpu1", "whisper", reply, 2*time.Second)
	adapter.observeSpeed("gpu0", "whisper", reply, 5*time.Second)
	if got := speechSpeedPreference(adapter, fast, slow, "whisper"); got != -1 {
		t.Fatalf("faster route should go first, got %d", got)
	}
	if got := speechSpeedPreference(adapter, slow, fast, "whisper"); got != 1 {
		t.Fatalf("got %d", got)
	}
	if speed, samples := adapter.LearnedSpeed("gpu1", "whisper"); samples != 2 || speed < 4.9 || speed > 5.1 {
		t.Fatalf("speed %v samples %d", speed, samples)
	}
}
