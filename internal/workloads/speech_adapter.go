package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/artifacts"
	"vram-governor/internal/domain"
)

// WorkloadTypeSpeech marks speech-to-text, translation and OCR jobs for a
// rig's speech server (deploy/speech-server).
const WorkloadTypeSpeech = "speech"

// SpeechRequest is the payload of a speech workload; the media file is an
// artifact uploaded before submission.
type SpeechRequest struct {
	Operation      string `json:"operation"` // transcribe, translate or ocr
	Model          string `json:"model"`
	Artifact       string `json:"artifact"`
	Filename       string `json:"filename,omitempty"`
	Language       string `json:"language,omitempty"`
	Prompt         string `json:"prompt,omitempty"`
	ResponseFormat string `json:"response_format,omitempty"`
}

type speechRun struct {
	done     bool
	output   json.RawMessage
	err      error
	started  time.Time
	finished time.Time
	cancel   context.CancelFunc
}

// SpeechAdapter sends jobs to a rig's speech server, which keeps its models
// in host RAM and uses the GPU only while the scheduler's lease is held.
type SpeechAdapter struct {
	client    *http.Client
	artifacts artifacts.Store
	mu        sync.Mutex
	runs      map[string]*speechRun
}

func NewSpeechAdapter(store artifacts.Store) *SpeechAdapter {
	// No whole-request timeout: an hour of audio takes minutes. Cancel stops it.
	return &SpeechAdapter{client: &http.Client{}, artifacts: store, runs: make(map[string]*speechRun)}
}

func (a *SpeechAdapter) Name() string    { return "speech" }
func (a *SpeechAdapter) Version() string { return "v1" }
func (a *SpeechAdapter) DisruptionCapabilities() DisruptionCapabilities {
	return DisruptionCapabilities{Cancel: true}
}

func speechPayload(req domain.WorkloadRequest) (SpeechRequest, error) {
	var body SpeechRequest
	if err := json.Unmarshal(req.Payload, &body); err != nil {
		return body, fmt.Errorf("speech payload: %w", err)
	}
	switch body.Operation {
	case "transcribe", "translate", "ocr":
	default:
		return body, fmt.Errorf("speech operation must be transcribe, translate or ocr")
	}
	if body.Model == "" || body.Artifact == "" {
		return body, errors.New("speech payload needs a model and an artifact")
	}
	return body, nil
}

func (a *SpeechAdapter) Validate(_ context.Context, req domain.WorkloadRequest) error {
	_, err := speechPayload(req)
	return err
}

func (a *SpeechAdapter) Requirements(_ context.Context, req domain.WorkloadRequest) (Requirements, error) {
	body, err := speechPayload(req)
	if err != nil {
		return Requirements{}, err
	}
	return Requirements{Model: body.Model}, nil
}

func (a *SpeechAdapter) Plan(_ context.Context, req domain.WorkloadRequest, target Target) (*domain.ExecutionPlan, error) {
	body, err := speechPayload(req)
	if err != nil {
		return nil, err
	}
	return &domain.ExecutionPlan{TargetID: target.ID, AcceleratorID: target.AcceleratorID, Model: body.Model}, nil
}

func (a *SpeechAdapter) Start(ctx context.Context, req domain.WorkloadRequest, plan *domain.ExecutionPlan, target Target) (*domain.ExecutionHandle, error) {
	return a.StartAsync(ctx, req, plan, target)
}

func (a *SpeechAdapter) StartAsync(ctx context.Context, req domain.WorkloadRequest, _ *domain.ExecutionPlan, target Target) (*domain.ExecutionHandle, error) {
	body, err := speechPayload(req)
	if err != nil {
		return nil, err
	}
	if a.artifacts == nil {
		return nil, errors.New("speech jobs need the artifact store")
	}
	id := newID("speech-run")
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	run := &speechRun{started: time.Now(), cancel: cancel}
	a.mu.Lock()
	a.runs[id] = run
	a.mu.Unlock()
	go func() {
		output, runErr := a.execute(runCtx, body, target)
		a.mu.Lock()
		run.done, run.output, run.err, run.finished = true, output, runErr, time.Now()
		a.mu.Unlock()
	}()
	return &domain.ExecutionHandle{ExternalID: id, StartedAt: run.started.UTC()}, nil
}

func (a *SpeechAdapter) execute(ctx context.Context, body SpeechRequest, target Target) (json.RawMessage, error) {
	_, reader, err := a.artifacts.Open(ctx, body.Artifact)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", body.Artifact, err)
	}
	defer reader.Close()
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	name := body.Filename
	if name == "" {
		name = "upload"
	}
	part, err := writer.CreateFormFile("file", name)
	if err != nil {
		return nil, err
	}
	if _, err := io.Copy(part, io.LimitReader(reader, 512<<20)); err != nil {
		return nil, err
	}
	fields := map[string]string{"model": body.Model, "language": body.Language, "prompt": body.Prompt, "response_format": "verbose_json"}
	for key, value := range fields {
		if value != "" {
			_ = writer.WriteField(key, value)
		}
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	path := "/v1/audio/transcriptions"
	switch body.Operation {
	case "translate":
		path = "/v1/audio/translations"
	case "ocr":
		path = "/v1/ocr"
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(target.Endpoint, "/")+path, &form)
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", writer.FormDataContentType())
	if target.Authorization != "" {
		request.Header.Set("Authorization", target.Authorization)
	}
	response, err := a.client.Do(request)
	if err != nil {
		return nil, &BackendError{TargetID: target.ID, Retryable: true, RetryAfter: 5 * time.Second, Message: "speech transport failed: " + err.Error(), Cause: err}
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 64<<20))
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		var failure struct {
			Error struct {
				Message string `json:"message"`
			} `json:"error"`
		}
		message := strings.TrimSpace(string(data))
		if json.Unmarshal(data, &failure) == nil && failure.Error.Message != "" {
			message = failure.Error.Message
		}
		// A full GPU (another runtime still holding VRAM) is worth a retry.
		retryable := response.StatusCode >= 500 && strings.Contains(message, "out of memory")
		return nil, &BackendError{TargetID: target.ID, Status: response.StatusCode, Retryable: retryable, RetryAfter: 5 * time.Second, Message: fmt.Sprintf("speech server returned %d: %s", response.StatusCode, truncate([]byte(message), 512))}
	}
	if !json.Valid(data) {
		return nil, fmt.Errorf("speech server returned invalid JSON")
	}
	return data, nil
}

func (a *SpeechAdapter) Observe(_ context.Context, _ domain.WorkloadRequest, _ *domain.ExecutionPlan, h *domain.ExecutionHandle, _ Target) (Observation, error) {
	a.mu.Lock()
	run := a.runs[h.ExternalID]
	a.mu.Unlock()
	if run == nil {
		return Observation{}, fmt.Errorf("speech execution %s is unavailable", h.ExternalID)
	}
	a.mu.Lock()
	done, runErr, output := run.done, run.err, run.output
	a.mu.Unlock()
	if !done {
		return Observation{Status: domain.WorkloadRunning, ProgressStage: "transcribing"}, nil
	}
	if runErr != nil {
		return Observation{}, runErr
	}
	h.Opaque = output
	return Observation{Status: domain.WorkloadSucceeded, Progress: 1}, nil
}

func (a *SpeechAdapter) Cancel(_ context.Context, h *domain.ExecutionHandle, _ Target) error {
	if h == nil {
		return nil
	}
	a.mu.Lock()
	run := a.runs[h.ExternalID]
	delete(a.runs, h.ExternalID)
	a.mu.Unlock()
	if run != nil {
		run.cancel()
	}
	return nil
}

func (a *SpeechAdapter) CollectOutputs(_ context.Context, _ domain.WorkloadRequest, _ *domain.ExecutionPlan, h *domain.ExecutionHandle, _ Target) (json.RawMessage, []string, error) {
	a.mu.Lock()
	run := a.runs[h.ExternalID]
	delete(a.runs, h.ExternalID)
	a.mu.Unlock()
	if run != nil && len(run.output) > 0 {
		return append(json.RawMessage(nil), run.output...), nil, nil
	}
	return append(json.RawMessage(nil), h.Opaque...), nil, nil
}

// ReclaimAccelerator moves the server's models off the GPU (they stay in RAM).
func (a *SpeechAdapter) ReclaimAccelerator(ctx context.Context, target Target) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(target.Endpoint, "/")+"/unload", nil)
	if err != nil {
		return err
	}
	response, err := a.client.Do(request)
	if err != nil {
		return err
	}
	response.Body.Close()
	if response.StatusCode >= 300 {
		return fmt.Errorf("speech unload returned %d", response.StatusCode)
	}
	return nil
}

func (a *SpeechAdapter) Yield(context.Context, *domain.ExecutionHandle, Target) error {
	return ErrUnsupported
}
func (a *SpeechAdapter) Checkpoint(context.Context, *domain.ExecutionHandle, Target) (string, error) {
	return "", ErrUnsupported
}
func (a *SpeechAdapter) Resume(context.Context, domain.WorkloadRequest, *domain.ExecutionPlan, string, Target) (*domain.ExecutionHandle, error) {
	return nil, ErrUnsupported
}
