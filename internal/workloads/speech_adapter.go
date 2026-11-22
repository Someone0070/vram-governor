package workloads

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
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
	// progress, as the speech server last reported it (polled at most once
	// a second while the job runs)
	progress   speechProgress
	progressAt time.Time
}

// speechProgress is the speech server's report for one job: the stage, and
// seconds of audio done out of the file's length.
type speechProgress struct {
	Stage     string  `json:"stage"`
	AudioSecs float64 `json:"audio_seconds"`
	DoneSecs  float64 `json:"done_seconds"`
	Estimated bool    `json:"estimated"`
}

// SpeechAdapter sends jobs to a rig's speech server, which keeps its models
// in host RAM and uses the GPU only while the scheduler's lease is held.
type SpeechAdapter struct {
	client    *http.Client
	artifacts artifacts.Store
	mu        sync.Mutex
	runs      map[string]*speechRun
	speeds    map[string]*speechSpeed // target + model -> learned speed
	busyUntil map[string]time.Time
}

// speechSpeed is a moving average of seconds of media handled per second of
// wall time, measured from the LB (so it includes model loads and the
// transfer), per route and model.
type speechSpeed struct {
	realtime float64
	samples  int
}

// SpeedRanker is implemented by adapters whose routes for the same model
// differ in speed in ways the LLM pool calibration does not describe.
type SpeedRanker interface {
	// LearnedSpeed is how fast target runs model (higher is faster) and how
	// many finished jobs the figure rests on.
	LearnedSpeed(targetID, model string) (float64, int)
}

const speechSpeedMinSamples = 2

// LearnedSpeed reports an adapter's learned speed for a route and model, for
// adapters that track one (speech); ok is false otherwise.
func (m *Manager) LearnedSpeed(adapterName, targetID, model string) (float64, int, bool) {
	m.mu.RLock()
	adapter := m.adapters[adapterName]
	m.mu.RUnlock()
	ranker, ok := adapter.(SpeedRanker)
	if !ok {
		return 0, 0, false
	}
	speed, samples := ranker.LearnedSpeed(targetID, model)
	return speed, samples, true
}

func (a *SpeechAdapter) LearnedSpeed(targetID, model string) (float64, int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if entry := a.speeds[targetID+"|"+model]; entry != nil {
		return entry.realtime, entry.samples
	}
	return 0, 0
}

func (a *SpeechAdapter) observeSpeed(targetID, model string, output json.RawMessage, wall time.Duration) {
	var reply struct {
		Duration float64 `json:"duration"`
	}
	if json.Unmarshal(output, &reply) != nil || reply.Duration <= 0 || wall <= 0 {
		return
	}
	sample := reply.Duration / wall.Seconds()
	a.mu.Lock()
	defer a.mu.Unlock()
	key := targetID + "|" + model
	entry := a.speeds[key]
	if entry == nil {
		a.speeds[key] = &speechSpeed{realtime: sample, samples: 1}
		return
	}
	entry.realtime += 0.3 * (sample - entry.realtime)
	entry.samples++
}

// speechSpeedPreference orders two routes for the same model by learned speed
// once both have enough samples: -1 when left is clearly faster.
func speechSpeedPreference(ranker SpeedRanker, left, right Target, model string) int {
	leftSpeed, leftSamples := ranker.LearnedSpeed(left.ID, model)
	rightSpeed, rightSamples := ranker.LearnedSpeed(right.ID, model)
	if leftSamples < speechSpeedMinSamples || rightSamples < speechSpeedMinSamples {
		return 0
	}
	switch {
	case leftSpeed > rightSpeed*1.15:
		return -1
	case rightSpeed > leftSpeed*1.15:
		return 1
	}
	return 0
}

func NewSpeechAdapter(store artifacts.Store) *SpeechAdapter {
	// No whole-request timeout: an hour of audio takes minutes. Cancel stops it.
	return &SpeechAdapter{client: &http.Client{}, artifacts: store, runs: make(map[string]*speechRun), speeds: make(map[string]*speechSpeed), busyUntil: make(map[string]time.Time)}
}

func (a *SpeechAdapter) targetBusy(targetID string, now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.busyUntil[targetID].After(now)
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
		output, runErr := a.execute(runCtx, body, target, id)
		if runErr == nil {
			a.observeSpeed(target.ID, body.Model, output, time.Since(run.started))
		}
		a.mu.Lock()
		run.done, run.output, run.err, run.finished = true, output, runErr, time.Now()
		a.mu.Unlock()
	}()
	return &domain.ExecutionHandle{ExternalID: id, StartedAt: run.started.UTC()}, nil
}

func (a *SpeechAdapter) execute(ctx context.Context, body SpeechRequest, target Target, runID string) (json.RawMessage, error) {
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
	request.Header.Set("X-VG-Job", runID) // the speech server reports progress under it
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
		lowerMessage := strings.ToLower(message)
		retryable := response.StatusCode >= 500 && (strings.Contains(lowerMessage, "out of memory") || strings.Contains(lowerMessage, "gpu busy"))
		if retryable && (strings.Contains(lowerMessage, "out of memory") || strings.Contains(lowerMessage, "gpu busy")) {
			a.mu.Lock()
			if a.busyUntil == nil {
				a.busyUntil = make(map[string]time.Time)
			}
			a.busyUntil[target.ID] = time.Now().Add(5 * time.Second)
			a.mu.Unlock()
		}
		return nil, &BackendError{TargetID: target.ID, Status: response.StatusCode, Retryable: retryable, RetryAfter: 5 * time.Second, Message: fmt.Sprintf("speech server returned %d: %s", response.StatusCode, truncate([]byte(message), 512))}
	}
	if !json.Valid(data) {
		return nil, fmt.Errorf("speech server returned invalid JSON")
	}
	return data, nil
}

func (a *SpeechAdapter) Observe(ctx context.Context, _ domain.WorkloadRequest, _ *domain.ExecutionPlan, h *domain.ExecutionHandle, target Target) (Observation, error) {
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
		progress := a.pollProgress(ctx, run, h.ExternalID, target)
		observation := Observation{Status: domain.WorkloadRunning, ProgressStage: "transcribing"}
		if progress.Stage != "" {
			observation.ProgressStage = progress.Stage
		}
		if progress.AudioSecs > 0 {
			// seconds of audio: the console turns them into a countdown
			observation.ProgressCurrent = int(progress.DoneSecs)
			observation.ProgressTotal = int(math.Ceil(progress.AudioSecs))
			observation.Progress = math.Min(0.99, progress.DoneSecs/progress.AudioSecs)
		}
		return observation, nil
	}
	if runErr != nil {
		return Observation{}, runErr
	}
	h.Opaque = output
	return Observation{Status: domain.WorkloadSucceeded, Progress: 1}, nil
}

// pollProgress asks the speech server how far the job is, at most once a
// second; an unreachable or older server just reports nothing.
func (a *SpeechAdapter) pollProgress(ctx context.Context, run *speechRun, runID string, target Target) speechProgress {
	a.mu.Lock()
	cached, at := run.progress, run.progressAt
	a.mu.Unlock()
	if time.Since(at) < time.Second {
		return cached
	}
	ctx, done := context.WithTimeout(ctx, 2*time.Second)
	defer done()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(target.Endpoint, "/")+"/progress/"+runID, nil)
	if err != nil {
		return cached
	}
	if target.Authorization != "" {
		request.Header.Set("Authorization", target.Authorization)
	}
	var fresh speechProgress
	if response, err := a.client.Do(request); err == nil {
		if response.StatusCode == http.StatusOK {
			_ = json.NewDecoder(io.LimitReader(response.Body, 1<<16)).Decode(&fresh)
		}
		response.Body.Close()
	}
	a.mu.Lock()
	if fresh.Stage != "" {
		run.progress = fresh
	}
	run.progressAt = time.Now()
	cached = run.progress
	a.mu.Unlock()
	return cached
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

// gpuOccupiedByOthers reports, per candidate, whether another runtime on one
// of its GPUs has a model loaded or work running (using that route first
// means evicting it).
func (m *Manager) gpuOccupiedByOthers(candidates []Target) map[string]bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]bool, len(candidates))
	for _, candidate := range candidates {
		gpus := targetAccelerators(candidate)
		for _, other := range m.targets {
			if other.ID == candidate.ID || (len(other.ResidentModels) == 0 && other.Active == 0) {
				continue
			}
			for _, gpu := range targetAccelerators(other) {
				if containsString(gpus, gpu) && gpu != "" {
					out[candidate.ID] = true
				}
			}
		}
	}
	return out
}
