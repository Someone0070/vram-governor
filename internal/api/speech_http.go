package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"mime"
	"net/http"
	"path/filepath"
	"strings"

	"vram-governor/internal/domain"
	"vram-governor/internal/workloads"
)

// speechModelAliases maps OpenAI's transcription model names onto the speech
// server's Whisper.
var speechModelAliases = map[string]string{"": "whisper-large-v3", "whisper-1": "whisper-large-v3", "gpt-4o-transcribe": "whisper-large-v3", "gpt-4o-mini-transcribe": "whisper-large-v3", "ocr": "pp-ocrv5"}

func speechModel(requested string) string {
	if alias, ok := speechModelAliases[strings.TrimSpace(requested)]; ok {
		return alias
	}
	return strings.TrimSpace(requested)
}

// speechTargetServes reports whether an enabled speech server route serves
// model for this principal.
func (s *Server) speechTargetServes(p Principal, model string) bool {
	if !allowsAdapter(p, "speech") {
		return false
	}
	for _, target := range s.workloads.Targets() {
		if target.Adapter == "speech" && target.Enabled && !target.Quarantined && containsModel(target.Models, model) {
			return true
		}
	}
	return false
}

func containsModel(models []string, model string) bool {
	for _, candidate := range models {
		if candidate == model {
			return true
		}
	}
	return false
}

// runSpeech queues one speech job and waits for the server's JSON reply.
// An edge-held request outlives this connection (the edge reattaches after a
// controller restart), so only a direct client's disconnect cancels the job.
func (s *Server) runSpeech(r *http.Request, p Principal, body workloads.SpeechRequest) (map[string]any, int, error) {
	payload, _ := json.Marshal(body)
	_, defaultWait := s.openAIQueueDefaults()
	priority, queuePolicy, maxWait := openAISchedulingControls(r, p, nil, "", nil, "wait", defaultWait)
	req := domain.WorkloadRequest{Plane: domain.PlaneOpenAI, Adapter: "speech", WorkloadType: workloads.WorkloadTypeSpeech, Payload: payload, QoS: domain.QoSInteractive, Priority: priority, QueuePolicy: queuePolicy, Disruption: domain.DisruptionLocked, Egress: domain.EgressLocalOnly}
	if err := s.prepareRequest(r, p, &req); err != nil {
		return nil, http.StatusForbidden, err
	}
	row, _, err := s.workloads.Submit(r.Context(), req)
	if err != nil {
		return nil, http.StatusBadRequest, err
	}
	if row.Status == domain.WorkloadWaiting || row.Status == domain.WorkloadQueued {
		if _, waitErr := s.waitForOpenAIAdmission(r.Context(), row.Request.ID, maxWait, nil); waitErr != nil {
			if errors.Is(waitErr, errOpenAIQueueWaitExceeded) || r.Context().Err() != nil && req.EdgeRequestID == "" {
				_ = s.workloads.CancelWithReason(context.Background(), row.Request.ID, row.Request.OwnerID, false, "HTTP speech admission ended: "+waitErr.Error())
			}
			return nil, http.StatusServiceUnavailable, waitErr
		}
	}
	workloadID, ownerID := row.Request.ID, row.Request.OwnerID
	row, err = s.workloads.Wait(r.Context(), workloadID)
	if err != nil {
		if r.Context().Err() != nil && req.EdgeRequestID == "" {
			_ = s.workloads.CancelWithReason(context.Background(), workloadID, ownerID, false, "HTTP speech client disconnected")
		}
		return nil, http.StatusServiceUnavailable, err
	}
	if row.Status != domain.WorkloadSucceeded {
		reason := row.Error
		if reason == "" {
			reason = row.Decision.Blocker
		}
		return nil, http.StatusServiceUnavailable, fmt.Errorf("speech job %s: %s", row.Status, reason)
	}
	var out map[string]any
	if err := json.Unmarshal(row.InlineOutput, &out); err != nil {
		return nil, http.StatusInternalServerError, fmt.Errorf("speech output: %w", err)
	}
	return out, http.StatusOK, nil
}

// writeTranscription answers in the OpenAI response_format. Every format
// but text carries timestamps: segments always, words where the model times
// them (json keeps OpenAI's "text" and adds them beside it).
func writeTranscription(w http.ResponseWriter, out map[string]any, format, task string) {
	text, _ := out["text"].(string)
	switch format {
	case "text":
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(text))
	case "srt", "vtt":
		contentType := "application/x-subrip; charset=utf-8"
		if format == "vtt" {
			contentType = "text/vtt; charset=utf-8"
		}
		w.Header().Set("Content-Type", contentType)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(subtitles(out["segments"], format)))
	case "verbose_json":
		verbose := map[string]any{"task": task, "text": text, "duration": out["duration"], "segments": out["segments"], "model": out["model"]}
		if words, ok := out["words"]; ok {
			verbose["words"] = words
		}
		writeJSON(w, http.StatusOK, verbose)
	default:
		plain := map[string]any{"text": text, "duration": out["duration"], "segments": out["segments"]}
		if words, ok := out["words"]; ok {
			plain["words"] = words
		}
		writeJSON(w, http.StatusOK, plain)
	}
}

// subtitles renders segments ([{start, end, text}]) as SRT or WebVTT.
func subtitles(segments any, format string) string {
	rows, _ := segments.([]any)
	var b strings.Builder
	separator := ","
	if format == "vtt" {
		b.WriteString("WEBVTT\n\n")
		separator = "."
	}
	stamp := func(seconds float64) string {
		ms := int64(math.Round(seconds * 1000))
		return fmt.Sprintf("%02d:%02d:%02d%s%03d", ms/3600000, ms/60000%60, ms/1000%60, separator, ms%1000)
	}
	cue := 0
	for _, row := range rows {
		segment, _ := row.(map[string]any)
		start, _ := segment["start"].(float64)
		end, _ := segment["end"].(float64)
		text, _ := segment["text"].(string)
		if strings.TrimSpace(text) == "" {
			continue
		}
		cue++
		if format == "srt" {
			fmt.Fprintf(&b, "%d\n", cue)
		}
		fmt.Fprintf(&b, "%s --> %s\n%s\n\n", stamp(start), stamp(end), strings.TrimSpace(text))
	}
	return b.String()
}

// handleOCR is POST /v1/ocr: multipart "file" (an image) -> {"text", "lines"}.
// Not an OpenAI route; PP-OCRv5 on the speech server reads it.
func (s *Server) handleOCR(w http.ResponseWriter, r *http.Request) {
	if s.workloadsUnavailable(w) {
		return
	}
	p, ok := s.requirePrincipal(w, r, "inference:submit")
	if !ok {
		return
	}
	if s.artifacts == nil {
		writeOpenAIError(w, http.StatusServiceUnavailable, "artifact store is unavailable", "server_error")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, 64<<20)
	release, ok := acquireUploadParse(r.Context())
	if !ok {
		writeOpenAIError(w, http.StatusServiceUnavailable, "client went away while waiting to upload", "server_error")
		return
	}
	parseErr := r.ParseMultipartForm(uploadMemory)
	release() // the file is on disk now; the job wait below needs no slot
	if err := parseErr; err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "expected multipart/form-data with an image of at most 64 MB", "invalid_request_error")
		return
	}
	model := speechModel(r.FormValue("model"))
	if model == "whisper-large-v3" {
		model = "pp-ocrv5"
	}
	if !s.speechTargetServes(p, model) {
		writeOpenAIErrorCode(w, http.StatusNotFound, fmt.Sprintf("no speech server serves %q", model), "invalid_request_error", "model_not_found")
		return
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		writeOpenAIError(w, http.StatusBadRequest, "file is required", "invalid_request_error")
		return
	}
	defer file.Close()
	mediaType := header.Header.Get("Content-Type")
	if mediaType == "" || mediaType == "application/octet-stream" {
		mediaType = mime.TypeByExtension(strings.ToLower(filepath.Ext(header.Filename)))
	}
	if !strings.HasPrefix(mediaType, "image/") {
		writeOpenAIError(w, http.StatusBadRequest, "file must be an image", "invalid_request_error")
		return
	}
	artifact, err := s.artifacts.Put(r.Context(), p.OwnerID, "", filepath.Base(header.Filename), strings.SplitN(mediaType, ";", 2)[0], file)
	dropUploadTemp(r, file)
	if err != nil {
		writeOpenAIError(w, http.StatusInternalServerError, "store upload: "+err.Error(), "server_error")
		return
	}
	out, status, err := s.runSpeech(r, p, workloads.SpeechRequest{Operation: "ocr", Model: model, Artifact: artifact.ID, Filename: filepath.Base(header.Filename)})
	if err != nil {
		writeOpenAIError(w, status, err.Error(), "server_error")
		return
	}
	writeJSON(w, http.StatusOK, out)
}
