package api

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestTranscriptionFormatsCarryTimestamps(t *testing.T) {
	var out map[string]any
	_ = json.Unmarshal([]byte(`{"text":"Hi there. Bye.","duration":3.5,"model":"parakeet-tdt-0.6b-v3",
		"segments":[{"id":0,"start":0,"end":1.2,"text":"Hi there."},{"id":1,"start":2.05,"end":3.5,"text":"Bye."}],
		"words":[{"word":"Hi","start":0,"end":0.4},{"word":"there.","start":0.5,"end":1.2},{"word":"Bye.","start":2.05,"end":3.5}]}`), &out)

	rec := httptest.NewRecorder()
	writeTranscription(rec, out, "json", "transcribe")
	var plain map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &plain)
	if plain["text"] != "Hi there. Bye." || len(plain["segments"].([]any)) != 2 || len(plain["words"].([]any)) != 3 {
		t.Fatalf("json lacks timestamps: %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	writeTranscription(rec, out, "srt", "transcribe")
	if want := "1\n00:00:00,000 --> 00:00:01,200\nHi there.\n\n2\n00:00:02,050 --> 00:00:03,500\nBye.\n\n"; rec.Body.String() != want {
		t.Fatalf("srt:\n%q\nwant\n%q", rec.Body.String(), want)
	}

	rec = httptest.NewRecorder()
	writeTranscription(rec, out, "vtt", "transcribe")
	if body := rec.Body.String(); !strings.HasPrefix(body, "WEBVTT\n\n00:00:00.000 --> 00:00:01.200\nHi there.\n\n") || !strings.Contains(rec.Header().Get("Content-Type"), "text/vtt") {
		t.Fatalf("vtt: %q", body)
	}

	rec = httptest.NewRecorder()
	writeTranscription(rec, out, "verbose_json", "transcribe")
	if !strings.Contains(rec.Body.String(), `"words"`) || !strings.Contains(rec.Body.String(), `"task":"transcribe"`) {
		t.Fatalf("verbose_json: %s", rec.Body.String())
	}
}
