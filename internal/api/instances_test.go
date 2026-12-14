package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func instanceAPIRequest(t *testing.T, s *Server, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	data, _ := json.Marshal(body)
	r := httptest.NewRequest(method, path, bytes.NewReader(data))
	r.RemoteAddr = "127.0.0.1:12345"
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w
}
func TestInstanceAdminAPIAuthPredictionForceAndDrain(t *testing.T) {
	s, m, cancel := testServer(t)
	defer cancel()
	for _, path := range []string{"/v1/admin/instances", "/v1/admin/probes"} {
		for _, tc := range []struct {
			token  string
			status int
		}{{"", 401}, {"alice-token", 403}, {"admin-token", 200}} {
			w := instanceAPIRequest(t, s, http.MethodGet, path, tc.token, nil)
			if w.Code != tc.status {
				t.Fatalf("%s: %d %s", path, w.Code, w.Body.String())
			}
		}
	}
	spec := domain.InstanceSpec{NodeID: "n", ModelID: "m", ModelPath: "/m.gguf", Cards: []string{"n-gpu0"}, Devices: []string{"CUDA0"}, TensorSplit: []float64{1}, Context: 4096, Slots: 1, MaxRequestTokens: 4096, CacheTypeK: "f16", CacheTypeV: "f16", FlashAttention: "on"}
	resolved := domain.ResolvedInstance{Spec: spec, Identity: capability.Identity{GGUF: capability.File{Path: "/m.gguf", Size: 1, MTimeNS: 1}}, FreeMiB: map[string]float64{"n-gpu0": 1}}
	m.SetNodeControl(func(ctx context.Context, node, command string, args map[string]any, key string) (map[string]any, error) {
		var result map[string]any
		if command == "resolve_instance" {
			b, _ := json.Marshal(resolved)
			_ = json.Unmarshal(b, &result)
		} else {
			result = map[string]any{"state": "starting"}
		}
		return result, nil
	})
	o := capability.LoadObservation{Model: "m", Identity: resolved.Identity, Cards: spec.Cards, Config: spec.CapabilityConfig(), Outcome: "loaded", Buffers: map[string]capability.Buffers{"n-gpu0": {Model: 1000, KV: 1000}}}
	backing, _ := s.capabilityStore()
	if err := backing.AppendCapability(context.Background(), capability.Record{ID: "unfit", At: time.Now(), Kind: "load", Load: &o}); err != nil {
		t.Fatal(err)
	}
	w := instanceAPIRequest(t, s, http.MethodPost, "/v1/admin/instances", "admin-token", spec)
	if w.Code != 422 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	var refused struct {
		Prediction capability.Prediction `json:"prediction"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &refused)
	if !refused.Prediction.Known || refused.Prediction.Fits {
		t.Fatal(w.Body.String())
	}
	var request map[string]any
	b, _ := json.Marshal(spec)
	_ = json.Unmarshal(b, &request)
	request["force"] = true
	w = instanceAPIRequest(t, s, http.MethodPost, "/v1/admin/instances", "admin-token", request)
	if w.Code != 202 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	var created domain.ModelInstance
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	w = instanceAPIRequest(t, s, http.MethodDelete, "/v1/admin/instances/"+created.ID, "admin-token", nil)
	if w.Code != 202 {
		t.Fatalf("%d %s", w.Code, w.Body.String())
	}
	durable, _ := s.workloadStore.(store.InstanceStore).GetInstance(context.Background(), created.ID)
	if durable.DesiredState != "stopped" {
		t.Fatal(durable)
	}
}
