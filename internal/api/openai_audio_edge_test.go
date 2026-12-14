package api

import (
	"context"
	"net/http/httptest"
	"testing"

	"vram-governor/internal/domain"
)

func TestAudioEdgeSubmissionIsIdempotent(t *testing.T) {
	srv, manager, cancel := testServer(t)
	defer cancel()
	r := httptest.NewRequest("POST", "/v1/audio/speech", nil)
	r.Header.Set("X-VRAM-Edge-Request", "audio-edge-test-id")
	req := domain.WorkloadRequest{Plane: domain.PlaneOpenAI, Adapter: "mock", OwnerID: "alice-owner", PrincipalID: "alice", Payload: []byte(`{"test":true}`)}
	first, err := srv.submitEdgeAware(r, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = manager.Wait(context.Background(), first.Request.ID); err != nil {
		t.Fatal(err)
	}
	second, err := srv.submitEdgeAware(r, req)
	if err != nil {
		t.Fatal(err)
	}
	if first.Request.ID != second.Request.ID || second.Request.EdgeRequestID != "audio-edge-test-id" {
		t.Fatalf("first=%s second=%s edge=%q", first.Request.ID, second.Request.ID, second.Request.EdgeRequestID)
	}
}
