package api

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"vram-governor/internal/workflowtpl"
)

func TestImageURLSchemeUsesEdgeMetadataOnlyOnTrustedCoreSocket(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
	request.Host = "controller.example:8083"
	request.Header.Set("X-VRAM-Edge-Scheme", "http")
	if got := imageURLScheme(request); got != "http" {
		t.Fatalf("direct plaintext scheme=%q want http", got)
	}
	request = request.WithContext(context.WithValue(request.Context(), trustedSocketKey{}, true))
	if got := imageURLScheme(request); got != "http" {
		t.Fatalf("trusted edge scheme=%q want http", got)
	}
	request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
	request.Header.Set("X-VRAM-Edge-Scheme", "http")
	request = request.WithContext(context.WithValue(request.Context(), trustedSocketKey{}, true))
	request.Header.Set("X-VRAM-Edge-Scheme", "https")
	if got := imageURLScheme(request); got != "https" {
		t.Fatalf("trusted TLS edge scheme=%q want https", got)
	}
	request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
	request.Header.Set("X-VRAM-Edge-Scheme", "http")
	request.TLS = &tls.ConnectionState{}
	if got := imageURLScheme(request); got != "https" {
		t.Fatalf("untrusted spoofed header scheme=%q want https from TLS", got)
	}
}

func TestOpenAIImageParamsMapping(t *testing.T) {
	tpl := &workflowtpl.Template{}
	if err := json.Unmarshal([]byte(testWorkflow), tpl); err != nil {
		t.Fatal(err)
	}
	seed, neg := int64(100), "blur"
	params, err := openAIImageParams(tpl, openAIImageRequest{Prompt: "a fox", Size: "1280x768", Seed: &seed, NegativePrompt: &neg, Params: map[string]any{"width": 1024}}, 2)
	if err != nil {
		t.Fatal(err)
	}
	if params["prompt"] != "a fox" || params["width"] != 1024 || params["height"] != nil || params["seed"] != int64(102) || params["negative_prompt"] != "blur" {
		t.Fatalf("params = %v", params)
	}
	if _, err := openAIImageParams(tpl, openAIImageRequest{Prompt: "a", Size: "big"}, 0); err == nil {
		t.Fatal("malformed size accepted")
	}
	noSize := &workflowtpl.Template{ID: "fixed", Params: []workflowtpl.Param{{Name: "prompt"}}}
	if _, err := openAIImageParams(noSize, openAIImageRequest{Prompt: "a", Size: "512x512"}, 0); err == nil {
		t.Fatal("size on a fixed-size workflow accepted")
	}
	if p, err := openAIImageParams(noSize, openAIImageRequest{Prompt: "a", Size: "auto", Quality: "hd", Style: "vivid"}, 0); err != nil || len(p) != 1 {
		t.Fatalf("OpenAI defaults must be ignored, got %v %v", p, err)
	}
}

func TestOpenAIImagesRejectsBadRequests(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	withTestWorkflow(t, srv)
	cases := map[string]struct {
		body map[string]any
		code int
	}{
		"no prompt":     {map[string]any{"model": "image-test"}, http.StatusBadRequest},
		"too many":      {map[string]any{"model": "image-test", "prompt": "a", "n": 5}, http.StatusBadRequest},
		"bad format":    {map[string]any{"model": "image-test", "prompt": "a", "response_format": "png"}, http.StatusBadRequest},
		"unknown model": {map[string]any{"model": "midjourney", "prompt": "a"}, http.StatusNotFound},
	}
	for name, c := range cases {
		response := request(t, srv.Handler(), http.MethodPost, "/v1/images/generations", "alice-token", c.body)
		if response.Code != c.code {
			t.Errorf("%s: status=%d body=%s", name, response.Code, response.Body.String())
		}
	}
}
