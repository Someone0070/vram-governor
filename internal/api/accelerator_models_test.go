package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"vram-governor/internal/domain"
	"vram-governor/internal/workloads"
)

func acceleratorModelsAdmin(t *testing.T, srv *Server) (http.Handler, []*http.Cookie, string) {
	t.Helper()
	handler := srv.Handler()
	login := httptest.NewRequest(http.MethodPost, "/auth/session", strings.NewReader(`{"token":"admin-token","kind":"admin"}`))
	login.Header.Set("Content-Type", "application/json")
	login.RemoteAddr = "127.0.0.1:1234"
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, login)
	if response.Code != http.StatusOK {
		t.Fatalf("login: %d %s", response.Code, response.Body.String())
	}
	var session struct {
		CSRF string `json:"csrf_token"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &session); err != nil {
		t.Fatal(err)
	}
	return handler, response.Result().Cookies(), session.CSRF
}

func TestAcceleratorModelsAdminAPIValidationOfferedAndUnknown(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	if _, err := srv.nodes.UpsertNode(context.Background(), &domain.Node{ID: "node", Name: "node", Accelerators: []domain.Accelerator{{ID: "gpu0", Model: "RTX"}, {ID: "gpu1", Model: "RTX"}}}); err != nil {
		t.Fatal(err)
	}
	srv.workloads.RegisterTarget(workloads.Target{ID: "llm", Adapter: "llamacpp", AcceleratorID: "gpu0", CompanionAcceleratorIDs: []string{"gpu1"}, Models: []string{"zeta", "alpha", "alpha"}, Enabled: true})
	srv.workloads.RegisterTarget(workloads.Target{ID: "disabled", Adapter: "llamacpp", AcceleratorID: "gpu0", Models: []string{"hidden"}, Enabled: false})
	srv.workloads.RegisterTarget(workloads.Target{ID: "other", Adapter: "mock", AcceleratorID: "gpu0", Models: []string{"ignored"}, Enabled: true})
	handler, cookies, csrf := acceleratorModelsAdmin(t, srv)
	put := func(id, key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPut, "/admin/api/accelerators/"+id+"/models", strings.NewReader(body))
		req.RemoteAddr = "127.0.0.1:1234"
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		req.Header.Set("X-CSRF-Token", csrf)
		for _, cookie := range cookies {
			req.AddCookie(cookie)
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		return res
	}
	if got := put("gpu0", "allow-1", `{"models":["alpha"]}`); got.Code != http.StatusOK {
		t.Fatalf("PUT: %d %s", got.Code, got.Body.String())
	}
	get := httptest.NewRequest(http.MethodGet, "/admin/api/accelerators/gpu0/models", nil)
	get.RemoteAddr = "127.0.0.1:1234"
	for _, cookie := range cookies {
		get.AddCookie(cookie)
	}
	getResponse := httptest.NewRecorder()
	handler.ServeHTTP(getResponse, get)
	var payload struct {
		Models  []string `json:"models"`
		Offered []string `json:"offered"`
	}
	if getResponse.Code != http.StatusOK || json.Unmarshal(getResponse.Body.Bytes(), &payload) != nil {
		t.Fatalf("GET: %d %s", getResponse.Code, getResponse.Body.String())
	}
	if strings.Join(payload.Models, ",") != "alpha" || strings.Join(payload.Offered, ",") != "alpha,zeta" {
		t.Fatalf("GET payload=%+v", payload)
	}
	if got := put("gpu0", "", `{"models":["alpha"]}`); got.Code != http.StatusBadRequest {
		t.Fatalf("missing idempotency: %d", got.Code)
	}
	if got := put("absent", "absent-1", `{"models":[]}`); got.Code != http.StatusNotFound {
		t.Fatalf("unknown accelerator: %d", got.Code)
	}
	for name, body := range map[string]string{
		"duplicate": `{"models":["alpha","alpha"]}`,
		"empty":     `{"models":[""]}`,
		"long":      fmt.Sprintf(`{"models":[%q]}`, strings.Repeat("x", 201)),
		"too-many":  `{"models":["` + strings.Repeat("x", 0) + `"]}`,
	} {
		if name == "too-many" {
			values := make([]string, 65)
			for i := range values {
				values[i] = fmt.Sprintf("m%d", i)
			}
			data, _ := json.Marshal(map[string][]string{"models": values})
			body = string(data)
		}
		if got := put("gpu0", "bad-"+name, body); got.Code != http.StatusBadRequest {
			t.Errorf("%s: got %d body=%s", name, got.Code, got.Body.String())
		}
	}
}
