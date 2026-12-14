package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"vram-governor/internal/domain"
)

func TestAcceleratorReservationAdminAPI(t *testing.T) {
	srv, _, cancel := testServer(t)
	defer cancel()
	if _, err := srv.nodes.UpsertNode(context.Background(), &domain.Node{ID: "node", Name: "node", Accelerators: []domain.Accelerator{{ID: "node-gpu0", Model: "GPU"}}}); err != nil {
		t.Fatal(err)
	}
	handler := srv.Handler()
	login := httptest.NewRequest(http.MethodPost, "/auth/session", strings.NewReader(`{"token":"admin-token","kind":"admin"}`))
	login.Header.Set("Content-Type", "application/json")
	login.RemoteAddr = "127.0.0.1:1234"
	loginResponse := httptest.NewRecorder()
	handler.ServeHTTP(loginResponse, login)
	if loginResponse.Code != http.StatusOK {
		t.Fatalf("login: %d %s", loginResponse.Code, loginResponse.Body.String())
	}
	var session struct {
		CSRF string `json:"csrf_token"`
	}
	if err := json.Unmarshal(loginResponse.Body.Bytes(), &session); err != nil {
		t.Fatal(err)
	}
	cookies := loginResponse.Result().Cookies()
	if len(cookies) == 0 {
		t.Fatal("admin cookie missing")
	}
	put := httptest.NewRequest(http.MethodPut, "/admin/api/accelerators/node-gpu0/reservation", strings.NewReader(`{"reserved_for":"comfy"}`))
	put.RemoteAddr = "127.0.0.1:1234"
	put.Header.Set("Content-Type", "application/json")
	put.Header.Set("Idempotency-Key", "reserve-gpu0")
	put.Header.Set("X-CSRF-Token", session.CSRF)
	put.AddCookie(cookies[0])
	putResponse := httptest.NewRecorder()
	handler.ServeHTTP(putResponse, put)
	if putResponse.Code != http.StatusOK || !strings.Contains(putResponse.Body.String(), `"reserved_for":"comfy"`) {
		t.Fatalf("PUT: %d %s", putResponse.Code, putResponse.Body.String())
	}
	get := httptest.NewRequest(http.MethodGet, "/admin/api/accelerators/node-gpu0/reservation", nil)
	get.RemoteAddr = "127.0.0.1:1234"
	get.AddCookie(cookies[0])
	getResponse := httptest.NewRecorder()
	handler.ServeHTTP(getResponse, get)
	if getResponse.Code != http.StatusOK || !strings.Contains(getResponse.Body.String(), `"reserved_for":"comfy"`) {
		t.Fatalf("GET: %d %s", getResponse.Code, getResponse.Body.String())
	}
	usesPut := httptest.NewRequest(http.MethodPut, "/admin/api/accelerators/node-gpu0/reservation", strings.NewReader(`{"uses":["mining","comfy","comfy"]}`))
	usesPut.RemoteAddr = "127.0.0.1:1234"
	usesPut.Header.Set("Content-Type", "application/json")
	usesPut.Header.Set("Idempotency-Key", "reserve-gpu0-uses")
	usesPut.Header.Set("X-CSRF-Token", session.CSRF)
	usesPut.AddCookie(cookies[0])
	usesResponse := httptest.NewRecorder()
	handler.ServeHTTP(usesResponse, usesPut)
	if usesResponse.Code != http.StatusOK || !strings.Contains(usesResponse.Body.String(), `"uses":["comfy","mining"]`) || !strings.Contains(usesResponse.Body.String(), `"reserved_for":"comfy"`) {
		t.Fatalf("uses PUT: %d %s", usesResponse.Code, usesResponse.Body.String())
	}
	bothPut := httptest.NewRequest(http.MethodPut, "/admin/api/accelerators/node-gpu0/reservation", strings.NewReader(`{"uses":[],"reserved_for":"none"}`))
	bothPut.RemoteAddr = "127.0.0.1:1234"
	bothPut.Header.Set("Content-Type", "application/json")
	bothPut.Header.Set("Idempotency-Key", "reserve-gpu0-both")
	bothPut.Header.Set("X-CSRF-Token", session.CSRF)
	bothPut.AddCookie(cookies[0])
	bothResponse := httptest.NewRecorder()
	handler.ServeHTTP(bothResponse, bothPut)
	if bothResponse.Code != http.StatusBadRequest {
		t.Fatalf("both fields status=%d body=%s", bothResponse.Code, bothResponse.Body.String())
	}
}
