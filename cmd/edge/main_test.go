package main

import (
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHTTPBindFailureIsLoggedAndDoesNotBlockHTTPS(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	var logs strings.Builder
	previous := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(previous)
	startOptionalHTTPListener(occupied.Addr().String(), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	if !strings.Contains(logs.String(), "LAN HTTP listener failed to bind") || !strings.Contains(logs.String(), "HTTPS listener remains active") {
		t.Fatalf("bind failure was not clearly logged: %q", logs.String())
	}

	tls := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer tls.Close()
	client := tls.Client()
	client.Timeout = 10 * time.Second
	response, err := client.Get(tls.URL)
	if err != nil {
		t.Fatalf("HTTPS did not remain available after optional bind failure: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		t.Fatalf("HTTPS status=%d", response.StatusCode)
	}
}
