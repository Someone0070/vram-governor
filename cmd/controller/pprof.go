package main

import (
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"strings"
)

// startProfiler serves Go's pprof on a loopback address named by
// VG_PPROF_ADDR (for example 127.0.0.1:6060). It is off unless set, and it
// refuses non-loopback addresses so it is never reachable through the edge.
func startProfiler() {
	addr := strings.TrimSpace(os.Getenv("VG_PPROF_ADDR"))
	if addr == "" {
		return
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil || (host != "127.0.0.1" && host != "::1" && host != "localhost") {
		return
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	go func() { _ = http.ListenAndServe(addr, mux) }()
}
