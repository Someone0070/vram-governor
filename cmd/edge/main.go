package main

import (
	"flag"
	"log"
	"net/http"
	"vram-governor/internal/edge"
)

func main() {
	path := flag.String("config", "/etc/vram-governor/edge.yaml", "edge configuration YAML")
	flag.Parse()
	cfg, err := edge.LoadConfig(*path)
	if err != nil {
		log.Fatal(err)
	}
	proxy := edge.New(cfg)
	defer proxy.Close()
	// Streams and queue waits deliberately have no HTTP deadlines.
	srv := &http.Server{Addr: cfg.ListenAddr, Handler: proxy}
	if err = srv.ListenAndServeTLS(cfg.TLSCertFile, cfg.TLSKeyFile); err != nil && err != http.ErrServerClosed {
		log.Fatal("edge listener stopped")
	}
}
