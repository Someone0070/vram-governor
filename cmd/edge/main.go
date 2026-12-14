package main

import (
	"flag"
	"log"
	"net"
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
	srv := &http.Server{Addr: cfg.ListenAddr, Handler: proxy.TLSHandler()}
	if cfg.HTTPListenAddr != "" {
		startOptionalHTTPListener(cfg.HTTPListenAddr, proxy.HTTPHandler())
	}
	if err = srv.ListenAndServeTLS(cfg.TLSCertFile, cfg.TLSKeyFile); err != nil && err != http.ErrServerClosed {
		log.Fatal("edge listener stopped")
	}
}

func startOptionalHTTPListener(addr string, handler http.Handler) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		log.Printf("LAN HTTP listener failed to bind at %s: %v; HTTPS listener remains active", addr, err)
		return
	}
	log.Printf("LAN HTTP listener serving tokenless LAN clients at %s", addr)
	go func() {
		err := (&http.Server{Handler: handler}).Serve(listener)
		if err != nil && err != http.ErrServerClosed {
			log.Printf("LAN HTTP listener stopped: %v; HTTPS listener remains active", err)
		}
	}()
}
