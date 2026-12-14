package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"
	"vram-governor/internal/api"
)

func listenCoreSocket(path string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("core socket path exists and is not a socket")
		}
		conn, dialErr := net.DialTimeout("unix", path, time.Second)
		if dialErr == nil {
			conn.Close()
			return nil, fmt.Errorf("core socket is already in use")
		}
		if err = os.Remove(path); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err = os.Chmod(path, 0660); err != nil {
		listener.Close()
		return nil, err
	}
	return listener, nil
}

// serveCore keeps the private listener independent of the public TLS listener.
func serveCore(ctx context.Context, cfg *api.Config, srv *api.Server) error {
	public := &http.Server{Addr: cfg.ListenAddr, Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}
	servers := []*http.Server{public}
	errorsCh := make(chan error, 2)
	if cfg.CoreSocketPath != "" {
		listener, err := listenCoreSocket(cfg.CoreSocketPath)
		if err != nil {
			return err
		}
		defer listener.Close()
		private := &http.Server{Handler: srv.SocketHandler(), MaxHeaderBytes: 64 << 20}
		servers = append(servers, private)
		go func() { errorsCh <- private.Serve(listener) }()
	}
	go func() {
		if cfg.TLSCertFile != "" && cfg.TLSKeyFile != "" {
			errorsCh <- public.ListenAndServeTLS(cfg.TLSCertFile, cfg.TLSKeyFile)
		} else {
			errorsCh <- public.ListenAndServe()
		}
	}()
	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-errorsCh:
	}
	srv.BeginDrain()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, server := range servers {
		wg.Add(1)
		go func(server *http.Server) { defer wg.Done(); _ = server.Shutdown(shutdownCtx); _ = server.Close() }(server)
	}
	wg.Wait()
	if errors.Is(serveErr, http.ErrServerClosed) {
		return nil
	}
	return serveErr
}
