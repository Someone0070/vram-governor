// Command vram-warm-keeper pins recently used llama.cpp router model files in
// host RAM so models evicted from VRAM reload from memory. See
// deploy/warm-keeper/README.md.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"vram-governor/internal/warmkeeper"
)

func main() {
	var (
		hostPath    = flag.String("host-meminfo", envOr("WARM_KEEPER_HOST_MEMINFO", warmkeeper.DefaultHostMeminfoPath), "host memory exporter JSON path")
		hostReserve = flag.String("host-reserve", envOr("WARM_KEEPER_HOST_RESERVE", "32GiB"), "conservative reserve without fresh host telemetry")
		router      = flag.String("router-url", "auto", "llama.cpp router base URLs, comma-separated; auto: every llama-*.service on the node")
		budget      = flag.String("budget", "auto", "deprecated, accepted and ignored; the RAM budget is measured")
		floor       = flag.String("min-available", "16GiB", "release pins while MemAvailable is below this")
		headroom    = flag.String("pin-headroom", "4GiB", "extra MemAvailable a new pin must leave above the floor")
		always      = flag.String("always", "", "comma-separated model IDs pinned ahead of recently used ones")
		state       = flag.String("state", "/var/lib/vram-warm-keeper/state.json", "recently-used list, kept across restarts")
		hint        = flag.String("hint", "/var/lib/vram-governor/warm-hint.json", "ranked RAM demand from the node agent")
		status      = flag.String("status", "/run/vram-warm-keeper/status.json", "status file rewritten every tick")
		poll        = flag.Duration("poll", 2*time.Second, "router poll interval")
		cooldown    = flag.Duration("cooldown", 2*time.Minute, "pause before pinning again after memory pressure")
	)
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	cfg := warmkeeper.Config{HostMeminfoPath: *hostPath, RouterURL: *router, StatePath: *state, StatusPath: *status, HintPath: *hint, PollEvery: *poll, Cooldown: *cooldown}
	var err error
	for _, f := range []struct {
		name string
		in   string
		out  *int64
	}{{"host-reserve", *hostReserve, &cfg.HostReserveBytes}, {"min-available", *floor, &cfg.FloorBytes}, {"pin-headroom", *headroom, &cfg.HeadroomBytes}} {
		if f.in == "auto" {
			// the floor decides: pins are released as soon as free RAM runs low
			*f.out, err = warmkeeper.MemTotal()
		} else {
			*f.out, err = warmkeeper.ParseBytes(f.in)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "-%s: %v\n", f.name, err)
			os.Exit(2)
		}
	}
	if cfg.HostReserveBytes <= 0 {
		fmt.Fprintln(os.Stderr, "-host-reserve must be positive")
		os.Exit(2)
	}
	log.Info("-budget is deprecated and ignored; budget is measured every tick", "budget", *budget)
	for _, id := range strings.Split(*always, ",") {
		if id = strings.TrimSpace(id); id != "" {
			cfg.Always = append(cfg.Always, id)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Info("vram-warm-keeper starting", "router", cfg.RouterURL, "budget_bytes", cfg.BudgetBytes, "floor_bytes", cfg.FloorBytes, "always", cfg.Always)
	if err := warmkeeper.New(cfg, log, warmkeeper.PinFile).Run(ctx); err != nil {
		log.Error("vram-warm-keeper stopped", "err", err)
		os.Exit(1)
	}
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
