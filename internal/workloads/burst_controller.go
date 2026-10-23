package workloads

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"
)

type BurstPhase string

const (
	BurstOff          BurstPhase = "off"
	BurstPoweringOn   BurstPhase = "powering_on"
	BurstBooting      BurstPhase = "booting"
	BurstOn           BurstPhase = "on"
	BurstDraining     BurstPhase = "draining"
	BurstShuttingDown BurstPhase = "shutting_down"
	BurstWaitingDown  BurstPhase = "waiting_down"
	BurstCutting      BurstPhase = "cutting"
)

type BurstState struct {
	NodeID              string               `json:"node_id"`
	Phase               BurstPhase           `json:"phase"`
	PhaseSince          time.Time            `json:"phase_since"`
	LastOn              *time.Time           `json:"last_on,omitempty"`
	LastOff             *time.Time           `json:"last_off,omitempty"`
	LastDecision        string               `json:"last_decision,omitempty"`
	PowerOnStarted      *time.Time           `json:"power_on_started,omitempty"`
	IdleSince           *time.Time           `json:"idle_since,omitempty"`
	CyclesThisHour      int                  `json:"cycles_this_hour"`
	CycleWindow         time.Time            `json:"cycle_window"`
	TimeToUsefulSeconds float64              `json:"time_to_useful_seconds,omitempty"`
	ServablePools       map[string]ModelPool `json:"servable_pools,omitempty"`
	ServableRates       map[string]float64   `json:"servable_rates,omitempty"`
	DisabledReason      string               `json:"disabled_reason,omitempty"`
	LastPlugStatus      string               `json:"last_plug_status,omitempty"`
	UnreachableSince    *time.Time           `json:"unreachable_since,omitempty"`
}

type Plug interface {
	On(context.Context) error
	Off(context.Context) error
	Status(context.Context) (bool, error)
}
type HostPower interface{ Poweroff(context.Context) error }
type Reachability interface {
	Up(context.Context, string) (bool, error)
}
type BurstFleet interface {
	NodeConnected(context.Context, string) (bool, error)
	RunningOn(context.Context, string) (int, error)
	AdmissibleDemand(context.Context, string, map[string]ModelPool, map[string]float64) (jobs int, drainOnline, drainWithNode, predictionSpread float64, err error)
	ServablePools(context.Context, string) (map[string]ModelPool, map[string]float64, error)
	PlugMatchesNode(string) bool
	SetScheduling(context.Context, string, bool) error
}
type BurstTicker interface {
	C() <-chan time.Time
	Stop()
}
type Clock interface {
	Now() time.Time
	NewTicker(time.Duration) BurstTicker
}
type realBurstClock struct{}
type realBurstTicker struct{ ticker *time.Ticker }

func (realBurstClock) Now() time.Time { return time.Now() }
func (realBurstClock) NewTicker(d time.Duration) BurstTicker {
	return realBurstTicker{time.NewTicker(d)}
}
func (t realBurstTicker) C() <-chan time.Time { return t.ticker.C }
func (t realBurstTicker) Stop()               { t.ticker.Stop() }

type BurstConfig struct {
	NodeID              string
	Host                string
	IdleOff             time.Duration
	PlugCutDelay        time.Duration
	CycleCap            int
	PollInterval        time.Duration
	StartupMargin       time.Duration
	DefaultTimeToUseful time.Duration
}
type BurstLogger interface {
	Info(string, ...any)
	Warn(string, ...any)
	Error(string, ...any)
}
type BurstController struct {
	mu          sync.Mutex
	cfg         BurstConfig
	plug        Plug
	host        HostPower
	reach       Reachability
	fleet       BurstFleet
	clock       Clock
	log         BurstLogger
	statePath   string
	state       BurstState
	usefulSince time.Time
}

func NewBurstController(cfg BurstConfig, path string, plug Plug, host HostPower, reach Reachability, fleet BurstFleet, clock Clock, log BurstLogger) (*BurstController, error) {
	if cfg.NodeID == "" || path == "" || plug == nil || host == nil || reach == nil || fleet == nil {
		return nil, errors.New("burst controller requires node, state path, and all dependencies")
	}
	if cfg.IdleOff <= 0 {
		cfg.IdleOff = 5 * time.Minute
	}
	if cfg.PlugCutDelay <= 0 {
		cfg.PlugCutDelay = time.Minute
	}
	if cfg.CycleCap <= 0 {
		cfg.CycleCap = 4
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 5 * time.Second
	}
	if cfg.DefaultTimeToUseful <= 0 {
		cfg.DefaultTimeToUseful = 120 * time.Second
	}
	if clock == nil {
		clock = realBurstClock{}
	}
	c := &BurstController{cfg: cfg, statePath: path, plug: plug, host: host, reach: reach, fleet: fleet, clock: clock, log: log, state: BurstState{NodeID: cfg.NodeID, Phase: BurstOff, PhaseSince: clock.Now().UTC()}}
	if raw, err := os.ReadFile(path); err == nil {
		if err = json.Unmarshal(raw, &c.state); err != nil {
			return nil, fmt.Errorf("read burst state: %w", err)
		}
		if c.state.NodeID != cfg.NodeID || !validBurstPhase(c.state.Phase) {
			return nil, errors.New("burst state identity or phase is invalid")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	// Any interrupted action resumes at a conservative observation boundary.
	if err := c.persist(); err != nil {
		return nil, err
	}
	return c, nil
}
func validBurstPhase(p BurstPhase) bool {
	switch p {
	case BurstOff, BurstPoweringOn, BurstBooting, BurstOn, BurstDraining, BurstShuttingDown, BurstWaitingDown, BurstCutting:
		return true
	}
	return false
}
func (c *BurstController) State() BurstState { c.mu.Lock(); defer c.mu.Unlock(); return c.state }
func (c *BurstController) Run(ctx context.Context) {
	ticker := c.clock.NewTicker(c.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
			if err := c.Step(ctx); err != nil && c.log != nil {
				c.log.Warn("burst controller step failed", "node_id", c.cfg.NodeID, "error", err)
			}
		}
	}
}
func (c *BurstController) transition(next BurstPhase, reason string) error {
	now := c.clock.Now().UTC()
	prev := c.state.Phase
	old := c.state
	allowed := map[BurstPhase]BurstPhase{BurstOff: BurstPoweringOn, BurstPoweringOn: BurstBooting, BurstBooting: BurstOn, BurstOn: BurstDraining, BurstDraining: BurstShuttingDown, BurstShuttingDown: BurstWaitingDown, BurstWaitingDown: BurstCutting, BurstCutting: BurstOff}
	if allowed[prev] != next {
		return fmt.Errorf("invalid burst transition %s -> %s", prev, next)
	}
	c.state.Phase, c.state.PhaseSince = next, now
	if next == BurstOn {
		t := now
		c.state.LastOn = &t
		c.state.PowerOnStarted = nil
	}
	if next == BurstOff {
		t := now
		c.state.LastOff = &t
	}
	if c.log != nil {
		c.log.Info("burst node transition", "node_id", c.cfg.NodeID, "from", prev, "to", next, "reason", reason)
	}
	if err := c.persist(); err != nil {
		c.state = old
		return err
	}
	return nil
}
func (c *BurstController) persist() error {
	if err := os.MkdirAll(filepath.Dir(c.statePath), 0700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(c.state, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(c.statePath), ".burst-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if _, err = tmp.Write(b); err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(name, c.statePath)
}
func (c *BurstController) Step(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now().UTC()
	s := &c.state
	if now.Sub(s.CycleWindow) >= time.Hour {
		s.CycleWindow = now
		s.CyclesThisHour = 0
	}
	switch s.Phase {
	case BurstOff:
		if !c.fleet.PlugMatchesNode(c.cfg.NodeID) {
			s.DisabledReason = "configured plug does not match node_id"
			s.LastDecision = s.DisabledReason
			return c.persist()
		}
		if connected, err := c.fleet.NodeConnected(ctx, c.cfg.NodeID); err != nil {
			return err
		} else if connected {
			if pools, rates, poolErr := c.fleet.ServablePools(ctx, c.cfg.NodeID); poolErr != nil {
				return poolErr
			} else {
				s.ServablePools = pools
				s.ServableRates = rates
				if err = c.persist(); err != nil {
					return err
				}
			}
		}
		jobs, online, withNode, _, err := c.fleet.AdmissibleDemand(ctx, c.cfg.NodeID, s.ServablePools, s.ServableRates)
		if err != nil {
			return err
		}
		useful := s.TimeToUsefulSeconds
		if useful <= 0 {
			useful = c.cfg.DefaultTimeToUseful.Seconds()
		}
		margin := c.cfg.StartupMargin.Seconds()
		if jobs == 0 || online <= 0 || withNode < 0 || online-withNode <= useful+margin {
			s.LastDecision = "demand does not justify burst startup"
			if jobs > 0 && (online <= 0 || withNode < 0) {
				s.LastDecision = "no measured prediction available; conservatively declining startup"
				if c.log != nil {
					c.log.Warn(s.LastDecision, "node_id", c.cfg.NodeID)
				}
			}
			return c.persist()
		}
		if s.CyclesThisHour >= c.cfg.CycleCap {
			s.LastDecision = "hourly power-cycle cap reached"
			return c.persist()
		}
		s.LastDecision = "predicted drain benefit exceeds measured startup cost"
		if err = c.transition(BurstPoweringOn, s.LastDecision); err != nil {
			return err
		}
		started := now
		s.PowerOnStarted = &started
		if err = c.persist(); err != nil {
			return err
		}
		if err = c.plug.On(ctx); err != nil {
			return err
		}
		return c.transition(BurstBooting, "smart plug confirmed power on")
	case BurstPoweringOn:
		on, err := c.plug.Status(ctx)
		if err != nil {
			return err
		}
		if !on {
			if err = c.plug.On(ctx); err != nil {
				return err
			}
		}
		return c.transition(BurstBooting, "reconciled interrupted plug-on action")
	case BurstBooting:
		up, err := c.reach.Up(ctx, c.cfg.Host)
		if err != nil || !up {
			return err
		}
		if s.PowerOnStarted != nil {
			s.TimeToUsefulSeconds = now.Sub(*s.PowerOnStarted).Seconds()
		}
		return c.transition(BurstOn, "host became reachable")
	case BurstOn:
		running, err := c.fleet.RunningOn(ctx, c.cfg.NodeID)
		if err != nil {
			return err
		}
		jobs, _, _, _, err := c.fleet.AdmissibleDemand(ctx, c.cfg.NodeID, s.ServablePools, s.ServableRates)
		if err != nil {
			return err
		}
		if running == 0 && jobs == 0 {
			if s.IdleSince == nil {
				idle := now
				s.IdleSince = &idle
				if err = c.persist(); err != nil {
					return err
				}
			}
		} else {
			s.IdleSince = nil
			if err = c.persist(); err != nil {
				return err
			}
		}
		if running == 0 && jobs == 0 && s.IdleSince != nil && now.Sub(*s.IdleSince) >= c.cfg.IdleOff {
			if err = c.fleet.SetScheduling(ctx, c.cfg.NodeID, false); err != nil {
				return err
			}
			return c.transition(BurstDraining, "idle-off interval elapsed")
		}
	case BurstDraining:
		busy, err := c.fleet.RunningOn(ctx, c.cfg.NodeID)
		if err != nil {
			return err
		}
		if busy > 0 {
			return nil
		}
		return c.transition(BurstShuttingDown, "running workload count reached zero")
	case BurstShuttingDown:
		if err := c.host.Poweroff(ctx); err != nil {
			return err
		}
		return c.transition(BurstWaitingDown, "SSH poweroff command accepted")
	case BurstWaitingDown:
		connected, err := c.fleet.NodeConnected(ctx, c.cfg.NodeID)
		if err != nil {
			return err
		}
		up, err := c.reach.Up(ctx, c.cfg.Host)
		if err != nil {
			return err
		}
		if connected || up {
			s.UnreachableSince = nil
			_ = c.persist()
			return nil
		}
		if s.UnreachableSince == nil {
			t := now
			s.UnreachableSince = &t
			return c.persist()
		}
		if now.Sub(*s.UnreachableSince) < c.cfg.PlugCutDelay {
			return nil
		}
		return c.transition(BurstCutting, "host disconnected and unreachable for cut delay")
	case BurstCutting:
		connected, err := c.fleet.NodeConnected(ctx, c.cfg.NodeID)
		if err != nil {
			return err
		}
		up, err := c.reach.Up(ctx, c.cfg.Host)
		if err != nil {
			return err
		}
		if connected || up {
			s.UnreachableSince = nil
			_ = c.persist()
			return fmt.Errorf("refusing plug cut: node connected=%t reachable=%t", connected, up)
		}
		running, err := c.fleet.RunningOn(ctx, c.cfg.NodeID)
		if err != nil {
			return err
		}
		if running != 0 {
			return fmt.Errorf("refusing plug cut: %d running workloads remain attributed to node", running)
		}
		if !c.fleet.PlugMatchesNode(c.cfg.NodeID) {
			return errors.New("refusing plug cut: configured plug does not match node_id")
		}
		if s.UnreachableSince == nil || now.Sub(*s.UnreachableSince) < c.cfg.PlugCutDelay {
			return nil
		}
		on, err := c.plug.Status(ctx)
		if err != nil {
			s.LastPlugStatus = err.Error()
			_ = c.persist()
			return err
		}
		if on {
			if err = c.plug.Off(ctx); err != nil {
				return err
			}
		}
		s.CyclesThisHour++
		if err = c.transition(BurstOff, "plug off confirmed after host remained unreachable"); err != nil {
			return err
		}
		return c.fleet.SetScheduling(ctx, c.cfg.NodeID, true)
	}
	return nil
}

type SSHPoweroff struct {
	User, Host, KeyFile, KnownHosts string
	Timeout                         time.Duration
}

func (s SSHPoweroff) Poweroff(ctx context.Context) error {
	d := s.Timeout
	if d <= 0 {
		d = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	dest := s.Host
	if s.User != "" {
		dest = s.User + "@" + s.Host
	}
	args := []string{"-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "UserKnownHostsFile=" + s.KnownHosts, "-i", s.KeyFile, "-o", "ConnectTimeout=" + fmt.Sprint(int(d.Seconds())), dest, "sudo -n poweroff"}
	out, err := exec.CommandContext(ctx, "ssh", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("ssh poweroff: %w: %s", err, string(out))
	}
	return nil
}

type TCPReachability struct{ Timeout time.Duration }

func (r TCPReachability) Up(ctx context.Context, host string) (bool, error) {
	d := r.Timeout
	if d <= 0 {
		d = 2 * time.Second
	}
	var dial net.Dialer
	dial.Timeout = d
	conn, err := dial.DialContext(ctx, "tcp", net.JoinHostPort(host, "22"))
	if err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			return false, nil
		}
		return false, nil
	}
	conn.Close()
	return true, nil
}
