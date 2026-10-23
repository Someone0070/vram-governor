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
	Mode                string               `json:"mode,omitempty"`
	Override            string               `json:"override,omitempty"`
	ManualAction        string               `json:"manual_action,omitempty"`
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
	PowersController    bool // the plug also feeds the controller host: never cut
	Mode                string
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

// ManualPower records a user initiated power operation in the same persisted
// state machine used by automatic burst decisions.
func (c *BurstController) ManualPower(ctx context.Context, action string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now().UTC()
	switch action {
	case "power_on":
		if c.plug == nil {
			return errors.New("smart plug is not configured")
		}
		if s := c.state.Phase; s != BurstOff {
			return fmt.Errorf("node is currently %s", s)
		}
		if err := c.transition(BurstPoweringOn, "manual power on"); err != nil {
			return err
		}
		c.state.ManualAction, c.state.Override = "", "manual"
		started := now
		c.state.PowerOnStarted = &started
		if err := c.persist(); err != nil {
			return err
		}
		if err := c.plug.On(ctx); err != nil {
			return err
		}
		if err := c.transition(BurstBooting, "manual plug on"); err != nil {
			return err
		}
		return c.fleet.SetScheduling(ctx, c.cfg.NodeID, true)
	case "shutdown_soft_then_plug":
		if c.host == nil || c.reach == nil {
			return errors.New("software poweroff is not configured")
		}
		if c.state.Phase == BurstOff {
			up, err := c.reach.Up(ctx, c.cfg.Host)
			if err != nil {
				return err
			}
			if !up {
				return errors.New("software shutdown requires an online node")
			}
			c.state.Phase, c.state.PhaseSince = BurstOn, now
			if err := c.persist(); err != nil {
				return err
			}
		}
		if c.state.Phase != BurstOn {
			return fmt.Errorf("software shutdown requires an online node (phase %s)", c.state.Phase)
		}
		if err := c.fleet.SetScheduling(ctx, c.cfg.NodeID, false); err != nil {
			return err
		}
		c.state.ManualAction, c.state.Override = "shutdown_soft_then_plug", "manual"
		return c.transition(BurstDraining, "manual software shutdown requested")
	case "plug_off":
		if c.plug == nil {
			return errors.New("smart plug is not configured")
		}
		if c.cfg.PowersController {
			return errors.New("refusing to cut power: this plug also powers the controller host")
		}
		if err := c.plug.Off(ctx); err != nil {
			return err
		}
		c.state.ManualAction, c.state.Override = "", "manual"
		c.state.UnreachableSince = nil
		c.state.Phase, c.state.PhaseSince = BurstOff, now
		c.state.LastDecision = "manual immediate wall power cut"
		if err := c.persist(); err != nil {
			return err
		}
		return c.fleet.SetScheduling(ctx, c.cfg.NodeID, false)
	case "restart":
		restarter, ok := c.host.(interface{ Restart(context.Context) error })
		if !ok {
			return errors.New("software restart is not configured")
		}
		if err := restarter.Restart(ctx); err != nil {
			return err
		}
		c.state.Override, c.state.LastDecision = "manual", "manual software restart requested"
		c.state.ManualAction, c.state.PhaseSince = "restart", now
		return c.persist()
	default:
		return errors.New("unsupported power action")
	}
}

func (c *BurstController) SetMode(ctx context.Context, mode string) error {
	if mode != "burst" && mode != "always_on" {
		return errors.New("mode must be burst or always_on")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.state
	c.state.Mode, c.state.Override = mode, ""
	c.state.ManualAction = ""
	c.state.LastDecision = "power mode set to " + mode
	if mode == "burst" {
		if err := c.fleet.SetScheduling(ctx, c.cfg.NodeID, true); err != nil {
			return err
		}
	}
	if mode == "always_on" && (c.state.Phase == BurstDraining || c.state.Phase == BurstShuttingDown) {
		if err := c.fleet.SetScheduling(ctx, c.cfg.NodeID, true); err != nil {
			c.state = old
			return err
		}
		c.state.Phase, c.state.PhaseSince = BurstOn, c.clock.Now().UTC()
		c.state.LastDecision, c.state.IdleSince = "always-on mode restored scheduling", nil
	}
	if mode == "always_on" && c.state.Phase == BurstCutting {
		c.state.Phase, c.state.PhaseSince = BurstOff, c.clock.Now().UTC()
		c.state.UnreachableSince = nil
		c.state.LastDecision = "wall cut canceled by always-on mode; plug remains on"
	}
	if err := c.persist(); err != nil {
		c.state = old
		return err
	}
	return nil
}

func NewBurstController(cfg BurstConfig, path string, plug Plug, host HostPower, reach Reachability, fleet BurstFleet, clock Clock, log BurstLogger) (*BurstController, error) {
	if cfg.NodeID == "" || path == "" || fleet == nil {
		return nil, errors.New("burst controller requires node, state path, and fleet")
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
	mode := "burst"
	if cfg.Mode == "always_on" || cfg.Mode == "manual" {
		mode = "always_on"
	}
	c := &BurstController{cfg: cfg, statePath: path, plug: plug, host: host, reach: reach, fleet: fleet, clock: clock, log: log, state: BurstState{NodeID: cfg.NodeID, Phase: BurstOff, PhaseSince: clock.Now().UTC(), Mode: mode}}
	if raw, err := os.ReadFile(path); err == nil {
		if err = json.Unmarshal(raw, &c.state); err != nil {
			return nil, fmt.Errorf("read burst state: %w", err)
		}
		if c.state.NodeID != cfg.NodeID || !validBurstPhase(c.state.Phase) {
			return nil, errors.New("burst state identity or phase is invalid")
		}
		if c.state.Mode == "" {
			c.state.Mode = mode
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
	c.state.LastDecision = reason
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
	if s.Override == "manual" && (s.Phase == BurstOff || s.Phase == BurstOn) {
		return nil
	}
	switch s.Phase {
	case BurstOff:
		if s.Mode == "always_on" {
			connected, err := c.fleet.NodeConnected(ctx, c.cfg.NodeID)
			if err != nil {
				return err
			}
			if connected {
				s.Phase, s.PhaseSince = BurstOn, now
				s.LastDecision = "always-on node is connected"
				on := now
				s.LastOn = &on
				return c.persist()
			}
			return c.persist()
		}
		if c.plug == nil || c.host == nil || c.reach == nil {
			s.DisabledReason = "automatic burst requires enabled plug and poweroff_ssh"
			return c.persist()
		}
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
		if c.plug == nil {
			s.DisabledReason = "smart plug is not configured"
			return c.persist()
		}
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
		if c.reach == nil {
			s.DisabledReason = "host reachability check is not configured"
			return c.persist()
		}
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
		if s.Mode != "always_on" && running == 0 && jobs == 0 && s.IdleSince != nil && now.Sub(*s.IdleSince) >= c.cfg.IdleOff {
			if err = c.fleet.SetScheduling(ctx, c.cfg.NodeID, false); err != nil {
				return err
			}
			return c.transition(BurstDraining, "idle-off interval elapsed")
		}
	case BurstDraining:
		if c.host == nil {
			return errors.New("software poweroff is not configured")
		}
		busy, err := c.fleet.RunningOn(ctx, c.cfg.NodeID)
		if err != nil {
			return err
		}
		if busy > 0 {
			return nil
		}
		return c.transition(BurstShuttingDown, "running workload count reached zero")
	case BurstShuttingDown:
		if c.host == nil {
			return errors.New("software poweroff is not configured")
		}
		if err := c.host.Poweroff(ctx); err != nil {
			return err
		}
		return c.transition(BurstWaitingDown, "SSH poweroff command accepted")
	case BurstWaitingDown:
		if c.reach == nil {
			return errors.New("host reachability check is not configured")
		}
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
		if s.Mode == "always_on" {
			s.Phase, s.PhaseSince = BurstOff, now
			s.LastDecision = "host shut down; wall power remains on in always-on mode"
			s.UnreachableSince = nil
			return c.persist()
		}
		if s.UnreachableSince == nil {
			t := now
			s.UnreachableSince = &t
			return c.persist()
		}
		if now.Sub(*s.UnreachableSince) < c.cfg.PlugCutDelay {
			return nil
		}
		if c.plug == nil {
			if err = c.transition(BurstOff, "host remained unreachable; no plug configured"); err != nil {
				return err
			}
			return nil
		}
		return c.transition(BurstCutting, "host disconnected and unreachable for cut delay")
	case BurstCutting:
		if s.Mode == "always_on" {
			s.Phase, s.PhaseSince = BurstOff, now
			s.LastDecision = "wall cut canceled by always-on mode; plug remains on"
			s.UnreachableSince = nil
			return c.persist()
		}
		if c.reach == nil {
			return errors.New("host reachability check is not configured")
		}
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
		if c.plug == nil {
			return errors.New("refusing burst power cut: smart plug is not configured")
		}
		on, err := c.plug.Status(ctx)
		if err != nil {
			s.LastPlugStatus = err.Error()
			_ = c.persist()
			return err
		}
		if on {
			if c.cfg.PowersController {
				return errors.New("refusing to cut power: this plug also powers the controller host")
			}
			if err = c.plug.Off(ctx); err != nil {
				return err
			}
		}
		s.CyclesThisHour++
		if err = c.transition(BurstOff, "plug off confirmed after host remained unreachable"); err != nil {
			return err
		}
		if s.ManualAction != "" {
			return nil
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
	return s.run(ctx, "sudo -n poweroff", "poweroff")
}
func (s SSHPoweroff) Restart(ctx context.Context) error {
	return s.run(ctx, "sudo -n reboot", "restart")
}
func (s SSHPoweroff) run(ctx context.Context, command, operation string) error {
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
	args := []string{"-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=yes", "-o", "UserKnownHostsFile=" + s.KnownHosts, "-i", s.KeyFile, "-o", "ConnectTimeout=" + fmt.Sprint(int(d.Seconds())), dest, command}
	out, err := exec.CommandContext(ctx, "ssh", args...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("ssh %s: %w: %s", operation, err, string(out))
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
	if err == nil {
		_ = conn.Close()
		return true, nil
	}
	// A closed SSH port is not proof the host is down. Also require ICMP to
	// stop answering before an automatic wall cut.
	pingCtx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	args := []string{"-c", "1", "-W", fmt.Sprint(max(1, int(d.Seconds()))), host}
	pingErr := exec.CommandContext(pingCtx, "ping", args...).Run()
	if pingErr == nil {
		return true, nil
	}
	var exitErr *exec.ExitError
	if errors.As(pingErr, &exitErr) {
		return false, nil
	}
	return false, fmt.Errorf("ICMP reachability check failed: %w", pingErr)
}
