package workloads

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type HangPlug interface {
	On(context.Context) error
	Off(context.Context) error
	Status(context.Context) (bool, error)
}
type HangPowerReading interface {
	PowerWatts(context.Context) (float64, error)
}
type HangProber interface {
	Reachable(context.Context, string, []int) bool
}
type HangRecoveryState struct {
	Enabled                 bool        `json:"enabled"`
	Phase                   string      `json:"phase"`
	LastCycle               *time.Time  `json:"last_cycle,omitempty"`
	Attempts                []time.Time `json:"attempts,omitempty"`
	Reason                  string      `json:"reason,omitempty"`
	SuspectSince            *time.Time  `json:"suspect_since,omitempty"`
	IdleFloorWatts          *float64    `json:"idle_floor_watts,omitempty"`
	Alert                   bool        `json:"alert,omitempty"`
	ExpectedAccelerators    []string    `json:"expected_accelerators,omitempty"`
	MissingAccelerators     []string    `json:"missing_accelerators,omitempty"`
	ConnectedAt             *time.Time  `json:"connected_at,omitempty"`
	MissingCardsRetryUsed   bool        `json:"missing_cards_retry_used,omitempty"`
	CycleOffDurationSeconds int         `json:"cycle_off_duration_seconds,omitempty"`
	OffIssuedAt             *time.Time  `json:"off_issued_at,omitempty"`
	OffVerifiedAt           *time.Time  `json:"off_verified_at,omitempty"`
	NodeID                  string      `json:"node_id"`
}
type HangRecoveryConfig struct {
	NodeID, Host                                                                         string
	ProbePorts                                                                           []int
	SuspectAfter, OffDuration, BootGrace, HardwareGrace, MissingCardsOffDuration, Window time.Duration
	RecycleOnMissingCards                                                                bool
	MaxCycles                                                                            int
	DisabledReason                                                                       string
}
type HangRecoveryFleet interface {
	Connected(context.Context, string) (bool, error)
	Accelerators(context.Context, string) ([]string, error)
	IntentionalOff(context.Context, string) (bool, string, error)
}
type HangRecoveryAudit func(context.Context, string, string) error
type HangRecoveryAlert func(string, string)
type HangRecoveryController struct {
	mu        sync.Mutex
	cfg       HangRecoveryConfig
	statePath string
	plug      HangPlug
	probe     HangProber
	fleet     HangRecoveryFleet
	clock     Clock
	log       BurstLogger
	audit     HangRecoveryAudit
	alert     HangRecoveryAlert
	state     HangRecoveryState
}
type tcpHangProber struct{ timeout time.Duration }

func (p tcpHangProber) Reachable(ctx context.Context, host string, ports []int) bool {
	if rawICMPReachable(ctx, host, p.timeout) {
		return true
	}
	for _, port := range ports {
		d := net.Dialer{Timeout: p.timeout}
		conn, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, fmt.Sprint(port)))
		if err == nil {
			_ = conn.Close()
			return true
		}
	}
	return false
}

// rawICMPReachable uses an unprivileged raw ICMP socket when the service
// account is allowed to open one. Failure to open or use it falls back to the
// configured TCP probes, so recovery never requires elevated privileges.
func rawICMPReachable(ctx context.Context, host string, timeout time.Duration) bool {
	target, err := net.ResolveIPAddr("ip4", host)
	if err != nil {
		return false
	}
	conn, err := net.ListenPacket("ip4:icmp", "0.0.0.0")
	if err != nil {
		return false
	}
	defer conn.Close()
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if err = conn.SetDeadline(deadline); err != nil {
		return false
	}
	const sequence uint16 = 1
	packet := make([]byte, 8)
	packet[0] = 8
	binary.BigEndian.PutUint16(packet[4:6], uint16(os.Getpid()))
	binary.BigEndian.PutUint16(packet[6:8], sequence)
	binary.BigEndian.PutUint16(packet[2:4], icmpChecksum(packet))
	if _, err = conn.WriteTo(packet, target); err != nil {
		return false
	}
	buffer := make([]byte, 1500)
	for {
		n, source, readErr := conn.ReadFrom(buffer)
		if readErr != nil {
			return false
		}
		ip, ok := source.(*net.IPAddr)
		if !ok || !ip.IP.Equal(target.IP) {
			continue
		}
		offset := 0
		if n > 0 && buffer[0]>>4 == 4 {
			offset = int(buffer[0]&0x0f) * 4
		}
		if n-offset < 8 {
			continue
		}
		reply := buffer[offset:n]
		if reply[0] == 0 && binary.BigEndian.Uint16(reply[4:6]) == uint16(os.Getpid()) && binary.BigEndian.Uint16(reply[6:8]) == sequence {
			return true
		}
	}
}
func icmpChecksum(packet []byte) uint16 {
	var sum uint32
	for i := 0; i+1 < len(packet); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(packet[i : i+2]))
	}
	if len(packet)%2 == 1 {
		sum += uint32(packet[len(packet)-1]) << 8
	}
	for sum>>16 != 0 {
		sum = (sum & 0xffff) + (sum >> 16)
	}
	return ^uint16(sum)
}
func NewHangRecoveryController(cfg HangRecoveryConfig, path string, plug HangPlug, fleet HangRecoveryFleet, clock Clock, prober HangProber, log BurstLogger, audit HangRecoveryAudit, alert HangRecoveryAlert) (*HangRecoveryController, error) {
	if cfg.NodeID == "" || path == "" || plug == nil || fleet == nil {
		return nil, errors.New("hang recovery requires node, state path, plug, and fleet")
	}
	if clock == nil {
		clock = realBurstClock{}
	}
	if prober == nil {
		prober = tcpHangProber{timeout: 2 * time.Second}
	}
	c := &HangRecoveryController{cfg: cfg, statePath: path, plug: plug, fleet: fleet, clock: clock, probe: prober, log: log, audit: audit, alert: alert, state: HangRecoveryState{Enabled: cfg.DisabledReason == "", Phase: "monitoring", NodeID: cfg.NodeID, Reason: cfg.DisabledReason}}
	if b, err := os.ReadFile(path); err == nil {
		if err = json.Unmarshal(b, &c.state); err != nil {
			return nil, fmt.Errorf("read hang recovery state: %w", err)
		}
		if c.state.NodeID != cfg.NodeID {
			return nil, errors.New("hang recovery state identity mismatch")
		}
		c.state.Enabled = cfg.DisabledReason == ""
		if !c.state.Enabled {
			c.state.Reason = cfg.DisabledReason
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if c.state.Phase == "off_issued" || c.state.Phase == "off_verified" { // Fail safe: never resume a controller with a worker left without power.
		c.state.Phase = "restore_on"
		c.state.Reason = "restoring plug power after interrupted cycle"
		if err := c.restoreOn(context.Background()); err != nil && log != nil {
			log.Error("hang recovery startup plug restore failed", "node_id", cfg.NodeID, "error", err)
		}
	}
	if err := c.persist(); err != nil {
		return nil, err
	}
	return c, nil
}
func (c *HangRecoveryController) State() HangRecoveryState {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.state
	s.Attempts = append([]time.Time(nil), s.Attempts...)
	return s
}
func (c *HangRecoveryController) Run(ctx context.Context) {
	t := c.clock.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C():
			if err := c.Step(ctx); err != nil && c.log != nil {
				c.log.Warn("hang recovery step failed", "node_id", c.cfg.NodeID, "error", err)
			}
		}
	}
}
func (c *HangRecoveryController) Step(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now().UTC()
	s := &c.state
	if !s.Enabled {
		return nil
	}
	if s.Phase == "restore_on" {
		return c.restoreOn(ctx)
	}
	if s.Phase == "alert" {
		return nil
	}
	cut := now.Add(-c.cfg.Window)
	kept := s.Attempts[:0]
	for _, a := range s.Attempts {
		if a.After(cut) {
			kept = append(kept, a)
		}
	}
	s.Attempts = kept
	if s.Phase == "off_issued" || s.Phase == "off_verified" {
		return c.resumeCycle(ctx, now)
	}
	if s.Phase == "boot_grace" {
		up := c.probe.Reachable(ctx, c.cfg.Host, c.cfg.ProbePorts)
		connected, err := c.fleet.Connected(ctx, c.cfg.NodeID)
		if err != nil {
			return err
		}
		if connected {
			if s.ConnectedAt == nil {
				v := now
				s.ConnectedAt = &v
			}
			present, err := c.fleet.Accelerators(ctx, c.cfg.NodeID)
			if err != nil {
				return err
			}
			missing := missingAccelerators(s.ExpectedAccelerators, present)
			s.MissingAccelerators = missing
			if up && len(missing) == 0 {
				s.Phase = "monitoring"
				s.Reason = "node recovered"
				s.SuspectSince = nil
				s.ConnectedAt = nil
				s.ExpectedAccelerators = nil
				s.MissingCardsRetryUsed = false
				s.CycleOffDurationSeconds = 0
				s.Alert = false
				return c.persist()
			}
			grace := c.cfg.HardwareGrace
			if grace <= 0 {
				grace = 5 * time.Minute
			}
			bootGraceExpired := s.OffIssuedAt != nil && now.Sub(*s.OffIssuedAt) >= c.cfg.BootGrace
			if len(missing) > 0 && (now.Sub(*s.ConnectedAt) >= grace || bootGraceExpired) {
				return c.hardwareMissing(ctx, now, missing)
			}
			return c.persist()
		}
		s.ConnectedAt = nil
		if s.OffIssuedAt != nil && now.Sub(*s.OffIssuedAt) >= c.cfg.BootGrace {
			s.Phase = "recovery_failed"
			s.Reason = "host or node did not recover before boot grace expired"
			s.SuspectSince = &now
			if c.log != nil {
				c.log.Error("hang recovery boot failed", "node_id", c.cfg.NodeID, "reason", s.Reason)
			}
			return c.persist()
		}
		return nil
	}
	if s.Phase == "hardware_missing" {
		connected, err := c.fleet.Connected(ctx, c.cfg.NodeID)
		if err != nil {
			return err
		}
		if connected {
			present, err := c.fleet.Accelerators(ctx, c.cfg.NodeID)
			if err != nil {
				return err
			}
			missing := missingAccelerators(s.ExpectedAccelerators, present)
			s.MissingAccelerators = missing
			if len(missing) == 0 {
				s.Phase, s.Reason = "monitoring", "hardware restored"
				s.ExpectedAccelerators = nil
				s.ConnectedAt = nil
				s.MissingCardsRetryUsed = false
				s.CycleOffDurationSeconds = 0
				s.Alert = false
				return c.persist()
			}
			newReason := "hardware missing: " + strings.Join(missing, ", ")
			if s.Reason != newReason {
				s.Reason = newReason
				return c.persist()
			}
		}
		return nil
	}
	intentional, why, err := c.fleet.IntentionalOff(ctx, c.cfg.NodeID)
	if err != nil {
		return err
	}
	if intentional {
		s.SuspectSince = nil
		s.Reason = why
		return c.persist()
	}
	connected, err := c.fleet.Connected(ctx, c.cfg.NodeID)
	if err != nil {
		return err
	}
	reachable := c.probe.Reachable(ctx, c.cfg.Host, c.cfg.ProbePorts)
	on, err := c.plug.Status(ctx)
	if err != nil {
		if s.Phase == "off_issued" || s.Phase == "off_verified" {
			return c.restoreOn(ctx)
		}
		return err
	}
	watts := 0.0
	if reading, ok := c.plug.(HangPowerReading); ok {
		watts, err = reading.PowerWatts(ctx)
		if err != nil {
			return err
		}
	}
	if connected || reachable {
		s.SuspectSince = nil
		s.Phase = "monitoring"
		s.Reason = "host reachable or node connected"
		if connected && on && watts > 0 && (s.IdleFloorWatts == nil || watts < *s.IdleFloorWatts) {
			v := watts
			s.IdleFloorWatts = &v
		}
		return c.persist()
	}
	// "Powered" means at least half the lowest draw seen while healthy: a
	// host that freezes while idle draws about its idle floor (requiring more
	// than the floor would never recover it), while off/standby is a few W.
	floorPassed := on && watts > 0 && (s.IdleFloorWatts == nil || watts >= *s.IdleFloorWatts/2)
	if !floorPassed {
		s.SuspectSince = nil
		s.Reason = "plug is off or power is not above healthy idle floor"
		return c.persist()
	}
	if s.SuspectSince == nil {
		v := now
		s.SuspectSince = &v
		s.Reason = "node and host unreachable while plug draws power"
		return c.persist()
	}
	if now.Sub(*s.SuspectSince) < c.cfg.SuspectAfter {
		return nil
	}
	if len(s.Attempts) >= c.cfg.MaxCycles {
		s.Phase = "alert"
		s.Alert = true
		s.Reason = "hang recovery cycle cap reached"
		if c.log != nil {
			c.log.Error("hang recovery cycle cap reached", "node_id", c.cfg.NodeID, "attempts", len(s.Attempts))
		}
		if c.alert != nil {
			c.alert(c.cfg.NodeID, s.Reason)
		}
		return c.persist()
	}
	expected, err := c.fleet.Accelerators(ctx, c.cfg.NodeID)
	if err != nil {
		return err
	}
	s.ExpectedAccelerators = append([]string(nil), expected...)
	s.MissingAccelerators = nil
	s.ConnectedAt = nil
	s.MissingCardsRetryUsed = false
	s.CycleOffDurationSeconds = 0
	v := now
	s.OffIssuedAt = &v
	s.OffVerifiedAt = nil
	s.LastCycle = &v
	s.Attempts = append(s.Attempts, now)
	s.Phase = "off_issued"
	s.Reason = "automatic hang recovery power cycle started"
	if err := c.persist(); err != nil {
		return err
	}
	if err := c.auditAction(ctx, "off"); err != nil {
		return err
	}
	if err := c.plug.Off(ctx); err != nil {
		return err
	}
	return nil
}
func (c *HangRecoveryController) restoreOn(ctx context.Context) error {
	if err := c.auditAction(ctx, "on"); err != nil && c.log != nil {
		c.log.Error("hang recovery ON audit write failed", "node_id", c.cfg.NodeID, "error", err)
	}
	if err := c.plug.On(ctx); err != nil {
		c.state.Phase = "restore_on"
		c.state.Reason = "startup could not confirm plug ON: " + err.Error()
		_ = c.persist()
		return err
	}
	on, err := c.plug.Status(ctx)
	if err != nil || !on {
		if err == nil {
			err = errors.New("plug ON was not confirmed")
		}
		c.state.Phase = "restore_on"
		c.state.Reason = "startup could not confirm plug ON: " + err.Error()
		_ = c.persist()
		return err
	}
	now := c.clock.Now().UTC()
	c.state.Phase = "boot_grace"
	c.state.OffIssuedAt = &now
	c.state.Reason = "plug power restored after interrupted cycle"
	return c.persist()
}
func (c *HangRecoveryController) resumeCycle(ctx context.Context, now time.Time) error {
	s := &c.state
	on, err := c.plug.Status(ctx)
	if err != nil {
		if s.Phase == "off_issued" || s.Phase == "off_verified" {
			return c.restoreOn(ctx)
		}
		return err
	}
	if s.Phase == "off_issued" {
		if on {
			if err := c.auditAction(ctx, "off"); err != nil {
				return err
			}
			return c.plug.Off(ctx)
		}
		if r, ok := c.plug.(HangPowerReading); ok {
			w, e := r.PowerWatts(ctx)
			if e != nil {
				return c.restoreOn(ctx)
			}
			if w > 1 {
				return c.restoreOn(ctx)
			}
		}
		s.Phase = "off_verified"
		verified := now
		s.OffVerifiedAt = &verified
		return c.persist()
	}
	offDuration := c.cfg.OffDuration
	if s.CycleOffDurationSeconds > 0 {
		offDuration = time.Duration(s.CycleOffDurationSeconds) * time.Second
	}
	if s.OffVerifiedAt == nil || now.Sub(*s.OffVerifiedAt) < offDuration {
		return nil
	}
	if err := c.auditAction(ctx, "on"); err != nil && c.log != nil {
		c.log.Error("hang recovery ON audit write failed", "node_id", c.cfg.NodeID, "error", err)
	}
	if err := c.plug.On(ctx); err != nil {
		return err
	}
	on, err = c.plug.Status(ctx)
	if err != nil {
		return err
	}
	if !on {
		return errors.New("plug did not verify ON after automatic power command")
	}
	s.Phase = "boot_grace"
	s.OffIssuedAt = &now
	s.ConnectedAt = nil
	s.Reason = "plug power restored; waiting for host and node"
	return c.persist()
}
func missingAccelerators(expected, present []string) []string {
	seen := make(map[string]bool, len(present))
	for _, id := range present {
		seen[id] = true
	}
	missing := make([]string, 0)
	for _, id := range expected {
		if id != "" && !seen[id] {
			missing = append(missing, id)
		}
	}
	return missing
}
func (c *HangRecoveryController) hardwareMissing(ctx context.Context, now time.Time, missing []string) error {
	s := &c.state
	s.Phase = "hardware_missing"
	s.MissingAccelerators = append([]string(nil), missing...)
	s.Reason = "hardware missing: " + strings.Join(missing, ", ")
	if c.cfg.RecycleOnMissingCards && !s.MissingCardsRetryUsed && len(s.Attempts) < c.cfg.MaxCycles {
		s.MissingCardsRetryUsed = true
		s.CycleOffDurationSeconds = int(c.cfg.MissingCardsOffDuration / time.Second)
		if c.cfg.MissingCardsOffDuration <= 0 {
			s.CycleOffDurationSeconds = 60
		}
		s.OffIssuedAt = &now
		s.OffVerifiedAt = nil
		s.LastCycle = &now
		s.Attempts = append(s.Attempts, now)
		s.Phase = "off_issued"
		s.Reason = "retrying recovery with extended power-off for missing accelerators"
		if err := c.persist(); err != nil {
			return err
		}
		if err := c.auditAction(ctx, "off"); err != nil {
			return err
		}
		return c.plug.Off(ctx)
	}
	s.Alert = true
	if err := c.persist(); err != nil {
		return err
	}
	if c.alert != nil {
		c.alert(c.cfg.NodeID, s.Reason)
	}
	auditErr := c.auditAction(ctx, "hardware_missing")
	if c.log != nil {
		c.log.Error("hang recovery hardware missing", "node_id", c.cfg.NodeID, "missing_accelerators", missing)
	}
	return auditErr
}
func (c *HangRecoveryController) auditAction(ctx context.Context, action string) error {
	if c.audit != nil {
		return c.audit(ctx, c.cfg.NodeID, action)
	}
	return nil
}
func (c *HangRecoveryController) persist() error {
	if err := os.MkdirAll(filepath.Dir(c.statePath), 0700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(c.state, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(c.statePath), ".hang-*.tmp")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(name, c.statePath)
}
