package workloads

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type burstFakePlug struct {
	on                bool
	onCalls, offCalls int
	statusErr         error
}

func (p *burstFakePlug) On(context.Context) error             { p.on = true; p.onCalls++; return nil }
func (p *burstFakePlug) Off(context.Context) error            { p.on = false; p.offCalls++; return nil }
func (p *burstFakePlug) Status(context.Context) (bool, error) { return p.on, p.statusErr }

type burstFakeHost struct{ calls int }

func (h *burstFakeHost) Poweroff(context.Context) error { h.calls++; return nil }

type burstFakeReach struct{ up bool }

func (r *burstFakeReach) Up(context.Context, string) (bool, error) { return r.up, nil }

type burstFakeFleet struct {
	connected                bool
	running, jobs            int
	online, withNode, spread float64
	scheduling               bool
	plugMismatch             bool
}

func (f *burstFakeFleet) NodeConnected(context.Context, string) (bool, error) {
	return f.connected, nil
}
func (f *burstFakeFleet) RunningOn(context.Context, string) (int, error) { return f.running, nil }
func (f *burstFakeFleet) AdmissibleDemand(context.Context, string, map[string]ModelPool, map[string]float64) (int, float64, float64, float64, error) {
	return f.jobs, f.online, f.withNode, f.spread, nil
}
func (f *burstFakeFleet) ServablePools(context.Context, string) (map[string]ModelPool, map[string]float64, error) {
	return map[string]ModelPool{}, map[string]float64{}, nil
}
func (f *burstFakeFleet) PlugMatchesNode(id string) bool { return id == "node" && !f.plugMismatch }
func (f *burstFakeFleet) SetScheduling(_ context.Context, _ string, on bool) error {
	f.scheduling = on
	return nil
}

type burstFakeClock struct{ now time.Time }

func (c *burstFakeClock) Now() time.Time                      { return c.now }
func (c *burstFakeClock) NewTicker(time.Duration) BurstTicker { return nil }
func (c *burstFakeClock) add(d time.Duration)                 { c.now = c.now.Add(d) }
func newBurstFixture(t *testing.T) (*BurstController, *burstFakeClock, *burstFakePlug, *burstFakeHost, *burstFakeReach, *burstFakeFleet) {
	t.Helper()
	clock := &burstFakeClock{now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	plug := &burstFakePlug{}
	host := &burstFakeHost{}
	reach := &burstFakeReach{}
	fleet := &burstFakeFleet{jobs: 10, online: 5000, withNode: 3000, spread: 400, scheduling: true}
	c, err := NewBurstController(BurstConfig{NodeID: "node", Host: "10.0.0.2", IdleOff: time.Minute, PlugCutDelay: time.Minute, CycleCap: 4}, filepath.Join(t.TempDir(), "state.json"), plug, host, reach, fleet, clock, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c, clock, plug, host, reach, fleet
}
func TestBurstControllerFullCycle(t *testing.T) {
	c, clock, plug, host, reach, fleet := newBurstFixture(t)
	ctx := context.Background()
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstBooting || !plug.on {
		t.Fatalf("start: %+v plug=%t", c.State(), plug.on)
	}
	reach.up = true
	clock.add(90 * time.Second)
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstOn {
		t.Fatalf("boot: %+v", c.State())
	}
	fleet.jobs = 0
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	clock.add(time.Minute)
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstDraining || fleet.scheduling {
		t.Fatalf("drain: %+v scheduling=%t", c.State(), fleet.scheduling)
	}
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstShuttingDown {
		t.Fatal(c.State())
	}
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstWaitingDown || host.calls != 1 {
		t.Fatalf("shutdown: %+v calls=%d", c.State(), host.calls)
	}
	reach.up = false
	clock.add(time.Minute)
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstWaitingDown {
		t.Fatalf("expected first unreachable observation to start cut delay: %+v", c.State())
	}
	clock.add(time.Minute)
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstCutting {
		t.Fatal(c.State())
	}
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstOff || plug.on || plug.offCalls != 1 || c.State().CyclesThisHour != 1 || !fleet.scheduling {
		t.Fatalf("cut: %+v plug=%t", c.State(), plug.on)
	}
}
func TestBurstControllerNeverCutsReachableOrConnected(t *testing.T) {
	for _, tc := range []struct {
		name          string
		up, connected bool
	}{{"reachable", true, false}, {"connected", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			c, clock, plug, _, reach, fleet := newBurstFixture(t)
			c.state.Phase = BurstWaitingDown
			c.state.PhaseSince = clock.Now().Add(-2 * time.Minute)
			plug.on = true
			reach.up = tc.up
			fleet.connected = tc.connected
			if err := c.persist(); err != nil {
				t.Fatal(err)
			}
			if err := c.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			if c.State().Phase != BurstWaitingDown || plug.offCalls != 0 {
				t.Fatalf("unsafe cut: %+v off=%d", c.State(), plug.offCalls)
			}
		})
	}
}
func TestBurstControllerCycleCapAndProductionDemand(t *testing.T) {
	c, _, plug, _, _, fleet := newBurstFixture(t)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.onCalls != 1 {
		t.Fatal("production-like demand did not justify power-on")
	}
	c.state.Phase = BurstOff
	c.state.CyclesThisHour = 4
	if err := c.persist(); err != nil {
		t.Fatal(err)
	}
	plug.on = false
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.onCalls != 1 || c.State().Phase != BurstOff {
		t.Fatalf("cycle cap ignored: %+v", c.State())
	}
	fleet.online = 100
	fleet.withNode = 0
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.onCalls != 1 {
		t.Fatal("low demand powered on node")
	}
}

func TestBurstControllerQueuedDemandWithoutAssignedAcceleratorsPowersOn(t *testing.T) {
	c, _, plug, _, _, fleet := newBurstFixture(t)
	// These are queued fleet rows; no accelerator has been assigned yet.
	fleet.jobs, fleet.online, fleet.withNode = 3, 900, 300
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !plug.on || plug.onCalls != 1 {
		t.Fatalf("unassigned queued demand did not power on: state=%+v calls=%d", c.State(), plug.onCalls)
	}
}

func TestBurstControllerCutRequiresRunningPlugAndReachabilityRechecks(t *testing.T) {
	for _, tc := range []struct {
		name         string
		running      int
		plugMismatch bool
		statusErr    error
	}{
		{name: "running-work", running: 1},
		{name: "wrong-plug", plugMismatch: true},
		{name: "plug-api-error", statusErr: errors.New("plug command API disabled")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, clock, plug, _, reach, fleet := newBurstFixture(t)
			c.state.Phase, c.state.PhaseSince = BurstCutting, clock.Now().Add(-2*time.Minute)
			unreachableSince := clock.Now().Add(-2 * time.Minute)
			c.state.UnreachableSince = &unreachableSince
			plug.on, plug.statusErr = true, tc.statusErr
			reach.up, fleet.connected, fleet.running, fleet.plugMismatch = false, false, tc.running, tc.plugMismatch
			if err := c.persist(); err != nil {
				t.Fatal(err)
			}
			if err := c.Step(context.Background()); err == nil {
				t.Fatal("unsafe cut passed re-verification")
			}
			if plug.offCalls != 0 || c.State().Phase != BurstCutting {
				t.Fatalf("cut was performed: state=%+v off=%d", c.State(), plug.offCalls)
			}
		})
	}
}
func TestBurstControllerRestartLoadsEveryPhase(t *testing.T) {
	phases := []BurstPhase{BurstOff, BurstPoweringOn, BurstBooting, BurstOn, BurstDraining, BurstShuttingDown, BurstWaitingDown, BurstCutting}
	for _, phase := range phases {
		t.Run(string(phase), func(t *testing.T) {
			c, clock, plug, host, reach, fleet := newBurstFixture(t)
			c.state.Phase = phase
			c.state.PhaseSince = clock.Now()
			if err := c.persist(); err != nil {
				t.Fatal(err)
			}
			restarted, err := NewBurstController(c.cfg, c.statePath, plug, host, reach, fleet, clock, nil)
			if err != nil {
				t.Fatal(err)
			}
			if restarted.State().Phase != phase {
				t.Fatalf("restarted in %s, want %s", restarted.State().Phase, phase)
			}
			if phase == BurstCutting {
				fleet.connected = true
				plug.on = true
				if err := restarted.Step(context.Background()); err == nil {
					t.Fatal("recovered cutting state allowed connected host power cut")
				}
				if plug.offCalls != 0 {
					t.Fatal("recovered cutting state switched plug off")
				}
			}
		})
	}
}
func TestBurstStateAtomicPathAndCutDelay(t *testing.T) {
	c, clock, plug, _, reach, fleet := newBurstFixture(t)
	if _, err := os.Stat(c.statePath); err != nil {
		t.Fatal(err)
	}
	c.state.Phase = BurstWaitingDown
	c.state.PhaseSince = clock.Now()
	plug.on = true
	if err := c.persist(); err != nil {
		t.Fatal(err)
	}
	reach.up = false
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstWaitingDown {
		t.Fatal("cut delay was ignored")
	}
	clock.add(time.Minute)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstCutting || fleet.connected {
		t.Fatal(c.State())
	}
}

func TestBurstManualActionsAndModeOverride(t *testing.T) {
	c, clock, plug, host, reach, fleet := newBurstFixture(t)
	ctx := context.Background()
	if err := c.ManualPower(ctx, "power_on"); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstBooting || !plug.on || c.State().Override != "manual" {
		t.Fatalf("manual power on did not enter booting: %+v", c.State())
	}
	reach.up = true
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstOn {
		t.Fatalf("reachable host did not become on: %+v", c.State())
	}
	if err := c.ManualPower(ctx, "shutdown_soft_then_plug"); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstDraining || fleet.scheduling {
		t.Fatalf("manual shutdown did not drain: %+v scheduling=%t", c.State(), fleet.scheduling)
	}
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstShuttingDown {
		t.Fatalf("manual shutdown did not wait for drain: %+v", c.State())
	}
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if host.calls != 1 || c.State().Phase != BurstWaitingDown {
		t.Fatalf("software poweroff was not issued: %+v", c.State())
	}
	reach.up = false
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	clock.add(59 * time.Second)
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if plug.offCalls != 0 {
		t.Fatal("manual software shutdown cut power before 60 seconds")
	}
	clock.add(time.Second)
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Step(ctx); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstOff || plug.offCalls != 1 {
		t.Fatalf("manual shutdown did not finish through burst state machine: %+v", c.State())
	}
	if err := c.SetMode(ctx, "always_on"); err != nil {
		t.Fatal(err)
	}
	if c.State().Mode != "always_on" || c.State().Override != "" {
		t.Fatalf("mode change did not clear manual override: %+v", c.State())
	}
}

func TestBurstManualPlugOffRefusesControllerHost(t *testing.T) {
	c, _, plug, _, _, _ := newBurstFixture(t)
	c.cfg.PowersController = true
	plug.on = true
	if err := c.ManualPower(context.Background(), "plug_off"); err == nil {
		t.Fatal("manual wall cut accepted for controller host")
	}
	if plug.offCalls != 0 {
		t.Fatal("controller plug was switched off")
	}
}

func TestBurstPlugOnlyManualPowerOnNeedsNoSSHDependency(t *testing.T) {
	_, _, plug, _, _, fleet := newBurstFixture(t)
	c, err := NewBurstController(BurstConfig{NodeID: "node", Mode: "always_on"}, filepath.Join(t.TempDir(), "plug-only.json"), plug, nil, nil, fleet, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.ManualPower(context.Background(), "power_on"); err != nil {
		t.Fatal(err)
	}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != BurstBooting || c.State().DisabledReason == "" {
		t.Fatalf("plug-only host was not left in a safe observed booting state: %+v", c.State())
	}
}

func TestBurstAlwaysOnControllerReconcilesConnectedHost(t *testing.T) {
	c, _, _, _, _, fleet := newBurstFixture(t)
	fleet.connected = true
	if err := c.SetMode(context.Background(), "always_on"); err != nil {
		t.Fatal(err)
	}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if state := c.State(); state.Phase != BurstOn || state.LastDecision != "always-on node is connected" {
		t.Fatalf("connected always-on node was not reconciled: %+v", state)
	}
}

func TestBurstAlwaysOnModeCancelsPendingShutdown(t *testing.T) {
	c, clock, _, _, _, fleet := newBurstFixture(t)
	c.state.Phase, c.state.PhaseSince = BurstDraining, clock.Now()
	fleet.scheduling = false
	if err := c.persist(); err != nil {
		t.Fatal(err)
	}
	if err := c.SetMode(context.Background(), "always_on"); err != nil {
		t.Fatal(err)
	}
	if state := c.State(); state.Phase != BurstOn || fleet.scheduling != true || state.Mode != "always_on" {
		t.Fatalf("always-on did not cancel draining: %+v scheduling=%t", state, fleet.scheduling)
	}
}

func TestBurstAlwaysOnModeNeverCutsPowerAfterShutdown(t *testing.T) {
	for _, phase := range []BurstPhase{BurstWaitingDown, BurstCutting} {
		t.Run(string(phase), func(t *testing.T) {
			c, clock, plug, _, reach, fleet := newBurstFixture(t)
			c.state.Phase, c.state.PhaseSince, c.state.Mode = phase, clock.Now().Add(-2*time.Minute), "always_on"
			unreachable := clock.Now().Add(-2 * time.Minute)
			c.state.UnreachableSince = &unreachable
			plug.on = true
			reach.up = false
			fleet.connected = false
			if err := c.persist(); err != nil {
				t.Fatal(err)
			}
			if err := c.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			if c.State().Phase != BurstOff || plug.offCalls != 0 || !plug.on {
				t.Fatalf("always-on mode cut wall power: state=%+v off=%d plug=%t", c.State(), plug.offCalls, plug.on)
			}
		})
	}
}
