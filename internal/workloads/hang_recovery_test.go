package workloads

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

type hangFakePlug struct {
	on                bool
	watts             float64
	offCalls, onCalls int
}

func (p *hangFakePlug) On(context.Context) error { p.on = true; p.onCalls++; return nil }
func (p *hangFakePlug) Off(context.Context) error {
	p.on = false
	p.watts = 0
	p.offCalls++
	return nil
}
func (p *hangFakePlug) Status(context.Context) (bool, error)        { return p.on, nil }
func (p *hangFakePlug) PowerWatts(context.Context) (float64, error) { return p.watts, nil }

type hangFakeProber struct{ up bool }

func (p *hangFakeProber) Reachable(context.Context, string, []int) bool { return p.up }

type hangFakeFleet struct {
	connected, intentional bool
	reason                 string
	accelerators           []string
}

func (f *hangFakeFleet) Connected(context.Context, string) (bool, error) { return f.connected, nil }
func (f *hangFakeFleet) Accelerators(context.Context, string) ([]string, error) {
	return append([]string(nil), f.accelerators...), nil
}
func (f *hangFakeFleet) IntentionalOff(context.Context, string) (bool, string, error) {
	return f.intentional, f.reason, nil
}

func finishHangCycle(t *testing.T, c *HangRecoveryController, clock *burstFakeClock) {
	t.Helper()
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(c.cfg.OffDuration)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestHangRecoveryMissingCardsAlertsWithoutFurtherPlugAction(t *testing.T) {
	c, clock, plug, p, f, _ := newHangFixture(t, 2)
	f.accelerators = []string{"gpu0", "gpu1"}
	makeHang(c, plug, p, f, clock)
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	finishHangCycle(t, c, clock)
	f.connected, p.up = true, true
	f.accelerators = []string{"gpu0"}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(5 * time.Minute)
	alerts := 0
	c.alert = func(_, _ string) { alerts++ }
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != "hardware_missing" || len(c.State().MissingAccelerators) != 1 || c.State().MissingAccelerators[0] != "gpu1" || alerts != 1 || plug.offCalls != 1 {
		t.Fatalf("missing-card recovery state=%+v alerts=%d plug=%+v", c.State(), alerts, plug)
	}
}

func TestHangRecoveryMissingCardsRetriesExactlyOnceWithLongOff(t *testing.T) {
	c, clock, plug, p, f, _ := newHangFixture(t, 3)
	c.cfg.RecycleOnMissingCards = true
	c.cfg.HardwareGrace = time.Minute
	c.cfg.MissingCardsOffDuration = time.Minute
	f.accelerators = []string{"gpu0", "gpu1"}
	makeHang(c, plug, p, f, clock)
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	finishHangCycle(t, c, clock)
	f.connected, p.up = true, true
	f.accelerators = []string{"gpu0"}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(time.Minute)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.offCalls != 2 || c.State().Phase != "off_issued" {
		t.Fatalf("retry was not issued: %+v plug=%+v", c.State(), plug)
	}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(15 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.onCalls != 1 || plug.on {
		t.Fatalf("retry did not honor extended off duration: %+v", plug)
	}
	clock.add(45 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.connected, p.up = true, true
	clock.add(time.Minute)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(time.Minute)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != "hardware_missing" || plug.offCalls != 2 || len(c.State().Attempts) != 2 {
		t.Fatalf("retry looped or did not alert: %+v plug=%+v", c.State(), plug)
	}
}

func TestHangRecoveryCardsRestoredReturnsToMonitoring(t *testing.T) {
	c, clock, plug, p, f, _ := newHangFixture(t, 2)
	f.accelerators = []string{"gpu0", "gpu1"}
	makeHang(c, plug, p, f, clock)
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	finishHangCycle(t, c, clock)
	f.connected, p.up = true, true
	f.accelerators = []string{"gpu0"}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(5 * time.Minute)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.accelerators = []string{"gpu0", "gpu1"}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != "monitoring" || c.State().Reason != "hardware restored" {
		t.Fatalf("cards did not restore monitoring: %+v", c.State())
	}
}

func TestHangRecoveryRestartPreservesExpectedAccelerators(t *testing.T) {
	c, clock, plug, p, f, path := newHangFixture(t, 2)
	f.accelerators = []string{"gpu0", "gpu1"}
	makeHang(c, plug, p, f, clock)
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	restarted, err := NewHangRecoveryController(c.cfg, path, plug, f, clock, p, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := restarted.State().ExpectedAccelerators; len(got) != 2 || got[1] != "gpu1" {
		t.Fatalf("expected snapshot lost on restart: %+v", got)
	}
}
func newHangFixture(t *testing.T, cap int) (*HangRecoveryController, *burstFakeClock, *hangFakePlug, *hangFakeProber, *hangFakeFleet, string) {
	t.Helper()
	clock := &burstFakeClock{now: time.Date(2026, 10, 23, 7, 0, 0, 0, time.UTC)}
	plug := &hangFakePlug{on: true, watts: 80}
	probe := &hangFakeProber{up: true}
	fleet := &hangFakeFleet{connected: true}
	path := filepath.Join(t.TempDir(), "recovery.json")
	cfg := HangRecoveryConfig{NodeID: "worker", Host: "worker-host", ProbePorts: []int{22, 443}, SuspectAfter: 5 * time.Second, OffDuration: 15 * time.Second, BootGrace: 10 * time.Minute, Window: 6 * time.Hour, MaxCycles: cap}
	c, err := NewHangRecoveryController(cfg, path, plug, fleet, clock, probe, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return c, clock, plug, probe, fleet, path
}
func makeHang(c *HangRecoveryController, plug *hangFakePlug, p *hangFakeProber, f *hangFakeFleet, clock *burstFakeClock) {
	f.connected = false
	p.up = false
	plug.watts = 133
	if err := c.Step(context.Background()); err != nil {
		panic(err)
	}
}
func TestHangRecoveryHealthyHostNeverCycles(t *testing.T) {
	c, _, plug, _, _, _ := newHangFixture(t, 2)
	for i := 0; i < 5; i++ {
		if err := c.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if plug.offCalls != 0 {
		t.Fatalf("healthy node cycled %d times", plug.offCalls)
	}
	if c.State().IdleFloorWatts == nil {
		t.Fatal("healthy idle floor was not learned")
	}
}
func TestHangRecoveryPlugOffOrBurstOffNeverCycles(t *testing.T) {
	for _, tc := range []struct {
		name        string
		plug        bool
		intentional bool
	}{{"plug off", false, false}, {"burst off", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			c, clock, plug, p, f, _ := newHangFixture(t, 2)
			plug.on = tc.plug
			f.connected = false
			f.intentional = tc.intentional
			f.reason = "burst phase off"
			p.up = false
			plug.watts = 0
			if tc.plug {
				plug.watts = 133
			}
			if err := c.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			clock.add(time.Minute)
			if err := c.Step(context.Background()); err != nil {
				t.Fatal(err)
			}
			if plug.offCalls != 0 {
				t.Fatal("intentional off state was cycled")
			}
		})
	}
}
func TestHangRecoveryShortSuspectWindowDoesNotAct(t *testing.T) {
	c, clock, plug, p, f, _ := newHangFixture(t, 2)
	makeHang(c, plug, p, f, clock)
	clock.add(2 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.offCalls != 0 {
		t.Fatal("cycle started before suspect window")
	}
}
func TestHangRecoveryFullWindowVerifiesOffBeforeOn(t *testing.T) {
	c, clock, plug, p, f, _ := newHangFixture(t, 2)
	makeHang(c, plug, p, f, clock)
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.offCalls != 1 || plug.onCalls != 0 || plug.on {
		t.Fatalf("expected verified OFF before ON, plug=%+v", plug)
	}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(15 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.onCalls != 1 || !plug.on {
		t.Fatalf("ON was not issued after off interval: %+v", plug)
	}
	if len(c.State().Attempts) != 1 {
		t.Fatalf("cycle attempts=%d", len(c.State().Attempts))
	}
}
func TestHangRecoveryRestartAfterOffRestoresPower(t *testing.T) {
	c, clock, plug, p, f, path := newHangFixture(t, 2)
	makeHang(c, plug, p, f, clock)
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.on {
		t.Fatal("fixture did not leave plug OFF")
	}
	cfg := c.cfg
	restarted, err := NewHangRecoveryController(cfg, path, plug, f, clock, p, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !plug.on || plug.onCalls != 1 || restarted.State().Phase != "boot_grace" {
		t.Fatalf("startup did not restore plug: plug=%+v state=%+v", plug, restarted.State())
	}
}
func TestHangRecoveryCycleCapRaisesPersistentAlert(t *testing.T) {
	c, clock, plug, p, f, _ := newHangFixture(t, 1)
	makeHang(c, plug, p, f, clock)
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(15 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(15 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.connected = true
	p.up = true
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.connected = false
	p.up = false
	plug.watts = 133
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c.State().Phase != "alert" || !c.State().Alert || plug.offCalls != 1 {
		t.Fatalf("cap did not stop cycling and persist alert: %+v off=%d", c.State(), plug.offCalls)
	}
}
func TestHangRecoveryOpenProbePortPreventsCycleWhenAgentLost(t *testing.T) {
	c, clock, plug, p, f, _ := newHangFixture(t, 2)
	f.connected = false
	p.up = true
	plug.watts = 133
	for i := 0; i < 4; i++ {
		if err := c.Step(context.Background()); err != nil {
			t.Fatal(err)
		}
		clock.add(time.Minute)
	}
	if plug.offCalls != 0 {
		t.Fatal("reachable TCP probe did not protect node")
	}
}

// A host that freezes while idle draws about its healthy idle floor; it must
// still count as powered (production: 133 W frozen vs ~110-130 W idle).
func TestHangRecoveryFrozenAtIdleFloorStillCycles(t *testing.T) {
	c, clock, plug, p, f, _ := newHangFixture(t, 2)
	plug.watts = 120
	if err := c.Step(context.Background()); err != nil { // learns the idle floor
		t.Fatal(err)
	}
	f.connected, p.up = false, false
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.add(6 * time.Second)
	if err := c.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	if plug.offCalls != 1 {
		t.Fatalf("host frozen at its idle draw was not power-cycled: %+v state=%+v", plug, c.State())
	}
	// standby draw (a few watts) is not "powered"
	c2, clock2, plug2, p2, f2, _ := newHangFixture(t, 2)
	plug2.watts = 120
	_ = c2.Step(context.Background())
	f2.connected, p2.up, plug2.watts = false, false, 4
	_ = c2.Step(context.Background())
	clock2.add(6 * time.Second)
	_ = c2.Step(context.Background())
	if plug2.offCalls != 0 {
		t.Fatal("standby-level draw was treated as a powered hang")
	}
}
