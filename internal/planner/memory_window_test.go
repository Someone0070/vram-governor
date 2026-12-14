package planner

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestOutsideStartupSpikeAgesOutAndRecurringPeakSurvives(t *testing.T) {
	var w outsideMemoryWindow
	now := time.Unix(1, 0)
	cadence := time.Second
	observe := func(tick int, rss uint64) uint64 {
		return w.observe(now.Add(time.Duration(tick)*cadence), cadence, rss, 5)
	}
	if observe(0, 2000) != 2000 || observe(1, 100) != 100 {
		t.Fatal("startup spike retained", w)
	}
	observe(4, 200)
	// Longest measured spike interval is four refreshes; N=4.
	for tick := 5; tick < 8; tick++ {
		if observe(tick, 100) != 200 {
			t.Fatal("recurring spike expired early", tick, w)
		}
	}
	if observe(8, 100) != 100 {
		t.Fatal("old peak did not expire", w)
	}
	observe(9, 300)
	if w.longest != 5*cadence {
		t.Fatal("longest interval not measured", w.longest)
	}
}

func TestEnvelopeLoggingBoundedByEvaluationOrCadence(t *testing.T) {
	processMemory.Lock()
	oldLog, oldCadence, oldWindow := processMemory.log, processMemory.cadence, processMemory.outsideWindow
	oldOutside, oldEvaluation, oldEnvelope, oldKnown := processMemory.outside, processMemory.evaluation, processMemory.envelope, processMemory.known
	oldLogged, oldAt := processMemory.logged, processMemory.loggedAt
	var output bytes.Buffer
	processMemory.log = slog.New(slog.NewTextHandler(&output, nil))
	processMemory.cadence = time.Second
	processMemory.outsideWindow = outsideMemoryWindow{}
	processMemory.outside, processMemory.evaluation, processMemory.known = 0, 1<<20, false
	processMemory.loggedAt = time.Time{}
	processMemory.Unlock()
	defer func() {
		processMemory.Lock()
		defer processMemory.Unlock()
		processMemory.log, processMemory.cadence, processMemory.outsideWindow = oldLog, oldCadence, oldWindow
		processMemory.outside, processMemory.evaluation, processMemory.envelope, processMemory.known = oldOutside, oldEvaluation, oldEnvelope, oldKnown
		processMemory.logged, processMemory.loggedAt = oldLogged, oldAt
	}()
	rss := uint64(128 << 20)
	read := func(path string) ([]byte, error) {
		switch filepath.ToSlash(path) {
		case "/proc/self/status":
			return []byte("VmRSS: " + strconv.FormatUint(rss/1024, 10) + " kB"), nil
		case "/sys/fs/cgroup/memory.max":
			return []byte("4294967296"), nil
		case "/sys/fs/cgroup/memory.current":
			return []byte(strconv.FormatUint(rss+128<<20, 10)), nil
		}
		return nil, os.ErrNotExist
	}
	now := time.Unix(1, 0)
	set := func(v int64) int64 { return v }
	for i := 0; i < 9; i++ {
		rss += 1024
		refreshMemoryLimitAt(read, set, now.Add(time.Duration(i)*time.Second/9))
	}
	if n := strings.Count(output.String(), "controller memory envelope"); n != 1 {
		t.Fatalf("jitter logged %d envelopes", n)
	}
	// A full refresh cadence without a material change logs nothing more.
	refreshMemoryLimitAt(read, set, now.Add(time.Second))
	if n := strings.Count(output.String(), "controller memory envelope"); n != 1 {
		t.Fatalf("cadence logged %d envelopes", n)
	}
	rss += 2 << 20
	refreshMemoryLimitAt(read, set, now.Add(time.Second+time.Millisecond))
	if n := strings.Count(output.String(), "controller memory envelope"); n != 1 {
		t.Fatalf("RSS jitter logged an envelope: %d", n)
	}
	// An exhausted planner changes availability immediately, even inside a tick.
	rss = 8 << 30
	refreshMemoryLimitAt(read, set, now.Add(time.Second+2*time.Millisecond))
	if n := strings.Count(output.String(), "controller memory envelope"); n != 2 {
		t.Fatalf("exhaustion did not log: %d", n)
	}
}

func TestEnvelopeJitterWithNoOrSmallEvaluationIsNotMaterial(t *testing.T) {
	for _, evaluation := range []uint64{0, 1, 1024} {
		before := MemoryEnvelope{Capacity: 4 << 30, SoftLimit: 3 << 30, RSS: 128 << 20, Remainder: 2 << 30, Allocation: 2 << 30, EvaluationPeak: evaluation}
		after := before
		after.RSS += 64 << 10
		after.SoftLimit -= 64 << 10
		after.Remainder -= 128 << 10
		after.Allocation -= 128 << 10
		if envelopeChanged(before, after) {
			t.Fatalf("evaluation=%d classified RSS jitter as material", evaluation)
		}
		after.Capacity /= 2
		if !envelopeChanged(before, after) {
			t.Fatal("capacity change missed")
		}
	}
}
