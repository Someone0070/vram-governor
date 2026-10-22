package planner

import "time"

type outsideMemorySample struct {
	tick  int64
	bytes uint64
}

// Outside observations are coalesced into refresh-cadence buckets. N is
// ceil(longest observed interval between rising non-planning spikes / cadence),
// at least one observation. A rise larger than an evaluation is a spike. Before
// a recurrence is measured there is only one cadence of evidence to retain;
// this lets a one-off startup spike expire. The scalar longest interval survives
// expiry, so recurring controller work retains its whole measured cycle.
type outsideMemoryWindow struct {
	epoch, lastSpike time.Time
	previous         uint64
	longest          time.Duration
	samples          []outsideMemorySample
}

func (w *outsideMemoryWindow) observe(now time.Time, cadence time.Duration, rss, evaluation uint64) uint64 {
	if w.epoch.IsZero() {
		w.epoch = now
		w.lastSpike = now
	}
	if subtract(rss, w.previous) > evaluation {
		w.longest = max(w.longest, now.Sub(w.lastSpike))
		w.lastSpike = now
	}
	w.previous = rss
	tick := int64(now.Sub(w.epoch) / cadence)
	n := max(int64(1), int64(w.longest/cadence))
	if time.Duration(n)*cadence < w.longest {
		n++
	}
	first := 0
	for first < len(w.samples) && w.samples[first].tick <= tick-n {
		first++
	}
	copy(w.samples, w.samples[first:])
	w.samples = w.samples[:len(w.samples)-first]
	if len(w.samples) > 0 && w.samples[len(w.samples)-1].tick == tick {
		w.samples[len(w.samples)-1].bytes = max(w.samples[len(w.samples)-1].bytes, rss)
	} else {
		w.samples = append(w.samples, outsideMemorySample{tick, rss})
	}
	peak := uint64(0)
	for _, sample := range w.samples {
		peak = max(peak, sample.bytes)
	}
	return peak
}

func envelopeChanged(before, after MemoryEnvelope) bool {
	// Evaluation allocations can be zero or smaller than ordinary RSS/GC
	// jitter. Usage follows refresh cadence; capacity and exhaustion log at once.
	return before.Capacity != after.Capacity || (before.Allocation == 0) != (after.Allocation == 0)
}
