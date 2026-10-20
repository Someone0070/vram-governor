package workloads

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// Throughput governor. More jobs at once raise a route's combined speed only
// up to a point: the Qwen3.8 27B split over three cards wrote 41 tok/s with
// one job and 62 with four, but about 53 with ten. Each route learns its
// combined writing speed at every job count from live traffic (samples taken
// while every job on it is writing and none came or went), and:
//   - admits another job only while the curve does not show that one more
//     job lowers the total (unknown or stale points are tried: exploring),
//   - pauses the job with the least invested work when the route runs
//     measurably slower than it did with one job fewer.
// A paused job's KV goes to RAM and it resumes in seconds (see overcommit.go).

var (
	curveMinSamples = 5               // samples before a point is trusted
	curveStale      = 5 * time.Minute // older points are explored again
)

type tpsStat struct {
	model          string
	mean, variance float64
	count          int
	last           time.Time
}

func (s *tpsStat) add(x float64, now time.Time) {
	s.count++
	alpha := math.Max(0.1, 1/float64(s.count))
	delta := x - s.mean
	s.mean += alpha * delta
	s.variance = (1 - alpha) * (s.variance + alpha*delta*delta)
	s.last = now
}

// trusted reports whether the point has enough recent samples to act on.
func (s *tpsStat) trusted(now time.Time) bool {
	return s != nil && s.count >= curveMinSamples && now.Sub(s.last) < curveStale
}

// margin is two standard errors of the point's mean.
func (s *tpsStat) margin() float64 {
	n := math.Min(float64(s.count), 10) // EWMA keeps about ten samples' weight
	return 2 * math.Sqrt(s.variance/n)
}

// slower reports whether a is measurably slower than b.
func slower(a, b *tpsStat) bool {
	return a.mean+a.margin() < b.mean-b.margin()
}

type curveJob struct {
	model   string
	id      string
	written int64
	writing bool
}

// sampleCurveLocked records target's combined writing speed for its current
// job count when the sample is clean: the same jobs as at the last tick, all
// of them writing. Callers hold w.mu.
func (w *parkWatch) sampleCurveLocked(targetID string, jobs []curveJob, now time.Time) {
	if w.curves == nil {
		w.curves, w.prevTokens, w.prevSet, w.prevAt = map[string]map[int]*tpsStat{}, map[string]int64{}, map[string]string{}, map[string]time.Time{}
	}
	ids := make([]string, 0, len(jobs))
	clean := len(jobs) > 0
	for _, job := range jobs {
		ids = append(ids, job.id)
		if !job.writing || job.model != jobs[0].model {
			clean = false
		}
	}
	sort.Strings(ids)
	set := strings.Join(ids, ",")
	previous, at := w.prevSet[targetID], w.prevAt[targetID]
	if clean && previous == set && now.After(at) {
		var written int64
		for _, job := range jobs {
			if delta := job.written - w.prevTokens[job.id]; delta > 0 {
				written += delta
			}
		}
		curve := w.curves[targetID]
		if curve == nil {
			curve = map[int]*tpsStat{}
			w.curves[targetID] = curve
		}
		if curve[len(jobs)] == nil || curve[len(jobs)].model != jobs[0].model {
			curve[len(jobs)] = &tpsStat{model: jobs[0].model}
		}
		sample := float64(written) / now.Sub(at).Seconds()
		curve[len(jobs)].add(sample, now)
		if w.persistCurve != nil {
			w.persistCurve(targetID, jobs[0].model, len(jobs), sample, now)
		}
	}
	for _, job := range jobs {
		w.prevTokens[job.id] = job.written
	}
	w.prevSet[targetID], w.prevAt[targetID] = set, now
}

// forgetJobsLocked drops per-job samples of jobs no longer running.
func (w *parkWatch) forgetJobsLocked(running map[string]bool) {
	for id := range w.prevTokens {
		if !running[id] {
			delete(w.prevTokens, id)
		}
	}
}

// moreJobsSlowerLocked reports why one more job than running would lower
// target's combined speed, or "". Callers hold w.mu.
func (w *parkWatch) moreJobsSlowerLocked(targetID string, running int, now time.Time) string {
	curve := w.curves[targetID]
	at, next := curve[running], curve[running+1]
	if !at.trusted(now) || !next.trusted(now) || !slower(next, at) {
		return ""
	}
	return fmt.Sprintf("%d jobs at once write %.0f tok/s on this route, %d write %.0f: waiting for one to finish", running+1, next.mean, running, at.mean)
}

// fewerJobsFasterLocked reports whether target ran measurably faster with
// one job fewer than it has writing now. Callers hold w.mu.
func (w *parkWatch) fewerJobsFasterLocked(targetID string, writing int, now time.Time) (bool, float64, float64) {
	curve := w.curves[targetID]
	at, fewer := curve[writing], curve[writing-1]
	if writing < 2 || !at.trusted(now) || !fewer.trusted(now) || !slower(at, fewer) {
		return false, 0, 0
	}
	return true, at.mean, fewer.mean
}

// throughputAllowsLocked is the governor's admission check for one more job
// beside running ones. Callers hold placementMu.
func (m *Manager) throughputAllowsLocked(targetID string, running int) string {
	if running <= 0 {
		return ""
	}
	w := &m.parkWatch
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.moreJobsSlowerLocked(targetID, running, time.Now())
}
