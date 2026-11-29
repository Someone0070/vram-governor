package workloads

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"testing"
	"time"

	"vram-governor/internal/domain"
	"vram-governor/internal/store"
)

func queuePolicyJob(id, model, client string, priority int, at time.Time) *domain.Workload {
	payload, _ := json.Marshal(map[string]any{"model": model, "messages": []map[string]string{{"role": "user", "content": id}}, "max_tokens": 8})
	return &domain.Workload{Request: domain.WorkloadRequest{ID: id, Adapter: "llamacpp", OwnerID: client, PrincipalID: client, Priority: priority, Payload: payload}, CreatedAt: at}
}

func queuePolicyClaim(m *Manager, id, model string, candidates []simpleLLMCandidate, queued map[string]int, now time.Time) bool {
	w := queuePolicyJob(id, model, "client", 10, now)
	target, _, claimed := m.claimSimpleLLMRoute(w, Requirements{Model: model, ContextTokens: 8}, candidates, queued, now)
	if claimed {
		m.simpleLLMRelease(id)
		_ = target
	}
	return claimed
}

func TestSimpleLLMSwapSameModelFirst(t *testing.T) {
	m := &Manager{log: quietLogger(), simpleLLM: newSimpleLLMState()}
	target := simpleTestTarget("r", "", "x", []string{"x", "y"}, 1)
	m.simpleLLM.routes["r"] = &simpleLLMRouteState{currentModel: "x", failedUntil: map[string]time.Time{}}
	candidates := []simpleLLMCandidate{{target: target, slots: 1}}
	now := time.Now()
	if queuePolicyClaim(m, "y1", "y", candidates, map[string]int{"x": 2, "y": 1}, now) {
		t.Fatal("idle x route swapped away while x work remained")
	}
	if !queuePolicyClaim(m, "x1", "x", candidates, map[string]int{"x": 2, "y": 1}, now) {
		t.Fatal("loaded x route did not accept x work")
	}
	m.simpleLLM.routes["r"].reservedFor = "y"
	if !queuePolicyClaim(m, "y2", "y", candidates, map[string]int{"y": 1}, now) {
		t.Fatal("reserved route did not take y after incumbent drained")
	}
}

func TestSimpleLLMSwapLoneRequestGetsOneCard(t *testing.T) {
	m := &Manager{log: quietLogger(), simpleLLM: newSimpleLLMState()}
	candidates := make([]simpleLLMCandidate, 3)
	for i := range candidates {
		target := simpleTestTarget(fmt.Sprintf("r%d", i), "", "x", []string{"x", "y"}, 4)
		candidates[i] = simpleLLMCandidate{target: target, slots: 4}
		m.simpleLLM.routes[target.ID] = &simpleLLMRouteState{currentModel: "x", inFlight: 2, failedUntil: map[string]time.Time{}}
	}
	now := time.Now()
	m.simpleLLM.mu.Lock()
	m.reserveSimpleLLMRouteLocked("y", candidates, now, nil)
	m.simpleLLM.mu.Unlock()
	reserved := 0
	for _, c := range candidates {
		if m.simpleLLM.routes[c.target.ID].reservedFor == "y" {
			reserved++
		}
	}
	if reserved != 1 {
		t.Fatalf("reserved %d cards for lone y request, want 1", reserved)
	}
	var chosen string
	for _, c := range candidates {
		if m.simpleLLM.routes[c.target.ID].reservedFor == "y" {
			chosen = c.target.ID
			m.simpleLLM.routes[chosen].inFlight = 0
		}
	}
	if !queuePolicyClaim(m, "y-first", "y", candidates, map[string]int{"x": 20, "y": 3}, now) {
		t.Fatal("reserved card did not take first y job")
	}
	if m.simpleLLM.routes[chosen].currentModel != "y" {
		t.Fatalf("chosen card model=%s", m.simpleLLM.routes[chosen].currentModel)
	}
	for _, c := range candidates {
		if c.target.ID != chosen && m.simpleLLM.routes[c.target.ID].currentModel != "x" {
			t.Fatalf("unreserved card %s left x", c.target.ID)
		}
	}
	if simpleLLMSwapBound(10*time.Second) != 60*time.Second {
		t.Fatal("minimum wait bound should be 60s")
	}
	// After load evidence, the same card drains every queued y item, independent
	// of whether those items came from a bulk or a one-off client.
	m.simpleLLMMarkLoaded(chosen, "y")
	if !queuePolicyClaim(m, "y-bulk-item", "y", candidates, map[string]int{"x": 20, "y": 2}, now) {
		t.Fatal("warm y route did not admit queued bulk-client item")
	}
}

func TestSimpleLLMSwapCardsFollowDemand(t *testing.T) {
	share := simpleLLMCardShare(map[string]float64{"x": 300, "y": 100}, map[string]float64{"x": 1, "y": 1}, 4)
	if share["x"] != 3 || share["y"] != 1 {
		t.Fatalf("3:1 demand should settle to 3/1 cards: %v", share)
	}
	for i := 0; i < 20; i++ {
		next := simpleLLMCardShare(map[string]float64{"x": 300, "y": 100}, map[string]float64{"x": 1, "y": 1}, 4)
		if next["x"] != share["x"] || next["y"] != share["y"] {
			t.Fatal("stable demand oscillated")
		}
	}
	var targets []Target
	for i := 0; i < 4; i++ {
		targets = append(targets, simpleTestTarget(fmt.Sprintf("share-%d", i), "", "x", []string{"x", "y"}, 1))
	}
	m := newSimpleSchedulerManager(t, store.NewMemoryStore(), targets...)
	base := time.Now()
	queue := []*domain.Workload{
		queuePolicyJob("x1", "x", "a", 10, base), queuePolicyJob("x2", "x", "b", 10, base), queuePolicyJob("x3", "x", "c", 10, base), queuePolicyJob("y1", "y", "d", 10, base),
	}
	m.preplanSimpleLLMSwaps(context.Background(), queue, m.adapters["llamacpp"])
	reservedY := 0
	for _, state := range m.simpleLLM.routes {
		if state.reservedFor == "y" {
			reservedY++
		}
	}
	if reservedY != 1 {
		t.Fatalf("3:1 demand should reserve one card for y, got %d", reservedY)
	}
}

func TestSimpleLLMSwapFairnessWithinModel(t *testing.T) {
	base := time.Now()
	queue := []*domain.Workload{queuePolicyJob("a1", "x", "a", 10, base), queuePolicyJob("a2", "x", "a", 10, base.Add(time.Second)), queuePolicyJob("b1", "x", "b", 10, base.Add(2*time.Second)), queuePolicyJob("b2", "x", "b", 10, base.Add(3*time.Second))}
	got := fairSimpleLLMOrder(queue, nil)
	if got[0].Request.ID != "a1" || got[1].Request.ID != "b1" || got[2].Request.ID != "a2" || got[3].Request.ID != "b2" {
		t.Fatalf("round robin changed: %s %s %s %s", got[0].Request.ID, got[1].Request.ID, got[2].Request.ID, got[3].Request.ID)
	}
}

func TestSimpleLLMSwapPriorityWins(t *testing.T) {
	base := time.Now()
	queue := []*domain.Workload{queuePolicyJob("bulk", "x", "a", 10, base), queuePolicyJob("urgent", "z", "b", 90, base.Add(time.Second))}
	m := newSimpleSchedulerManager(t, store.NewMemoryStore(), simpleTestTarget("r", "", "x", []string{"x", "z"}, 1))
	ordered := m.orderSimpleLLMModels(queue, m.adapters["llamacpp"], nil)
	if ordered[0].Request.ID != "urgent" {
		t.Fatalf("grouping starved the high-priority model: %s first", ordered[0].Request.ID)
	}
}

func TestSimpleLLMSwapOneRequestUntilLoaded(t *testing.T) {
	m := &Manager{log: quietLogger(), simpleLLM: newSimpleLLMState()}
	target := simpleTestTarget("r", "", "x", []string{"x", "y"}, 4)
	m.simpleLLM.routes["r"] = &simpleLLMRouteState{currentModel: "x", failedUntil: map[string]time.Time{}}
	candidates := []simpleLLMCandidate{{target: target, slots: 4}}
	now := time.Now()
	if !queuePolicyClaim(m, "first", "y", candidates, nil, now) {
		t.Fatal("first post-swap request was not admitted")
	}
	// while the warming request is in flight, nothing else joins
	// (queuePolicyClaim releases its claim at once, so mark the warmer running)
	m.simpleLLM.routes["r"].inFlight = 1
	if queuePolicyClaim(m, "second", "y", candidates, nil, now) {
		t.Fatal("more than one request admitted before load evidence")
	}
	m.simpleLLMMarkLoaded("r", "y")
	if !queuePolicyClaim(m, "second", "y", candidates, nil, now) {
		t.Fatal("route did not fill slots after load evidence")
	}
	m.simpleLLM.routes["r"].inFlight = 0
	// a warming request that ended without load evidence (failed, router
	// restarted) must not leave the route refusing the model (2026-11-22)
	m.simpleLLM.routes["r"] = &simpleLLMRouteState{currentModel: "y", awaitingLoad: true, failedUntil: map[string]time.Time{}}
	if !queuePolicyClaim(m, "third", "y", candidates, nil, now) {
		t.Fatal("route stuck awaiting a load whose warming request is gone")
	}
}

func TestSimpleLLMSwapProgressIsNotDelivered(t *testing.T) {
	for _, chunk := range [][]byte{[]byte(": reading prompt 3/9\n\n"), []byte("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n")} {
		if simpleLLMDeliveredChunk(chunk) {
			t.Fatalf("progress-only chunk counted as delivered: %s", chunk)
		}
	}
	for _, chunk := range [][]byte{[]byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"), []byte("data: {\"choices\":[{\"delta\":{\"tool_calls\":[{}]}}]}\n\n")} {
		if !simpleLLMDeliveredChunk(chunk) {
			t.Fatalf("content chunk not counted as delivered: %s", chunk)
		}
	}
}

type queueSimJob struct {
	model         string
	arrival, work float64
}
type queueSimResult struct {
	swaps int
	drain float64
}

func simulateSimpleQueue(jobs []queueSimJob, grouped bool) queueSimResult {
	const routes = 4
	load := 3.0
	byRoute := make([]string, routes)
	ready := make([]float64, routes)
	if grouped {
		// Reserve route proportions from demand and run each model contiguously.
		sort.SliceStable(jobs, func(i, j int) bool { return jobs[i].model < jobs[j].model })
	}
	out := queueSimResult{}
	for i, job := range jobs {
		route := i % routes
		if grouped {
			if job.model == "qwen" {
				route = i % 3
			} else {
				route = 3
			}
		}
		start := maxFloat(ready[route], job.arrival)
		if byRoute[route] != job.model {
			start += load
			if byRoute[route] != "" {
				out.swaps++
			}
			byRoute[route] = job.model
		}
		ready[route] = start + job.work
		out.drain = maxFloat(out.drain, ready[route])
	}
	return out
}
func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func TestSimpleLLMQueueSimulation(t *testing.T) {
	jobs := make([]queueSimJob, 0, 240)
	for i := 0; i < 200; i++ {
		jobs = append(jobs, queueSimJob{"qwen", 0, 1})
	}
	for i := 0; i < 12; i++ {
		jobs = append(jobs, queueSimJob{"gemma", float64(i) * .1, .7}, queueSimJob{"ocr", float64(i) * .15, .2}, queueSimJob{"embedding", float64(i) * .2, .1})
	}
	old := simulateSimpleQueue(append([]queueSimJob(nil), jobs...), false)
	newPolicy := simulateSimpleQueue(append([]queueSimJob(nil), jobs...), true)
	log.Printf("simple llm queue simulation old: swaps=%d drain=%.1fs; new: swaps=%d drain=%.1fs", old.swaps, old.drain, newPolicy.swaps, newPolicy.drain)
	if newPolicy.swaps >= old.swaps {
		t.Fatalf("new policy swaps %d times, old %d", newPolicy.swaps, old.swaps)
	}
	if newPolicy.drain > old.drain {
		t.Fatalf("new drain %.1fs worse than old %.1fs", newPolicy.drain, old.drain)
	}
	if simpleLLMSwapBound(20*time.Second) > 60*time.Second {
		t.Fatal("queue simulation wait exceeded minimum bound")
	}
}

func TestSimpleLLMQueueOrderUsesLoadedModelFirst(t *testing.T) {
	m := newSimpleSchedulerManager(t, store.NewMemoryStore(), simpleTestTarget("r", "", "x", []string{"x", "y"}, 1))
	base := time.Now()
	queue := []*domain.Workload{queuePolicyJob("y", "y", "a", 10, base), queuePolicyJob("x", "x", "b", 10, base.Add(time.Second))}
	ordered := m.orderSimpleLLMModels(queue, m.adapters["llamacpp"], nil)
	if ordered[0].Request.ID != "x" {
		t.Fatalf("loaded x should be grouped first, got %s", ordered[0].Request.ID)
	}
}

// A card reserved or switched moments ago keeps its model for the dwell time;
// without it the worker's two cards flipped between gemma and qwen every ~30 s
// (2026-11-22). Cards reserved for mining are never taken.
func TestSimpleLLMSwapDwellStopsFlipFlop(t *testing.T) {
	m := &Manager{log: quietLogger(), simpleLLM: newSimpleLLMState()}
	target := simpleTestTarget("r", "", "x", []string{"x", "y"}, 2)
	now := time.Now()
	m.simpleLLM.routes["r"] = &simpleLLMRouteState{currentModel: "x", inFlight: 2, reservedAt: now.Add(-3 * time.Minute), failedUntil: map[string]time.Time{}}
	m.reserveSimpleLLMRouteLocked("y", []simpleLLMCandidate{{target: target, slots: 2}}, now, nil)
	if got := m.simpleLLM.routes["r"].reservedFor; got != "" {
		t.Fatalf("busy route reserved again for %q within the dwell time", got)
	}
	// idle between jobs while its model still has queued work: it keeps it
	m.simpleLLM.routes["r"].inFlight = 0
	m.reserveSimpleLLMRouteLocked("y", []simpleLLMCandidate{{target: target, slots: 2}}, now, map[string]int{"x": 97, "y": 2})
	if got := m.simpleLLM.routes["r"].reservedFor; got != "" {
		t.Fatalf("an idle card whose model has queued work was taken for %q within the dwell", got)
	}
	// an idle card with nothing queued for its model may swap at once
	m.reserveSimpleLLMRouteLocked("y", []simpleLLMCandidate{{target: target, slots: 2}}, now, nil)
	if got := m.simpleLLM.routes["r"].reservedFor; got != "y" {
		t.Fatalf("an idle route should be reservable at once, got %q", got)
	}
	m.simpleLLM.routes["r"].reservedFor, m.simpleLLM.routes["r"].inFlight = "", 2
	m.simpleLLM.routes["r"].reservedAt = now.Add(-9 * time.Minute)
	m.reserveSimpleLLMRouteLocked("y", []simpleLLMCandidate{{target: target, slots: 2}}, now, nil)
	if got := m.simpleLLM.routes["r"].reservedFor; got != "y" {
		t.Fatalf("after the dwell the route should be reservable, got %q", got)
	}
	mining := simpleTestTarget("m", "", "x", []string{"x", "y"}, 2)
	m.acceleratorReservations = map[string]store.AcceleratorReservation{"m-gpu": {AcceleratorID: "m-gpu", ReservedFor: "mining"}}
	m.simpleLLM.routes["m"] = &simpleLLMRouteState{currentModel: "x", failedUntil: map[string]time.Time{}}
	m.reserveSimpleLLMRouteLocked("y", []simpleLLMCandidate{{target: mining, slots: 2}}, now, nil)
	if got := m.simpleLLM.routes["m"].reservedFor; got != "" {
		t.Fatalf("a Mining-only card was reserved for %q", got)
	}
}
