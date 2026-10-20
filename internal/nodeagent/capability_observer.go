package nodeagent

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
	"vram-governor/internal/capability"
	"vram-governor/internal/wsproto"
)

type capabilityObserverKey struct{}
type capabilityAttempt struct {
	observation   capability.LoadObservation
	runtime       capabilityRuntime
	sawLoading    bool
	requestFailed bool
}
type capabilityObserver struct {
	loopOnce    sync.Once
	mu          sync.Mutex
	node        string
	active      map[string]*capabilityAttempt
	states      map[string]string
	stateAt     map[string]time.Time
	revisions   map[string]uint64
	runtimes    map[string]capabilityRuntime
	telemetry   []wsproto.AcceleratorTelemetry
	telemetryAt time.Time
	completed   []capability.LoadObservation
	ready       chan struct{}
	journal     func(context.Context, string, time.Time, time.Time) (string, error)
}

func newCapabilityObserver(node string) *capabilityObserver {
	return &capabilityObserver{node: node, active: map[string]*capabilityAttempt{}, states: map[string]string{}, stateAt: map[string]time.Time{}, revisions: map[string]uint64{}, runtimes: map[string]capabilityRuntime{}, ready: make(chan struct{}, 1), journal: capabilityJournal}
}
func capabilityAttemptKey(s LlamaCPPServerConfig, model string) string { return s.ID + "\x00" + model }
func (o *capabilityObserver) start(s LlamaCPPServerConfig, model string, observed bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.beginLocked(s, model, observed)
}
func (o *capabilityObserver) beginLocked(s LlamaCPPServerConfig, model string, observed bool) {
	key := capabilityAttemptKey(s, model)
	if o.active[key] != nil {
		return
	}
	now := time.Now().UTC()
	r, ok := o.runtimes[key]
	if !ok {
		r = capabilityRuntime{unit: s.JournalUnit, values: capabilityArgs(s.RuntimeArgs), mapping: map[string]string{}, reason: []string{"router metadata unavailable before load"}}
		for name, index := range s.DeviceAcceleratorIndexes {
			r.mapping[name] = fmt.Sprintf("%s-gpu%d", o.node, index)
		}
	}
	values := map[string]string{}
	for k, v := range r.values {
		values[k] = v
	}
	r.values = values
	preset := s.PresetFile
	if preset == "" {
		preset = values["models-preset"]
	}
	if preset != "" {
		if selected, err := capabilityPreset(preset, model); err == nil {
			for k, v := range selected {
				values[k] = v
			}
		} else {
			r.reason = append(append([]string(nil), r.reason...), "preset read before load: "+err.Error())
		}
	}
	r.mapping = capabilityBindDevices(o.node, s, values, r.mapping, r.descriptions, o.telemetry)
	build := values["build-id"]
	if values["build-commit"] != "" || values["build-number"] != "" {
		build = values["build-commit"] + ":" + values["build-number"]
	}
	target := s.ID
	if !strings.HasPrefix(target, o.node+"-") {
		target = o.node + "-" + target
	}
	a := &capabilityAttempt{runtime: r, observation: capability.LoadObservation{NodeID: o.node, TargetID: target, Model: model, Source: "runtime", Config: capabilityConfig(r.values), BuildID: build, DeviceAccelerators: r.mapping, TelemetryAt: o.telemetryAt, StartedAt: now, FreeMiB: map[string]float64{}, Tier: "unknown", Incomplete: append([]string(nil), r.reason...)}}
	for _, index := range append([]int{s.AcceleratorIndex}, s.CompanionAcceleratorIndexes...) {
		id := fmt.Sprintf("%s-gpu%d", o.node, index)
		a.observation.Cards = append(a.observation.Cards, id)
		for _, gpu := range o.telemetry {
			if gpu.Index == index {
				a.observation.FreeMiB[id] = float64(gpu.VRAMFreeMB)
			}
		}
		if _, ok := a.observation.FreeMiB[id]; !ok {
			a.observation.Incomplete = append(a.observation.Incomplete, "free memory unavailable: "+id)
		}
	}
	if now.Sub(o.telemetryAt) > 5*time.Second {
		a.observation.Incomplete = append(a.observation.Incomplete, "pre-load telemetry stale or unavailable")
	}
	path := r.values["model"]
	if path == "" {
		path = s.ModelPaths[model]
	}
	if path == "" {
		path = capabilityModelsDirPath(r.values["models-dir"], model)
	}
	file, err := capabilityFile(path)
	if err != nil {
		a.observation.Incomplete = append(a.observation.Incomplete, "GGUF identity: "+err.Error())
	} else {
		a.observation.Identity.GGUF = file
		if !observed {
			fraction, err := capabilityCacheFraction(file.Path)
			if err != nil {
				a.observation.Incomplete = append(a.observation.Incomplete, err.Error())
			} else {
				a.observation.CacheFraction = &fraction
				a.observation.Tier = "disk"
				if fraction >= .95 {
					a.observation.Tier = "ram"
				}
			}
		}
	}
	if observed {
		a.observation.Incomplete = append(a.observation.Incomplete, "load already started: pre-load page cache unavailable")
	}
	if path := r.values["mmproj"]; path != "" {
		f, err := capabilityFile(path)
		if err != nil {
			a.observation.Incomplete = append(a.observation.Incomplete, "mmproj identity: "+err.Error())
		} else {
			a.observation.Identity.MMProj = &f
		}
	}
	if a.observation.Config.Context <= 0 || a.observation.Config.Slots <= 0 {
		a.observation.Incomplete = append(a.observation.Incomplete, "requested context or slots unknown")
	}
	for otherKey, other := range o.active {
		if strings.HasPrefix(otherKey, s.ID+"\x00") {
			a.observation.MemoryIncomplete = true
			other.observation.MemoryIncomplete = true
			a.observation.Incomplete = append(a.observation.Incomplete, "overlapping router loads: buffer attribution ambiguous")
			other.observation.Incomplete = append(other.observation.Incomplete, "overlapping router loads: buffer attribution ambiguous")
		}
	}
	o.active[key] = a
	o.states[key] = "loading"
	o.stateAt[key] = now
	o.revisions[key]++
}
func (o *capabilityObserver) finish(ctx context.Context, s LlamaCPPServerConfig, model, outcome, message string) {
	o.mu.Lock()
	a := o.completeLocked(s, model, outcome, message)
	o.mu.Unlock()
	if a != nil {
		o.emit(ctx, a)
	}
}
func (o *capabilityObserver) completeLocked(s LlamaCPPServerConfig, model, outcome, message string) *capabilityAttempt {
	key := capabilityAttemptKey(s, model)
	a := o.active[key]
	if a == nil {
		return nil
	}
	delete(o.active, key)
	end := time.Now().UTC()
	o.states[key] = outcome
	o.stateAt[key] = end
	o.revisions[key]++
	a.observation.FinishedAt = end
	a.observation.WallSeconds = end.Sub(a.observation.StartedAt).Seconds()
	a.observation.Outcome = outcome
	if message == "" && outcome == "failed" {
		message = a.observation.Error
	}
	a.observation.Error = message
	return a
}
func (o *capabilityObserver) emit(ctx context.Context, a *capabilityAttempt) {
	end := a.observation.FinishedAt
	outcome := a.observation.Outcome
	journalCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	log, err := o.journal(journalCtx, a.runtime.unit, a.observation.StartedAt, end)
	if err != nil {
		a.observation.MemoryIncomplete = true
		a.observation.Incomplete = append(a.observation.Incomplete, err.Error())
	}
	buffers, oom, reasons := parseCapabilityJournal(log, a.runtime.mapping)
	a.observation.Buffers = buffers
	a.observation.OOM = oom
	if outcome == "failed" && a.observation.Error == "" {
		for _, line := range strings.Split(log, "\n") {
			s := strings.ToLower(line)
			if strings.Contains(s, "error") || strings.Contains(s, "failed") || capabilityOOMRE.MatchString(line) {
				a.observation.Error = boundedLogText(line, 4096)
			}
		}
	}
	a.observation.Incomplete = append(a.observation.Incomplete, reasons...)
	for _, id := range a.observation.Cards {
		if b, ok := buffers[id]; !ok || b.Model <= 0 {
			a.observation.MemoryIncomplete = true
			a.observation.Incomplete = append(a.observation.Incomplete, "missing device buffers: "+id)
		}
	}
	o.mu.Lock()
	o.completed = append(o.completed, a.observation)
	o.mu.Unlock()
	o.wake()
}
func (o *capabilityObserver) transition(ctx context.Context, s LlamaCPPServerConfig, model, state, message string) {
	o.transitionVersion(ctx, s, model, state, message, time.Now(), nil)
}
func (o *capabilityObserver) transitionAt(ctx context.Context, s LlamaCPPServerConfig, model, state, message string, at time.Time) {
	o.transitionVersion(ctx, s, model, state, message, at, nil)
}
func (o *capabilityObserver) transitionVersion(ctx context.Context, s LlamaCPPServerConfig, model, state, message string, at time.Time, expected *uint64) {
	key := capabilityAttemptKey(s, model)
	o.mu.Lock()
	if (expected != nil && o.revisions[key] != *expected) || at.Before(o.stateAt[key]) {
		o.mu.Unlock()
		return
	}
	old, seen := o.states[key]
	pending := o.active[key]
	var completed *capabilityAttempt
	switch state {
	case "loading":
		o.beginLocked(s, model, true)
		o.active[key].sawLoading = true
	case "loaded", "failed":
		if pending != nil || (seen && old != state) {
			o.beginLocked(s, model, true)
			completed = o.completeLocked(s, model, state, message)
		}
	case "unloaded":
		if pending != nil && (pending.sawLoading || pending.requestFailed) {
			completed = o.completeLocked(s, model, "failed", message)
		}
	}
	if completed == nil {
		o.states[key] = state
		o.stateAt[key] = at
		o.revisions[key]++
	}
	o.mu.Unlock()
	if completed != nil {
		o.emit(ctx, completed)
	}
}
func (o *capabilityObserver) poll(ctx context.Context, cfg *Config) {
	for _, s := range cfg.LlamaCPP.Servers {
		if !s.RouterManaged {
			continue
		}
		o.mu.Lock()
		versions := map[string]uint64{}
		for k, v := range o.revisions {
			versions[k] = v
		}
		o.mu.Unlock()
		sampledAt := time.Now()
		body, err := getJSON(ctx, strings.TrimRight(s.Endpoint, "/")+"/v1/models")
		if err != nil {
			continue
		}
		var envelope struct {
			Data []struct {
				ID     string          `json:"id"`
				Status json.RawMessage `json:"status"`
				Error  json.RawMessage `json:"error"`
			} `json:"data"`
		}
		if json.Unmarshal(body, &envelope) != nil {
			continue
		}
		for _, row := range envelope.Data {
			state, ok := capabilityStatusValue(row.Status)
			if !ok {
				continue
			}
			var status struct {
				Failed bool            `json:"failed"`
				Error  json.RawMessage `json:"error"`
			}
			_ = json.Unmarshal(row.Status, &status)
			if status.Failed {
				state = "failed"
			}
			message := capabilityErrorText(row.Error)
			if len(status.Error) > 0 {
				message = capabilityErrorText(status.Error)
			}
			key := capabilityAttemptKey(s, row.ID)
			o.mu.Lock()
			_, known := o.runtimes[key]
			previous := o.states[key]
			telemetry := append([]wsproto.AcceleratorTelemetry(nil), o.telemetry...)
			o.mu.Unlock()
			if !known || (state == "loading" && previous != "loading") {
				r := capabilityRuntimeFor(ctx, o.node, s, row.ID, telemetry)
				o.mu.Lock()
				o.runtimes[key] = r
				o.mu.Unlock()
			}
			version := versions[key]
			o.transitionVersion(ctx, s, row.ID, state, message, sampledAt, &version)
		}
	}
}
func (o *capabilityObserver) loop(ctx context.Context, cfg *Config) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		o.poll(pollCtx, cfg)
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func capabilityStatusValue(raw json.RawMessage) (string, bool) {
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return s, s != ""
	}
	var obj struct {
		Value string `json:"value"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		return obj.Value, obj.Value != ""
	}
	return "", false
}

func (o *capabilityObserver) wake() {
	select {
	case o.ready <- struct{}{}:
	default:
	}
}
func (o *capabilityObserver) next() (capability.LoadObservation, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.completed) == 0 {
		return capability.LoadObservation{}, false
	}
	return o.completed[0], true
}
func (o *capabilityObserver) sent() {
	o.mu.Lock()
	if len(o.completed) > 0 {
		o.completed[0] = capability.LoadObservation{}
		o.completed = o.completed[1:]
	}
	more := len(o.completed) > 0
	o.mu.Unlock()
	if more {
		o.wake()
	}
}

func capabilityErrorText(raw json.RawMessage) string {
	var text string
	if json.Unmarshal(raw, &text) == nil {
		return text
	}
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	return string(raw)
}

func (o *capabilityObserver) finishAsync(s LlamaCPPServerConfig, model, outcome, message string) {
	o.mu.Lock()
	a := o.completeLocked(s, model, outcome, message)
	o.mu.Unlock()
	if a != nil {
		go o.emit(context.Background(), a)
	}
}

func (o *capabilityObserver) requestError(s LlamaCPPServerConfig, model, message string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	key := capabilityAttemptKey(s, model)
	if a := o.active[key]; a != nil {
		a.requestFailed = true
		a.observation.Incomplete = append(a.observation.Incomplete, "load request outcome uncertain: "+message)
		a.observation.Error = message
		o.stateAt[key] = time.Now()
		o.revisions[key]++
	}
}

func (o *capabilityObserver) startLoop(ctx context.Context, cfg *Config) {
	o.loopOnce.Do(func() { go o.loop(ctx, cfg) })
}
