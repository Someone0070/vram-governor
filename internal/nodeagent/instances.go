package nodeagent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/capability"
	"vram-governor/internal/domain"
	"vram-governor/internal/wsproto"
)

type instanceEntry struct {
	domain.InstanceReport
	Argv             []string                    `json:"argv"`
	BootID           string                      `json:"boot_id"`
	Attempt          capability.LoadObservation  `json:"attempt"`
	Observation      *capability.LoadObservation `json:"observation,omitempty"`
	ObservationAcked bool                        `json:"observation_acked,omitempty"`
}
type instanceLedger struct {
	Version  int                       `json:"version"`
	Checksum string                    `json:"checksum"`
	Entries  map[string]*instanceEntry `json:"entries"`
}
type instanceManager struct {
	resolveMu        sync.Mutex
	resolved         map[string]domain.ResolvedInstance
	mu               sync.Mutex
	cfg              *Config
	observer         *capabilityObserver
	entries          map[string]*instanceEntry
	gateway          *http.Server
	gatewayTransport *http.Transport
	changed          chan struct{}
	initError        error
	once             sync.Once
	// Tests replace process creation while preserving production argv.
	command func(string, ...string) *exec.Cmd
}

func (p *commandProcessor) instanceManager() *instanceManager {
	p.instancesOnce.Do(func() {
		p.capabilityOnce.Do(func() { p.capability = newCapabilityObserver(p.cfg.NodeID) })
		p.instances = newInstanceManager(p.cfg, p.capability)
	})
	return p.instances
}
func newInstanceManager(cfg *Config, o *capabilityObserver) *instanceManager {
	m := &instanceManager{cfg: cfg, observer: o, entries: map[string]*instanceEntry{}, changed: make(chan struct{}, 1), command: exec.Command}
	m.initError = m.load()
	if m.initError == nil {
		m.initError = m.startGateway()
	}
	return m
}
func (m *instanceManager) path() string {
	if m.cfg.InstanceStatePath != "" {
		return m.cfg.InstanceStatePath
	}
	return "/var/lib/vram-governor/instances.json"
}
func (m *instanceManager) logPath(id string) string {
	return filepath.Join(filepath.Dir(m.path()), "instances", id+".log")
}
func instanceBootID() string {
	b, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(b))
}
func (m *instanceManager) wake() {
	select {
	case m.changed <- struct{}{}:
	default:
	}
}
func (m *instanceManager) saveLocked() error {
	for _, e := range m.entries {
		e.Revision++
	}
	b, err := json.Marshal(m.entries)
	if err != nil {
		return err
	}
	h := sha256.Sum256(b)
	body, err := json.Marshal(instanceLedger{Version: 1, Checksum: hex.EncodeToString(h[:]), Entries: m.entries})
	if err != nil {
		return err
	}
	dir := filepath.Dir(m.path())
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".instances-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(body)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, m.path()); err != nil {
		return err
	}
	return syncCommandStateDir(dir)
}
func (m *instanceManager) load() error {
	b, err := os.ReadFile(m.path())
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	var ledger instanceLedger
	if err = json.Unmarshal(b, &ledger); err != nil {
		return err
	}
	// Verify the original entries, including unknown fields from older agents.
	var raw struct {
		Entries json.RawMessage `json:"entries"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	data, err := json.Marshal(raw.Entries)
	if err != nil {
		return err
	}
	h := sha256.Sum256(data)
	if ledger.Version != 1 || ledger.Checksum != hex.EncodeToString(h[:]) || ledger.Entries == nil {
		return fmt.Errorf("instance ledger checksum mismatch")
	}
	for id, e := range ledger.Entries {
		if e == nil || id != e.Spec.InstanceID(e.Generation) || e.Spec.NodeID != m.cfg.NodeID || e.Spec.Validate(true) != nil || len(e.Argv) == 0 {
			return fmt.Errorf("invalid instance ledger entry")
		}
	}
	m.entries = ledger.Entries
	for _, e := range m.entries {
		e.Endpoint = m.instanceEndpoint(e.ID)
		if e.State == "stopped" || e.State == "failed" {
			continue
		}
		if e.PID == 0 && e.BootID == instanceBootID() {
			e.PID, e.StartTime = findInstanceProcess(e.Argv)
		}
		if !m.live(e) {
			e.State = "stopped"
			e.LastError = "instance process was not live at agent restart"
			m.observeLocked(e, "failed", e.LastError)
		} else if e.State == "stopping" {
			if err := m.killLocked(e); err != nil {
				e.LastError = err.Error()
			}
		} else {
			e.State = "starting"
		}
	}
	return m.saveLocked()
}
func (m *instanceManager) live(e *instanceEntry) bool {
	if e.PID <= 0 || e.StartTime == 0 || e.BootID != instanceBootID() {
		return false
	}
	start, err := instanceProcessIdentity(e.PID, e.Argv)
	return err == nil && start == e.StartTime
}
func (m *instanceManager) loop(ctx context.Context) {
	m.once.Do(func() {
		go func() {
			ticker := time.NewTicker(200 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					m.closeGateway()
					return
				case <-ticker.C:
					m.poll(ctx)
				}
			}
		}()
	})
}
func (m *instanceManager) poll(ctx context.Context) {
	m.mu.Lock()
	pending := []string{}
	changed := false
	for id, e := range m.entries {
		if e.State == "starting" || e.State == "ready" || e.State == "stopping" {
			if !m.live(e) {
				if e.State == "stopping" {
					e.State = "stopped"
				} else {
					e.State = "failed"
					e.LastError = "instance process exited: " + instanceLogTail(m.logPath(id), 4096)
				}
				m.observeLocked(e, "failed", e.LastError)
				changed = true
			} else if e.State == "starting" {
				pending = append(pending, id)
			}
		}
	}
	if changed {
		if err := m.saveLocked(); err != nil {
			m.initError = err
		}
		m.wake()
	}
	m.mu.Unlock()
	for _, id := range pending {
		m.mu.Lock()
		e := m.entries[id]
		port, model := e.Port, e.Spec.ModelID
		m.mu.Unlock()
		healthCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		ready := instanceHealthy(healthCtx, port, model)
		cancel()
		m.mu.Lock()
		e = m.entries[id]
		if e.State == "starting" && m.live(e) {
			if ready {
				e.State = "ready"
				m.observeLocked(e, "loaded", "")
				changed = true
			} else if time.Since(e.Attempt.StartedAt) > 10*time.Minute {
				_ = m.killLocked(e)
				e.State = "failed"
				e.LastError = "instance readiness timed out: " + instanceLogTail(m.logPath(id), 4096)
				m.observeLocked(e, "failed", e.LastError)
				changed = true
			}
			if changed {
				if err := m.saveLocked(); err != nil {
					m.initError = err
				}
				m.wake()
			}
		}
		m.mu.Unlock()
	}
}
func instanceHealthy(ctx context.Context, port int, model string) bool {
	endpoint := "http://127.0.0.1:" + strconv.Itoa(port)
	body, err := getJSON(ctx, endpoint+"/health")
	if err != nil {
		return false
	}
	var health struct {
		Status string `json:"status"`
	}
	if json.Unmarshal(body, &health) != nil || health.Status != "ok" {
		return false
	}
	body, err = getJSON(ctx, endpoint+"/v1/models")
	if err != nil {
		return false
	}
	models, _, _, _, err := llamaModels(body)
	return err == nil && hasString(models, model)
}
func instanceLogTail(path string, n int) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	stat, err := f.Stat()
	if err != nil {
		return ""
	}
	offset := stat.Size() - int64(n)
	if offset < 0 {
		offset = 0
	}
	_, _ = f.Seek(offset, io.SeekStart)
	b, _ := io.ReadAll(io.LimitReader(f, int64(n)))
	return boundedLogText(string(b), n)
}
func (m *instanceManager) observeLocked(e *instanceEntry, outcome, message string) {
	if e.Observation != nil {
		return
	}
	o := e.Attempt
	o.Outcome = outcome
	o.Error = message
	o.FinishedAt = time.Now().UTC()
	o.WallSeconds = o.FinishedAt.Sub(o.StartedAt).Seconds()
	// Buffer lines share the journal parser; instance logs have exact process attribution.
	log := instanceLogTail(m.logPath(e.ID), 16<<20)
	o.Buffers, o.OOM, o.Incomplete = parseCapabilityJournal(log, o.DeviceAccelerators)
	o.MemoryIncomplete = false
	e.MemoryMiB = map[string]float64{}
	for _, id := range o.Cards {
		b, ok := o.Buffers[id]
		if !ok || b.Model <= 0 {
			o.MemoryIncomplete = true
		}
		e.MemoryMiB[id] = b.Total()
	}
	e.Observation = &o
	if m.observer != nil {
		m.observer.mu.Lock()
		m.observer.completed = append(m.observer.completed, o)
		m.observer.mu.Unlock()
		m.observer.wake()
	}
}
func instancePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	p := l.Addr().(*net.TCPAddr).Port
	err = l.Close()
	return p, err
}
func instanceArgs(s domain.InstanceSpec, port int) []string {
	c := s.CapabilityConfig()
	args := []string{"--model", s.ModelPath, "--alias", s.ModelID, "--host", "127.0.0.1", "--port", strconv.Itoa(port), "--ctx-size", strconv.Itoa(s.Context), "--parallel", strconv.Itoa(s.Slots), "--device", strings.Join(s.Devices, ","), "--tensor-split", c.TensorSplit, "--n-gpu-layers", "999", "--fit", "off", "--no-webui", "--cache-type-k", s.CacheTypeK, "--cache-type-v", s.CacheTypeV, "--flash-attn", s.FlashAttention, "--spec-type", c.Flags["spec-type"], "-lv", "4", "--metrics"}
	keys := []string{}
	for k := range s.ExtraArgs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := s.ExtraArgs[k]
		if k == "swa-full" || k == "kv-unified" {
			if v == "true" {
				args = append(args, "--"+k)
			} else {
				args = append(args, "--no-"+k)
			}
			continue
		}
		args = append(args, "--"+k, v)
	}
	keys = nil
	for k := range s.DraftFlags {
		if k != "spec-type" {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		args = append(args, "--"+k, s.DraftFlags[k])
	}
	return args
}
func (m *instanceManager) binaryEnvironment() (string, []string) {
	binary := m.cfg.LlamaServerPath
	env := os.Environ()
	for _, s := range m.cfg.LlamaCPP.Servers {
		_, _, exe := capabilityProcess(s)
		if exe == "" {
			continue
		}
		if _, err := os.Stat(binary); binary == "" || err != nil {
			binary, _ = os.Readlink(exe)
		}
		raw, _ := os.ReadFile(filepath.Join(filepath.Dir(exe), "environ"))
		for _, v := range strings.Split(string(raw), "\x00") {
			if strings.HasPrefix(v, "LD_LIBRARY_PATH=") {
				env = append(env, v)
			}
		}
		break
	}
	if m.cfg.InstanceLibraryPath != "" {
		env = append(env, "LD_LIBRARY_PATH="+m.cfg.InstanceLibraryPath)
	}
	return binary, env
}
func (m *instanceManager) resolve(ctx context.Context, s domain.InstanceSpec) (domain.ResolvedInstance, error) {
	out := domain.ResolvedInstance{}
	if err := s.Validate(false); err != nil {
		return out, err
	}
	if s.NodeID != m.cfg.NodeID {
		return out, fmt.Errorf("instance belongs to another node")
	}
	telemetry := []wsproto.AcceleratorTelemetry{}
	if m.observer != nil {
		m.observer.mu.Lock()
		telemetry = append(telemetry, m.observer.telemetry...)
		m.observer.mu.Unlock()
	}
	if len(telemetry) == 0 {
		return out, fmt.Errorf("fresh accelerator telemetry required")
	}
	mapping := map[string]string{}
	values := map[string]string{}
	for _, server := range m.cfg.LlamaCPP.Servers {
		r := capabilityRuntimeFor(ctx, m.cfg.NodeID, server, s.ModelID, telemetry)
		for name, index := range server.DeviceAcceleratorIndexes {
			mapping[fmt.Sprintf("%s-gpu%d", s.NodeID, index)] = name
		}
		for name, id := range r.mapping {
			mapping[id] = name
		}
		if r.values["model"] == "" {
			r.values["model"] = capabilityModelsDirPath(r.values["models-dir"], s.ModelID)
		}
		if values["model"] == "" && r.values["model"] != "" {
			values = r.values
		}
	}
	path := values["model"]
	if path == "" {
		for _, server := range m.cfg.LlamaCPP.Servers {
			v := capabilityArgs(server.RuntimeArgs)
			path = capabilityModelsDirPath(v["models-dir"], s.ModelID)
			if path != "" {
				break
			}
		}
	}
	if local := configuredDiskModelPath(m.cfg, s.ModelID); local != "" {
		path = local
	}
	if path == "" {
		return out, fmt.Errorf("model is not available in configured router model directories")
	}
	path, err := filepath.EvalSymlinks(path)
	if err != nil {
		return out, fmt.Errorf("resolve model path %q: %w", path, err)
	}
	if s.ModelPath != "" {
		requested, e := filepath.EvalSymlinks(s.ModelPath)
		if e != nil || requested != path {
			return out, fmt.Errorf("model_path is not the configured model")
		}
	}
	s.ModelPath = path
	free := map[string]float64{}
	devices := make([]string, len(s.Cards))
	split := make([]float64, len(s.Cards))
	for i, id := range s.Cards {
		devices[i] = mapping[id]
		if devices[i] == "" {
			return out, fmt.Errorf("llama device mapping unavailable for %s", id)
		}
		found := false
		for _, g := range telemetry {
			if id == fmt.Sprintf("%s-gpu%d", s.NodeID, g.Index) {
				free[id] = float64(g.VRAMFreeMB)
				found = true
			}
		}
		if !found {
			return out, fmt.Errorf("card %s is not present in telemetry", id)
		}
		split[i] = free[id]
		if split[i] <= 0 {
			split[i] = 1
		}
		if len(s.Devices) > 0 && s.Devices[i] != devices[i] {
			return out, fmt.Errorf("device does not match accelerator %s", id)
		}
	}
	s.Devices = devices
	if len(s.TensorSplit) == 0 {
		s.TensorSplit = split
	}
	if s.CacheTypeK == "" {
		s.CacheTypeK = values["cache-type-k"]
		if s.CacheTypeK == "" {
			s.CacheTypeK = "f16"
		}
	}
	if s.CacheTypeV == "" {
		s.CacheTypeV = values["cache-type-v"]
		if s.CacheTypeV == "" {
			s.CacheTypeV = "f16"
		}
	}
	if s.FlashAttention == "" {
		s.FlashAttention = values["flash-attn"]
		if s.FlashAttention == "" {
			s.FlashAttention = "on"
		}
	}
	switch s.FlashAttention {
	case "true", "1":
		s.FlashAttention = "on"
	case "false", "0":
		s.FlashAttention = "off"
	}
	if s.ExtraArgs == nil {
		s.ExtraArgs = map[string]string{}
	}
	if _, ok := s.ExtraArgs["kv-unified"]; !ok {
		s.ExtraArgs["kv-unified"] = "true"
	}
	if s.MaxRequestTokens == 0 {
		s.MaxRequestTokens = s.Context
		if s.ExtraArgs["kv-unified"] == "false" {
			s.MaxRequestTokens = s.Context / s.Slots
		}
	}
	if s.MTP {
		if s.DraftFlags == nil {
			s.DraftFlags = map[string]string{}
		}
		for _, k := range []string{"spec-type", "spec-draft-n-max", "spec-draft-n-min"} {
			if s.DraftFlags[k] == "" && values[k] != "" {
				s.DraftFlags[k] = values[k]
			}
		}
		s.DraftFlags["spec-type"] = "draft-mtp"
		if s.DraftFlags["spec-draft-n-max"] == "" {
			s.DraftFlags["spec-draft-n-max"] = "2"
			if f, e := os.Stat(path); e == nil && f.Size() < 6<<30 {
				s.DraftFlags["spec-draft-n-max"] = "3"
			}
		}
	}
	if err := s.Validate(true); err != nil {
		return out, err
	}
	file, err := capabilityFile(path)
	if err != nil {
		return out, err
	}
	out.Spec = s
	out.Identity = capability.Identity{GGUF: file}
	out.FreeMiB = free
	out.TrainedContext, _ = instanceTrainedContext(path)
	m.resolveMu.Lock()
	if len(m.resolved) >= 512 || m.resolved == nil {
		m.resolved = map[string]domain.ResolvedInstance{}
	}
	b, _ := json.Marshal(out)
	var cached domain.ResolvedInstance
	_ = json.Unmarshal(b, &cached)
	m.resolved[s.Hash()] = cached
	m.resolveMu.Unlock()
	return out, nil
}
func (m *instanceManager) routersFree(ctx context.Context, s domain.InstanceSpec) error {
	for _, server := range m.cfg.LlamaCPP.Servers {
		if !server.RouterManaged {
			continue
		}
		shared := false
		for _, index := range append([]int{server.AcceleratorIndex}, server.CompanionAcceleratorIndexes...) {
			if hasString(s.Cards, fmt.Sprintf("%s-gpu%d", s.NodeID, index)) {
				shared = true
			}
		}
		if !shared {
			continue
		}
		body, err := getJSON(ctx, strings.TrimRight(server.Endpoint, "/")+"/v1/models")
		if err != nil {
			return fmt.Errorf("cannot verify router %s is empty: %w", server.ID, err)
		}
		_, resident, _, _, err := llamaModels(body)
		if err != nil {
			return err
		}
		if len(resident) > 0 {
			return fmt.Errorf("router %s has loaded models on instance cards: %s", server.ID, strings.Join(resident, ","))
		}
		var envelope struct {
			Data []struct {
				Status json.RawMessage `json:"status"`
			} `json:"data"`
		}
		if json.Unmarshal(body, &envelope) != nil {
			return fmt.Errorf("invalid router status")
		}
		for _, row := range envelope.Data {
			if state, ok := capabilityStatusValue(row.Status); !ok || (state != "unloaded" && state != "failed") {
				return fmt.Errorf("router %s has indeterminate or loading models", server.ID)
			}
		}
	}
	return nil
}
func (m *instanceManager) start(ctx context.Context, s domain.InstanceSpec, id string, generation uint64) (domain.InstanceReport, error) {
	resolved, resolveErr := m.preparedSpec(ctx, s)
	if resolveErr != nil {
		return domain.InstanceReport{}, resolveErr
	}
	if resolved.Spec.Hash() != s.Hash() {
		return domain.InstanceReport{}, fmt.Errorf("start spec differs from resolved model configuration")
	}
	preflight, cancel := context.WithTimeout(ctx, 2*time.Second)
	preflightErr := m.routersFree(preflight, s)
	cancel()
	if preflightErr != nil {
		return domain.InstanceReport{}, preflightErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.initError != nil {
		return domain.InstanceReport{}, fmt.Errorf("instance ledger unavailable: %w", m.initError)
	}
	if old := m.entries[id]; old != nil {
		return old.InstanceReport, nil
	}
	if id != s.InstanceID(generation) || generation == 0 {
		return domain.InstanceReport{}, fmt.Errorf("instance identity mismatch")
	}
	if err := s.Validate(true); err != nil {
		return domain.InstanceReport{}, err
	}
	for _, old := range m.entries {
		if old.State != "stopped" && old.State != "failed" {
			for _, card := range s.Cards {
				if hasString(old.Spec.Cards, card) {
					return domain.InstanceReport{}, fmt.Errorf("card %s belongs to instance %s", card, old.ID)
				}
			}
		}
	}

	binary, env := m.binaryEnvironment()
	if binary == "" {
		return domain.InstanceReport{}, fmt.Errorf("llama_server_path unavailable")
	}
	port, err := instancePort()
	if err != nil {
		return domain.InstanceReport{}, err
	}
	args := instanceArgs(s, port)
	e := &instanceEntry{InstanceReport: domain.InstanceReport{ID: id, Generation: generation, Spec: s, State: "starting", Port: port, Endpoint: m.instanceEndpoint(id)}, Argv: append([]string{binary}, args...), BootID: instanceBootID()}
	mapping := map[string]string{}
	for i, d := range s.Devices {
		mapping[d] = s.Cards[i]
	}
	free := map[string]float64{}
	telemetryAt := time.Time{}
	if m.observer != nil {
		m.observer.mu.Lock()
		telemetryAt = m.observer.telemetryAt
		for _, gpu := range m.observer.telemetry {
			free[fmt.Sprintf("%s-gpu%d", s.NodeID, gpu.Index)] = float64(gpu.VRAMFreeMB)
		}
		m.observer.mu.Unlock()
	}
	file, fileErr := capabilityFile(s.ModelPath)
	if fileErr != nil {
		return domain.InstanceReport{}, fileErr
	}
	e.Attempt = capability.LoadObservation{NodeID: s.NodeID, TargetID: s.NodeID + "-inst-" + id, Model: s.ModelID, Identity: capability.Identity{GGUF: file}, Cards: s.Cards, Config: s.CapabilityConfig(), FreeMiB: free, TelemetryAt: telemetryAt, StartedAt: time.Now().UTC(), DeviceAccelerators: mapping, Source: "instance", Tier: "unknown"}
	if fraction, err := capabilityCacheFraction(s.ModelPath); err == nil {
		e.Attempt.CacheFraction = &fraction
		e.Attempt.Tier = "disk"
		if fraction >= .95 {
			e.Attempt.Tier = "ram"
		}
	}
	m.entries[id] = e
	if err := m.saveLocked(); err != nil {
		delete(m.entries, id)
		return domain.InstanceReport{}, err
	}
	fail := func(err error) (domain.InstanceReport, error) {
		e.State = "failed"
		e.LastError = err.Error()
		m.observeLocked(e, "failed", e.LastError)
		if saveErr := m.saveLocked(); saveErr != nil {
			m.initError = saveErr
		}
		m.wake()
		return e.InstanceReport, err
	}
	if err := os.MkdirAll(filepath.Dir(m.logPath(id)), 0700); err != nil {
		return fail(err)
	}
	log, err := os.OpenFile(m.logPath(id), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0600)
	if err != nil {
		return fail(err)
	}
	cmd := m.command(binary, args...)
	cmd.Env = env
	cmd.Stdout = log
	cmd.Stderr = log
	if err = cmd.Start(); err != nil {
		_ = log.Close()
		return fail(err)
	}
	_ = log.Close()
	e.PID = cmd.Process.Pid
	// Fast exits can race /proc; they still produce a failed load observation.
	// Start returns while the kernel is still inside execve: /proc can show
	// an empty command line for a moment. Retry briefly before calling the
	// child gone.
	for deadline := time.Now().Add(time.Second); ; {
		e.StartTime, err = instanceProcessIdentity(e.PID, e.Argv)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	go func() { _ = cmd.Wait(); m.wake() }()
	if err != nil {
		_ = cmd.Process.Kill()
		return fail(fmt.Errorf("instance exited during start (%v): %s", err, instanceLogTail(m.logPath(id), 4096)))
	}
	if err := m.saveLocked(); err != nil {
		_ = cmd.Process.Kill()
		return fail(err)
	}
	m.wake()
	return e.InstanceReport, nil
}
func (m *instanceManager) cancelBeforeStart(s domain.InstanceSpec, id string, g uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.entries[id] != nil {
		return nil
	}
	if m.initError != nil {
		return m.initError
	}
	m.entries[id] = &instanceEntry{InstanceReport: domain.InstanceReport{ID: id, Generation: g, Spec: s, State: "stopped"}, Argv: []string{"cancelled"}}
	return m.saveLocked()
}
func (m *instanceManager) killLocked(e *instanceEntry) error {
	if m.live(e) {
		p, err := os.FindProcess(e.PID)
		if err != nil {
			return err
		}
		if err = p.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return err
		}
	}
	return nil
}
func (m *instanceManager) stop(id string) (domain.InstanceReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e := m.entries[id]
	if e == nil {
		return domain.InstanceReport{}, fmt.Errorf("instance not found")
	}
	if e.State == "stopped" {
		return e.InstanceReport, nil
	}
	// Persist the desired stop before signalling; restart repeats it safely.
	e.State = "stopping"
	if err := m.saveLocked(); err != nil {
		return e.InstanceReport, err
	}
	if err := m.killLocked(e); err != nil {
		return e.InstanceReport, err
	}
	deadline := time.Now().Add(2 * time.Second)
	for m.live(e) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if m.live(e) {
		return e.InstanceReport, fmt.Errorf("instance stop is awaiting process exit")
	}
	m.observeLocked(e, "failed", "instance stopped before ready")
	if !m.live(e) {
		e.State = "stopped"
	}
	err := m.saveLocked()
	m.wake()
	return e.InstanceReport, err
}
func (m *instanceManager) snapshot() wsproto.InstancesPayload {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked()
}
func (m *instanceManager) trySnapshot() (wsproto.InstancesPayload, bool) {
	if !m.mu.TryLock() {
		return wsproto.InstancesPayload{}, false
	}
	defer m.mu.Unlock()
	return m.snapshotLocked(), true
}
func (m *instanceManager) snapshotLocked() wsproto.InstancesPayload {
	out := wsproto.InstancesPayload{NodeID: m.cfg.NodeID, Instances: []domain.InstanceReport{}}
	for _, e := range m.entries {
		report := e.InstanceReport
		report.Endpoint = m.instanceEndpoint(e.ID)
		out.Instances = append(out.Instances, report)
		if e.Observation != nil && !e.ObservationAcked {
			out.Observations = append(out.Observations, *e.Observation)
		}
	}
	sort.Slice(out.Instances, func(i, j int) bool { return out.Instances[i].Generation < out.Instances[j].Generation })
	// Clone maps before the websocket marshals concurrently with the monitor.
	b, _ := json.Marshal(out)
	var copy wsproto.InstancesPayload
	_ = json.Unmarshal(b, &copy)
	return copy
}
func (m *instanceManager) advertisements() []wsproto.AdapterAdvertisement {
	out := []wsproto.AdapterAdvertisement{}
	m.mu.Lock()
	enabled := m.gateway != nil
	m.mu.Unlock()
	if !enabled {
		return out
	}
	for _, e := range m.snapshot().Instances {
		if e.State != "ready" || e.Spec.Probe || e.Endpoint == "" {
			continue
		}
		indexes := []int{}
		for _, id := range e.Spec.Cards {
			index, _ := strconv.Atoi(strings.TrimPrefix(id, e.Spec.NodeID+"-gpu"))
			indexes = append(indexes, index)
		}
		s := e.Spec
		version := "llamacpp-instance-" + s.Hash()[:16]
		// Like a multi-card router: one accelerator plus companions. A larger
		// per-workload accelerator count exceeds the node ceiling and the controller
		// rejects the whole node refresh.
		out = append(out, wsproto.AdapterAdvertisement{ID: s.NodeID + "-inst-" + e.ID, Adapter: "llamacpp", Endpoint: e.Endpoint, AcceleratorIndex: indexes[0], CompanionAcceleratorIndexes: indexes[1:], Models: []string{s.ModelID}, ResidentModels: []string{s.ModelID}, Version: version, ModelFingerprint: s.Hash(), ContextLimit: s.MaxRequestTokens, Slots: s.Slots, CapacitySource: "instance-spec", CapabilitiesVerified: true, RuntimeArgs: instanceArgs(s, e.Port), CapabilityRevision: domain.CapabilityContractVersion, CapabilityGeneration: e.Generation, Capabilities: domain.ResidencyCapabilities{Version: domain.CapabilityContractVersion}, ModelPools: map[string]wsproto.ModelPool{s.ModelID: {PoolTokens: s.Context, Slots: s.Slots, MaxRequestTokens: s.MaxRequestTokens}}})
	}
	return out
}
func (p *commandProcessor) executeInstance(ctx context.Context, c wsproto.CommandPayload) (map[string]any, string) {
	if err := wsproto.ValidateInstanceCommand(c.Command, c.Args); err != nil {
		return nil, err.Error()
	}
	m := p.instanceManager()
	m.loop(context.Background())
	var v any
	var err error
	switch c.Command {
	case "resolve_instance":
		s, _ := wsproto.InstanceSpecArg(c.Args)
		v, err = m.resolve(ctx, s)
	case "start_instance":
		s, _ := wsproto.InstanceSpecArg(c.Args)
		b, _ := json.Marshal(c.Args["generation"])
		var g uint64
		_ = json.Unmarshal(b, &g)
		v, err = m.start(ctx, s, c.Args["instance_id"].(string), g)
	case "stop_instance":
		id := c.Args["instance_id"].(string)
		if c.Args["spec"] != nil {
			s, specErr := wsproto.InstanceSpecArg(c.Args)
			b, _ := json.Marshal(c.Args["generation"])
			var g uint64
			_ = json.Unmarshal(b, &g)
			if specErr != nil || s.Validate(true) != nil || id != s.InstanceID(g) || s.NodeID != p.cfg.NodeID {
				return nil, "invalid stop instance binding"
			}
			if err = m.cancelBeforeStart(s, id, g); err != nil {
				return nil, err.Error()
			}
		}
		v, err = m.stop(id)
	case "query_instances":
		payload := m.snapshot()
		payload.Observations = nil
		if id, _ := c.Args["instance_id"].(string); id != "" {
			selected := []domain.InstanceReport{}
			for _, report := range payload.Instances {
				if report.ID == id {
					selected = append(selected, report)
				}
			}
			payload.Instances = selected
		} else if len(payload.Instances) > 64 {
			payload.Instances = payload.Instances[len(payload.Instances)-64:]
		}
		v = payload
	}
	result := map[string]any{}
	if v != nil {
		b, _ := json.Marshal(v)
		_ = json.Unmarshal(b, &result)
	}
	if err != nil {
		return result, err.Error()
	}
	return result, ""
}

// Router mutations cannot reclaim memory owned by a direct child.
func (m *instanceManager) beforeRouterLoad(server LlamaCPPServerConfig) error {
	cards := []string{}
	for _, index := range append([]int{server.AcceleratorIndex}, server.CompanionAcceleratorIndexes...) {
		cards = append(cards, fmt.Sprintf("%s-gpu%d", m.cfg.NodeID, index))
	}
	m.mu.Lock()
	probes := []string{}
	for id, e := range m.entries {
		if e.State == "failed" || e.State == "stopped" {
			continue
		}
		shared := false
		for _, card := range cards {
			if hasString(e.Spec.Cards, card) {
				shared = true
			}
		}
		if !shared {
			continue
		}
		if !e.Spec.Probe {
			m.mu.Unlock()
			return fmt.Errorf("router cards are owned by instance %s", id)
		}
		probes = append(probes, id)
	}
	m.mu.Unlock()
	for _, id := range probes {
		if _, err := m.stop(id); err != nil {
			return err
		}
	}
	return nil
}

// Metadata reads run independently so probe planning cannot serialize mutations.
func (p *commandProcessor) resolveInstanceRead(ctx context.Context, c wsproto.CommandPayload) wsproto.CommandResultPayload {
	result := wsproto.CommandResultPayload{ID: c.ID, NodeID: p.cfg.NodeID}
	p.mu.Lock()
	err := p.authenticateCommand(c)
	p.mu.Unlock()
	if err == nil {
		err = wsproto.ValidateInstanceCommand(c.Command, c.Args)
	}
	if err == nil {
		spec, _ := wsproto.InstanceSpecArg(c.Args)
		resolved, resolveErr := p.instanceManager().resolve(ctx, spec)
		err = resolveErr
		if err == nil {
			b, _ := json.Marshal(resolved)
			_ = json.Unmarshal(b, &result.Result)
		}
	}
	if err != nil {
		result.Error = sanitizeCommandError(err.Error())
	} else {
		result.OK = true
	}
	result.CompletedAt = time.Now().UTC()
	return result
}
func (m *instanceManager) preparedSpec(ctx context.Context, s domain.InstanceSpec) (domain.ResolvedInstance, error) {
	m.resolveMu.Lock()
	cached, ok := m.resolved[s.Hash()]
	m.resolveMu.Unlock()
	if ok {
		file, err := capabilityFile(s.ModelPath)
		if err == nil && file == cached.Identity.GGUF {
			return cached, nil
		}
	}
	return m.resolve(ctx, s)
}
