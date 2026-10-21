// Package warmkeeper keeps recently used llama.cpp router model files pinned
// in host RAM (the Linux page cache) so a model evicted from VRAM reloads from
// memory instead of disk. On CT200 a 19 GiB model loads in ~8 s from the page
// cache and ~40 s from NVMe; without pinning, large ComfyUI model reads push
// LLM files out of the cache between uses.
//
// The keeper is node-local and advisory: it never loads or unloads models and
// gives memory back as soon as MemAvailable drops below the configured floor,
// keeping always-warm and queued models until other pins are gone.
package warmkeeper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/wsproto"
)

// ErrAborted is returned by a Pinner when the abort callback stopped a pin.
var ErrAborted = errors.New("pin aborted under memory pressure")

// Pin holds one file's pages locked in memory until Close.
type Pin interface {
	Close() error
}

// Pinner locks a whole file in memory. abort is polled between chunks; when it
// returns true the pinner releases what it locked and returns ErrAborted.
type Pinner func(path string, abort func() bool) (Pin, error)

// FileID identifies the file contents a pin covers; a change means the model
// cache replaced the file and the old pages must be released.
type FileID struct {
	Device uint64
	Path   string
	Size   int64
	Mtime  int64
	Inode  uint64
}

// RouterModel is the subset of the llama.cpp router /models entry the keeper
// needs.
type RouterModel struct {
	ID     string
	Loaded bool
	Files  []string
}

type Config struct {
	HostMeminfoPath  string // host exporter JSON, defaults to /run/host-meminfo/meminfo.json
	HostReserveBytes int64  // fallback reserve when host telemetry is unavailable (default 32 GiB)
	RouterURL        string
	BudgetBytes      int64 // deprecated: accepted and ignored
	FloorBytes       int64 // release pins while MemAvailable is below this
	HeadroomBytes    int64 // a new pin must leave MemAvailable >= floor + headroom
	Always           []string
	StatePath        string
	StatusPath       string
	HintPath         string // ranked RAM demand and parked KV (written by the node agent)
	PollEvery        time.Duration
	TickEvery        time.Duration
	Cooldown         time.Duration
}

type model struct {
	ID       string    `json:"id"`
	LastUsed time.Time `json:"last_used"`
	files    []FileID
	bytes    int64
	present  bool
}

type fileKey struct {
	Device, Inode uint64
	Size, Mtime   int64
}

func (f FileID) key() fileKey { return fileKey{f.Device, f.Inode, f.Size, f.Mtime} }

type sharedPin struct {
	pin   Pin
	refs  int
	bytes int64
}

type pinned struct {
	files []FileID
	bytes int64
	since time.Time
}

type pressureBackoff struct {
	lastRelease time.Time
	delay       time.Duration
	until       time.Time
}

type Keeper struct {
	cfg                Config
	log                *slog.Logger
	pin                Pinner
	memAvail           func() (int64, error)
	memTotal           func() (int64, error)
	hostMem            func() (HostMemory, error)
	hostFallbackLogged bool
	budget             int64
	parts              BudgetParts
	hint               wsproto.WarmHintPayload
	shared             map[fileKey]*sharedPin
	events             []string
	router             func(context.Context) ([]RouterModel, error)
	stat               func(string) (FileID, error)
	now                func() time.Time

	models    map[string]*model
	pins      map[string]*pinned
	pressure  map[string]pressureBackoff
	lastPoll  time.Time
	lastEvent string
	dirty     bool
}

func New(cfg Config, log *slog.Logger, pin Pinner) *Keeper {
	if log == nil {
		log = slog.Default()
	}
	if cfg.BudgetBytes != 0 {
		log.Info("BudgetBytes is deprecated and ignored; RAM budget is measured", "configured_bytes", cfg.BudgetBytes)
	}
	if cfg.PollEvery <= 0 {
		cfg.PollEvery = 2 * time.Second
	}
	if cfg.TickEvery <= 0 {
		cfg.TickEvery = time.Second
	}
	if cfg.Cooldown <= 0 {
		cfg.Cooldown = 2 * time.Minute
	}
	if cfg.HostMeminfoPath == "" {
		cfg.HostMeminfoPath = DefaultHostMeminfoPath
	}
	if cfg.HostReserveBytes <= 0 {
		cfg.HostReserveBytes = 32 << 30
	}
	k := &Keeper{cfg: cfg, log: log, pin: pin, memAvail: MemAvailable, memTotal: MemTotal, shared: map[fileKey]*sharedPin{}, stat: statFile, now: time.Now,
		models: map[string]*model{}, pins: map[string]*pinned{}, pressure: map[string]pressureBackoff{}}
	k.hostMem = func() (HostMemory, error) { return readHostMemory(cfg.HostMeminfoPath, k.now()) }
	client := &http.Client{Timeout: 3 * time.Second}
	k.router = func(ctx context.Context) ([]RouterModel, error) {
		return fetchAllRouterModels(ctx, client, cfg.RouterURL)
	}
	return k
}

// Run ticks until ctx ends, then releases every pin.
func (k *Keeper) Run(ctx context.Context) error {
	k.loadState()
	t := time.NewTicker(k.cfg.TickEvery)
	defer t.Stop()
	defer k.releaseAll("shutdown")
	for {
		k.Tick(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Tick performs one reconcile step: observe the router, honour memory
// pressure, drop pins that fell out of the desired set, and add at most one.
func (k *Keeper) Tick(ctx context.Context) {
	now := k.now()
	if k.lastPoll.IsZero() || now.Sub(k.lastPoll) >= k.cfg.PollEvery {
		k.lastPoll = now
		k.observe(ctx, now)
	}
	defer k.writeStatus()
	avail, err := k.memAvail()
	if err != nil {
		k.log.Warn("read MemAvailable failed", "err", err)
		return
	}
	if err := k.measure(avail); err != nil {
		k.log.Warn("read MemTotal failed", "err", err)
		return
	}
	// Host contraction is reconciled fully this tick, before container pressure
	// handling or admission. Snapshot target includes the pins in the sample.
	target := k.parts.Host.Budget
	hostEmergency := k.parts.Host.Fresh && k.parts.Host.MemAvailable < k.parts.Host.SafetyFloor
	if hostEmergency {
		target = min(target, max(0, k.pinnedBytes()-(k.parts.Host.SafetyFloor-k.parts.Host.MemAvailable)))
	}
	released := false
	for _, id := range k.releaseOrder() {
		if k.pinnedBytes() <= target {
			break
		}
		if k.always(id) && !hostEmergency {
			continue
		}
		k.release(id, "host memory budget or safety floor")
		k.recordPressure(id, now)
		released = true
	}
	if released || hostEmergency {
		return
	}
	if avail < k.parts.SafetyFloor {
		if victim := k.lowestPriorityPin(); victim != "" {
			k.release(victim, "memory pressure: below measured safety floor")
			k.recordPressure(victim, now)
		}
		return
	}
	desired := k.desired()
	want := map[string]bool{}
	for _, id := range desired {
		want[id] = true
	}
	// Deterministic lowest-value releases, including every pin no longer in
	// the ranked set. Always is a floor, even when it exceeds the budget.
	for _, id := range k.releaseOrder() {
		p := k.pins[id]
		if !want[id] && !k.always(id) {
			k.release(id, "outside ranked warm set or measured budget")
			continue
		}
		if m := k.models[id]; m != nil && !sameFiles(p.files, m.files) {
			k.release(id, "model file changed on disk")
		}
	}
	if k.parts.ParkedKVUnknown {
		return
	}
	avail, err = k.memAvail()
	if err != nil {
		return
	}
	for _, id := range desired {
		if k.pins[id] != nil || now.Before(k.pressure[id].until) {
			continue
		}
		m := k.models[id]
		extra := k.extraBytes(m)
		if avail-extra < k.parts.SafetyFloor+k.cfg.HeadroomBytes {
			return
		}
		if k.pinnedBytes()+extra > k.parts.Host.Budget || (!k.always(id) && k.pinnedBytes()+extra > k.budget) {
			return
		}
		k.pinModel(m, now)
		return
	}
}

func (k *Keeper) extraBytes(m *model) int64 {
	var bytes int64
	for _, f := range m.files {
		if k.shared[f.key()] == nil {
			bytes += f.Size
		}
	}
	return bytes
}
func (k *Keeper) observe(ctx context.Context, now time.Time) {
	list, err := k.router(ctx)
	if err != nil {
		k.log.Warn("query llama.cpp router failed", "err", err)
		return
	}
	seen := map[string]bool{}
	for _, rm := range list {
		seen[rm.ID] = true
		m := k.models[rm.ID]
		if m == nil {
			m = &model{ID: rm.ID}
			k.models[rm.ID] = m
		}
		files := make([]FileID, 0, len(rm.Files))
		var total int64
		for _, path := range rm.Files {
			id, err := k.stat(path)
			if err != nil {
				files = nil
				break
			}
			duplicate := false
			for _, f := range files {
				if f.key() == id.key() {
					duplicate = true
					break
				}
			}
			if !duplicate {
				files = append(files, id)
				total += id.Size
			}
		}
		// A transient router symlink rewrite must not invalidate a live pin.
		if len(files) == 0 && k.pins[rm.ID] != nil {
			continue
		}
		m.present = len(files) > 0
		m.files, m.bytes = files, total
		if rm.Loaded && m.present {
			if now.Sub(m.LastUsed) >= time.Second {
				k.dirty = true
			}
			m.LastUsed = now
		}
	}
	for id, m := range k.models {
		if !seen[id] {
			m.present = false
		}
	}
	if k.dirty {
		k.saveState()
	}
}

func (k *Keeper) recordPressure(id string, now time.Time) {
	p, ok := k.pressure[id]
	delay := k.cfg.Cooldown
	if ok && now.Sub(p.lastRelease) < time.Hour {
		// Cap before doubling to avoid overflow with a large configured cooldown.
		delay = min(p.delay, 15*time.Minute) * 2
	}
	delay = min(delay, 30*time.Minute)
	k.pressure[id] = pressureBackoff{lastRelease: now, delay: delay, until: now.Add(delay)}
}

func (k *Keeper) pinModel(m *model, now time.Time) {
	avail, err := k.memAvail()
	if err != nil || avail-k.extraBytes(m) < k.parts.SafetyFloor+k.cfg.HeadroomBytes {
		return
	}
	if !k.hostAdmission(k.extraBytes(m)) {
		return
	}
	start := k.now()
	abort := func() bool {
		a, e := k.memAvail()
		// Pages already locked by this in-flight file are reflected in
		// availability, but are not published in shared until Pin returns.
		// Requiring the whole file again would count those pages twice.
		room, safe := k.hostRoom()
		return e != nil || a < k.parts.SafetyFloor || !safe || room <= 0
	}
	p := &pinned{files: append([]FileID(nil), m.files...), bytes: m.bytes, since: now}
	acquired := []fileKey{}
	rollback := func() {
		for _, key := range acquired {
			k.dropFile(key)
		}
	}
	for _, f := range m.files {
		key := f.key()
		shared := k.shared[key]
		if shared == nil {
			pin, err := k.pin(f.Path, abort)
			if err != nil {
				rollback()
				if errors.Is(err, ErrAborted) {
					k.recordPressure(m.ID, k.now())
				}
				k.event(fmt.Sprintf("pin %s failed: %v", m.ID, err))
				k.log.Warn("pin model failed", "model", m.ID, "err", err)
				return
			}
			// A placement can replace the target during I/O. Never publish a pin
			// against the identity observed before that replacement.
			current, err := k.stat(f.Path)
			if err != nil || current.key() != key {
				_ = pin.Close()
				rollback()
				k.event("pin " + m.ID + " aborted: file identity changed")
				return
			}
			shared = &sharedPin{pin: pin, bytes: f.Size}
			k.shared[key] = shared
		}
		shared.refs++
		acquired = append(acquired, key)
	}
	k.pins[m.ID] = p
	reason := "LRU fallback"
	if k.hintFresh() {
		reason = "ranked demand"
	}
	if k.always(m.ID) {
		reason = "Always floor"
	}
	k.event(fmt.Sprintf("pinned %s (%s), value %.3f, in %s: %s", m.ID, human(m.bytes), k.value(m.ID), k.now().Sub(start).Round(100*time.Millisecond), reason))
	k.log.Info("pinned model in RAM", "model", m.ID, "bytes", m.bytes, "value", k.value(m.ID))
}

func (k *Keeper) dropFile(key fileKey) {
	shared := k.shared[key]
	if shared == nil {
		return
	}
	shared.refs--
	if shared.refs == 0 {
		if err := shared.pin.Close(); err != nil {
			k.log.Warn("release pin failed", "err", err)
		}
		delete(k.shared, key)
	}
}
func (k *Keeper) release(id, reason string) {
	p := k.pins[id]
	if p == nil {
		return
	}
	for _, f := range p.files {
		k.dropFile(f.key())
	}
	delete(k.pins, id)
	k.event(fmt.Sprintf("released %s: %s", id, reason))
	k.log.Info("released model pin", "model", id, "bytes", p.bytes, "reason", reason)
}

func (k *Keeper) releaseAll(reason string) {
	for id := range k.pins {
		k.release(id, reason)
	}
	k.writeStatus()
}

func (k *Keeper) event(s string) {
	k.lastEvent = k.now().UTC().Format(time.RFC3339) + " " + s
	k.events = append(k.events, k.lastEvent)
	if len(k.events) > 100 {
		k.events = k.events[len(k.events)-100:]
	}
}

func sameFiles(a, b []FileID) bool {
	if len(a) != len(b) {
		return false
	}
	counts := map[fileKey]int{}
	for _, f := range a {
		counts[f.key()]++
	}
	for _, f := range b {
		if counts[f.key()] == 0 {
			return false
		}
		counts[f.key()]--
	}
	return true
}

type persisted struct {
	Models []model `json:"models"`
}

func (k *Keeper) loadState() {
	if k.cfg.StatePath == "" {
		return
	}
	b, err := os.ReadFile(k.cfg.StatePath)
	if err != nil {
		return
	}
	var st persisted
	if json.Unmarshal(b, &st) != nil {
		k.log.Warn("ignoring unreadable state file", "path", k.cfg.StatePath)
		return
	}
	for _, m := range st.Models {
		if m.ID != "" {
			k.models[m.ID] = &model{ID: m.ID, LastUsed: m.LastUsed}
		}
	}
}

func (k *Keeper) saveState() {
	k.dirty = false
	if k.cfg.StatePath == "" {
		return
	}
	st := persisted{}
	for _, m := range k.models {
		if !m.LastUsed.IsZero() {
			st.Models = append(st.Models, model{ID: m.ID, LastUsed: m.LastUsed})
		}
	}
	sort.Slice(st.Models, func(i, j int) bool { return st.Models[i].ID < st.Models[j].ID })
	if err := writeFileAtomic(k.cfg.StatePath, st); err != nil {
		k.log.Warn("save state failed", "err", err)
	}
}

// Status is written to StatusPath every tick for operators and the node agent.
type Status struct {
	BudgetParts   BudgetParts             `json:"budget_parts"`
	RankedHint    wsproto.WarmHintPayload `json:"ranked_hint"`
	HintFresh     bool                    `json:"hint_fresh"`
	Events        []string                `json:"events"`
	Updated       time.Time               `json:"updated"`
	BudgetBytes   int64                   `json:"budget_bytes"`
	PinnedBytes   int64                   `json:"pinned_bytes"`
	FloorBytes    int64                   `json:"floor_bytes"`
	MemAvailable  int64                   `json:"mem_available_bytes"`
	CooldownUntil *time.Time              `json:"cooldown_until,omitempty"`
	LastEvent     string                  `json:"last_event,omitempty"`
	Models        []ModelStatus           `json:"models"`
}

type ModelStatus struct {
	Always   bool       `json:"always"`
	Value    float64    `json:"value"`
	ID       string     `json:"id"`
	Bytes    int64      `json:"bytes"`
	Pinned   bool       `json:"pinned"`
	Desired  bool       `json:"desired"`
	LastUsed *time.Time `json:"last_used,omitempty"`
}

func (k *Keeper) Status() Status {
	avail, _ := k.memAvail()
	st := Status{Updated: k.now().UTC(), BudgetBytes: k.budget, BudgetParts: k.parts, RankedHint: k.hint, HintFresh: k.hintFresh(), Events: append([]string{}, k.events...), FloorBytes: k.cfg.FloorBytes, MemAvailable: avail, LastEvent: k.lastEvent}
	for _, p := range k.pressure {
		if k.now().Before(p.until) && (st.CooldownUntil == nil || p.until.After(*st.CooldownUntil)) {
			c := p.until.UTC()
			st.CooldownUntil = &c
		}
	}
	want := map[string]bool{}
	for _, id := range k.desired() {
		want[id] = true
	}
	for _, m := range k.models {
		if !m.present && k.pins[m.ID] == nil {
			continue
		}
		ms := ModelStatus{Always: k.always(m.ID), Value: k.value(m.ID), ID: m.ID, Bytes: m.bytes, Pinned: k.pins[m.ID] != nil, Desired: want[m.ID]}
		if !m.LastUsed.IsZero() {
			t := m.LastUsed.UTC()
			ms.LastUsed = &t
		}

		st.Models = append(st.Models, ms)
	}
	sort.Slice(st.Models, func(i, j int) bool { return st.Models[i].ID < st.Models[j].ID })
	st.PinnedBytes = k.pinnedBytes()
	return st
}

func (k *Keeper) writeStatus() {
	if k.cfg.StatusPath == "" {
		return
	}
	if err := writeFileAtomic(k.cfg.StatusPath, k.Status()); err != nil {
		k.log.Warn("write status failed", "err", err)
	}
}

func writeFileAtomic(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-"+filepath.Base(path))
	if err != nil {
		return err
	}
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		tmp.Close()
		os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	if err := os.Chmod(tmp.Name(), 0o644); err != nil {
		os.Remove(tmp.Name())
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func fetchRouterModels(ctx context.Context, client *http.Client, base string) ([]RouterModel, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/models", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("router /models returned HTTP %d", resp.StatusCode)
	}
	var body struct {
		Data []struct {
			ID     string `json:"id"`
			Status struct {
				Value string   `json:"value"`
				Args  []string `json:"args"`
			} `json:"status"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("decode router /models: %w", err)
	}
	out := make([]RouterModel, 0, len(body.Data))
	for _, d := range body.Data {
		rm := RouterModel{ID: d.ID, Loaded: d.Status.Value == "loaded" || d.Status.Value == "loading"}
		args := d.Status.Args
		for i := 0; i+1 < len(args); i++ {
			if args[i] == "--model" || args[i] == "-m" || args[i] == "--mmproj" {
				rm.Files = append(rm.Files, args[i+1])
			}
		}
		out = append(out, rm)
	}
	return out, nil
}

// ParseBytes accepts a plain byte count or a number with a KiB/MiB/GiB/TiB
// (or K/M/G/T) suffix.
func ParseBytes(s string) (int64, error) {
	s = strings.TrimSpace(s)
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		mult   int64
	}{{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"T", 1 << 40}, {"G", 1 << 30}, {"M", 1 << 20}, {"K", 1 << 10}} {
		if strings.HasSuffix(s, u.suffix) {
			s, mult = strings.TrimSpace(strings.TrimSuffix(s, u.suffix)), u.mult
			break
		}
	}
	var n int64
	if _, err := fmt.Sscanf(s, "%d", &n); err != nil || n < 0 || fmt.Sprint(n) != s {
		return 0, fmt.Errorf("invalid byte size %q", s)
	}
	if n > (1<<62)/mult {
		return 0, fmt.Errorf("byte size %q is too large", s)
	}
	return n * mult, nil
}

func human(n int64) string { return fmt.Sprintf("%.1fGiB", float64(n)/(1<<30)) }
