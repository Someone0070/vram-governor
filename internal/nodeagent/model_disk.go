package nodeagent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"vram-governor/internal/api/packdefs"
	"vram-governor/internal/capability"
	"vram-governor/internal/planner"
	"vram-governor/internal/wsproto"
)

// Only explicit model_directories are managed. Probe, checkpoint and scratch
// directories are never inferred to be model storage.
type modelDisk struct {
	mu              sync.Mutex
	controlError    string
	workMu          sync.Mutex
	guard           *sync.Mutex
	workerCtx       context.Context
	sourceMu        sync.Mutex
	latest          time.Time
	cfg             *Config
	copies          map[string]planner.DiskCopy
	cancel          context.CancelFunc
	lease           time.Time
	throughput      float64
	throughputStats capability.Distribution
	free            func(string) (int64, error)
	elapsed         func(time.Time) time.Duration
	loaded          func() map[string]bool
	sources         map[string]string
	lastUsed        map[string]time.Time
	advertised      map[string]bool
	policy          string
}
type diskLedger struct {
	ThroughputStats capability.Distribution     `json:"throughput_stats"`
	Latest          time.Time                   `json:"latest"`
	LastUsed        map[string]time.Time        `json:"last_used"`
	Copies          map[string]planner.DiskCopy `json:"copies"`
	Throughput      float64                     `json:"throughput"`
}

func newModelDisk(cfg *Config) *modelDisk {
	d := &modelDisk{cfg: cfg, copies: map[string]planner.DiskCopy{}, free: modelDiskFree, elapsed: time.Since, sources: map[string]string{}, lastUsed: map[string]time.Time{}, advertised: map[string]bool{}}
	if len(cfg.ModelDirectories) > 0 {
		b, e := os.ReadFile(d.ledgerPath())
		if e == nil {
			var l diskLedger
			if json.Unmarshal(b, &l) == nil {
				d.copies = l.Copies
				d.throughput = l.Throughput
				d.throughputStats = l.ThroughputStats
				if d.throughputStats.Count == 0 && l.Throughput > 0 {
					d.throughputStats = capability.Distribution{Mean: l.Throughput, Spread: l.Throughput}
				}
				d.latest = l.Latest
				if l.LastUsed != nil {
					d.lastUsed = l.LastUsed
				}
			}
		}
	}
	if d.copies == nil {
		d.copies = map[string]planner.DiskCopy{}
	}
	for k, c := range d.copies {
		if c.State == "copying" {
			c.State = "paused"
			d.copies[k] = c
		}
	}
	return d
}
func (d *modelDisk) ledgerPath() string {
	return filepath.Join(d.cfg.ModelDirectories[0], ".fluid-disk.json")
}
func (d *modelDisk) saveLocked() error {
	if len(d.cfg.ModelDirectories) == 0 {
		return nil
	}
	b, e := json.Marshal(diskLedger{ThroughputStats: d.throughputStats, Copies: d.copies, Throughput: d.throughput, Latest: d.latest, LastUsed: d.lastUsed})
	if e != nil {
		return e
	}
	path := d.ledgerPath()
	f, e := os.CreateTemp(filepath.Dir(path), ".fluid-ledger-*.tmp")
	if e != nil {
		return e
	}
	tmp := f.Name()
	_, e = f.Write(b)
	if e == nil {
		e = f.Sync()
	}
	closeErr := f.Close()
	if e == nil {
		e = closeErr
	}
	if e == nil {
		e = os.Rename(tmp, path)
	}
	if e != nil {
		_ = os.Remove(tmp)
	}
	return e
}

func diskIdentity(path string) (planner.DiskIdentity, error) {
	var out planner.DiskIdentity
	f, e := os.Open(path)
	if e != nil {
		return out, e
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() {
		return out, fmt.Errorf("model file is not regular")
	}
	h := sha256.New()
	n := min(st.Size(), int64(1<<20))
	if _, e = io.CopyN(h, f, n); e != nil {
		return out, e
	}
	if _, e = f.Seek(max(0, st.Size()-(1<<20)), io.SeekStart); e != nil {
		return out, e
	}
	if _, e = io.CopyN(h, f, n); e != nil {
		return out, e
	}
	after, e := f.Stat()
	if e != nil || after.Size() != st.Size() || after.ModTime() != st.ModTime() {
		return out, fmt.Errorf("model changed while hashing")
	}
	return planner.DiskIdentity{Size: st.Size(), MtimeNS: st.ModTime().UnixNano(), SHA256: hex.EncodeToString(h.Sum(nil))}, nil
}

// Reject symlink roots, parents and leaf components, including partial files.
func diskSafePath(root, path string, missing bool) error {
	if !filepath.IsAbs(root) || !diskWithin(root, path) || root == path {
		return fmt.Errorf("path outside managed model directory")
	}
	for q := root; ; q = filepath.Dir(q) {
		st, e := os.Lstat(q)
		if e != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("model directory must not contain symlinks")
		}
		if q == filepath.Dir(q) {
			break
		}
	}
	rel, _ := filepath.Rel(root, path)
	at := root
	for _, part := range strings.Split(rel, string(filepath.Separator)) {
		at = filepath.Join(at, part)
		st, e := os.Lstat(at)
		if errors.Is(e, os.ErrNotExist) && missing && at == path {
			return nil
		}
		if e != nil || st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("unsafe model file path")
		}
	}
	return nil
}
func (d *modelDisk) managed(dir string) bool {
	for _, x := range d.cfg.ModelDirectories {
		if x == dir {
			return true
		}
	}
	return false
}
func (d *modelDisk) alias(path string) string {
	for model, name := range d.cfg.ModelFiles {
		if filepath.Base(path) == name {
			return model
		}
	}
	for _, server := range d.cfg.LlamaCPP.Servers {
		for model, p := range server.ModelPaths {
			if filepath.Base(p) == filepath.Base(path) {
				return model
			}
		}
	}
	return strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
}
func (d *modelDisk) scan(dir string, managed bool) []planner.DiskFile {
	files := []planner.DiskFile{}
	add := func(path, model, modelPath string) {
		if diskSafePath(dir, path, false) != nil {
			return
		}
		id, e := diskIdentity(path)
		if e != nil {
			return
		}
		f := planner.DiskFile{Model: model, Path: path, ModelPath: modelPath, Directory: dir, Identity: id, Managed: managed, LastUsed: time.Unix(0, id.MtimeNS)}
		for _, x := range d.cfg.DiskPinnedModels {
			f.Pinned = f.Pinned || x == model
		}
		for _, server := range d.cfg.LlamaCPP.Servers {
			_, ok := server.ModelPaths[model]
			f.Advertised = f.Advertised || ok
		}
		files = append(files, f)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return files
	}
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		if entry.Type()&os.ModeSymlink != 0 {
			continue
		}
		if !entry.IsDir() {
			if strings.EqualFold(filepath.Ext(entry.Name()), ".gguf") {
				add(path, d.alias(path), "")
			}
			continue
		}
		if entry.Name() == "asr" {
			models, _ := os.ReadDir(path)
			for _, model := range models {
				if model.IsDir() && model.Type()&os.ModeSymlink == 0 {
					modelPath := filepath.Join(path, model.Name())
					id := model.Name()
					if mapped := packdefs.ModelIDsByDirectory()[id]; mapped != "" {
						id = mapped
					}
					files = append(files, d.scanModelTree(dir, modelPath, id, managed)...)
				}
			}
			continue
		}
		modelFiles := d.scanModelTree(dir, path, entry.Name(), managed)
		for _, file := range modelFiles {
			if strings.EqualFold(filepath.Ext(file.Path), ".gguf") {
				files = append(files, modelFiles...)
				break
			}
		}
	}
	return files
}

func (d *modelDisk) scanModelTree(root, modelPath, model string, managed bool) []planner.DiskFile {
	files := []planner.DiskFile{}
	_ = filepath.WalkDir(modelPath, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		if diskSafePath(root, path, false) != nil {
			return nil
		}
		id, err := diskIdentity(path)
		if err != nil {
			return nil
		}
		f := planner.DiskFile{Model: model, Path: path, ModelPath: modelPath, Directory: root, Identity: id, Managed: managed, LastUsed: time.Unix(0, id.MtimeNS)}
		for _, pinned := range d.cfg.DiskPinnedModels {
			f.Pinned = f.Pinned || pinned == model
		}
		for _, server := range d.cfg.LlamaCPP.Servers {
			_, ok := server.ModelPaths[model]
			f.Advertised = f.Advertised || ok
		}
		files = append(files, f)
		return nil
	})
	return files
}
func (d *modelDisk) inventory(ctx context.Context) planner.DiskInventory {
	out := planner.DiskInventory{NodeID: d.cfg.NodeID, At: time.Now().UTC(), InstanceGateway: d.cfg.InstanceGatewayListen != "" && d.cfg.InstanceGatewayPublicEndpoint != ""}
	for _, dir := range d.cfg.ModelDirectories {
		if free, e := d.free(dir); e == nil {
			out.Directories = append(out.Directories, planner.DiskDirectory{Path: dir, FreeBytes: free, ReserveBytes: d.cfg.DiskReserveBytes})
		}
		out.Files = append(out.Files, d.scan(dir, true)...)
	}
	// Explicit runtime and warm model roots are inventoried read-only.
	localRoots := append([]string{}, d.cfg.WarmRAM.ModelRoots...)
	for _, server := range d.cfg.LlamaCPP.Servers {
		if dir := capabilityArgs(server.RuntimeArgs)["models-dir"]; dir != "" {
			localRoots = append(localRoots, dir)
		}
	}
	for _, dir := range localRoots {
		known := false
		for _, root := range d.cfg.ModelDirectories {
			known = known || root == dir
		}
		source := false
		for _, src := range d.cfg.ModelSources {
			source = source || diskWithin(src.Path, dir)
		}
		if known || source {
			continue
		}
		out.Files = append(out.Files, d.scan(dir, false)...)
		if free, e := d.free(dir); e == nil {
			out.Directories = append(out.Directories, planner.DiskDirectory{Path: dir, FreeBytes: free, InventoryOnly: true})
		}
	}
	// Configured files outside managed storage are inventory only. Source roots
	// are excluded so NAS masters can never become local eviction candidates.
	seen := map[string]bool{}
	for _, f := range out.Files {
		seen[f.Path] = true
	}
	for _, s := range d.cfg.LlamaCPP.Servers {
		for model, path := range s.ModelPaths {
			source := false
			for _, src := range d.cfg.ModelSources {
				source = source || diskWithin(src.Path, path)
			}
			if seen[path] || source {
				continue
			}
			if id, e := diskIdentity(path); e == nil {
				out.Files = append(out.Files, planner.DiskFile{Model: model, Path: path, Identity: id, Advertised: true})
				seen[path] = true
			}
		}
	}
	loaded := map[string]bool{}
	if d.loaded != nil {
		loaded = d.loaded()
	}
	for i := range out.Files {
		out.Files[i].Loaded = loaded[out.Files[i].Model]
		d.mu.Lock()
		out.Files[i].Advertised = out.Files[i].Advertised || d.advertised[out.Files[i].Model]
		if out.Files[i].Loaded {
			d.lastUsed[out.Files[i].Path] = time.Now().UTC()
		}
		if used := d.lastUsed[out.Files[i].Path]; !used.IsZero() {
			out.Files[i].LastUsed = used
		}
		d.mu.Unlock()
	}
	for i, src := range d.cfg.ModelSources {
		id := fmt.Sprintf("source-%d", i)
		report := planner.DiskSource{ID: id}
		path, e := d.sourceRoot(ctx, id, src)
		if e == nil {
			if st, e := os.Stat(path); e == nil && st.IsDir() {
				report.Reachable = true
				report.Files = d.scan(path, false)
			}
		}
		out.Sources = append(out.Sources, report)
		d.mu.Lock()
		seed := d.throughput <= 0
		d.mu.Unlock()
		if seed && len(report.Files) > 0 {
			f, e := os.Open(report.Files[0].Path)
			if e == nil {
				start := time.Now()
				n, e := io.CopyN(io.Discard, f, min(report.Files[0].Identity.Size, int64(4<<20)))
				_ = f.Close()
				if e == nil && n > 0 {
					d.mu.Lock()
					if elapsed := d.elapsed(start); elapsed > 0 {
						d.observeThroughputLocked(float64(n) / elapsed.Seconds())
					}
					_ = d.saveLocked()
					d.mu.Unlock()
				}
			}
		}
	}
	d.mu.Lock()
	out.BytesPerSecond = d.throughput
	out.Throughput = d.throughputStats
	out.ControlError = d.controlError
	for _, c := range d.copies {
		if c.State == "paused" || c.State == "pending" {
			if st, e := os.Lstat(diskPartial(c.Fetch)); e == nil && st.Mode().IsRegular() {
				c.Bytes = st.Size()
			}
		}
		out.Copies = append(out.Copies, c)
	}
	d.mu.Unlock()
	sort.Slice(out.Copies, func(i, j int) bool { return out.Copies[i].Fetch.Model < out.Copies[j].Fetch.Model })
	return out
}

func diskCopyKey(f planner.DiskFetch) string { return f.Directory + "/" + f.Name }
func diskPartial(f planner.DiskFetch) string {
	return filepath.Join(f.Directory, ".fluid-"+f.Name+".part")
}

// sync renews the lease but only restarts workers when desired copies change.
func (d *modelDisk) sync(ctx context.Context, desired wsproto.DiskSync) error {
	if desired.LeaseSeconds < 1 || desired.LeaseSeconds > 120 {
		return fmt.Errorf("disk copy lease must be 1..120 seconds")
	}
	for _, f := range desired.Fetches {
		invalid := f.Model == "" || f.NodeID != d.cfg.NodeID || !d.managed(f.Directory) || filepath.Base(f.Name) != f.Name || f.Name == "." || f.Name == ".."
		if len(f.Files) == 0 {
			invalid = invalid || strings.ToLower(filepath.Ext(f.Name)) != ".gguf" || f.Name != filepath.Base(f.SourcePath) || f.Identity.Size <= 0 || len(f.Identity.SHA256) != 64
		} else {
			invalid = invalid || f.Name != filepath.Base(f.SourcePath)
			for _, file := range f.Files {
				clean := filepath.Clean(filepath.FromSlash(file.Path))
				if file.Path == "" || filepath.IsAbs(file.Path) || clean == "." || clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) || len(file.Identity.SHA256) != 64 || file.Identity.Size <= 0 {
					invalid = true
				}
			}
		}
		if invalid {
			return fmt.Errorf("invalid disk fetch")
		}
		ids := []planner.DiskIdentity{f.Identity}
		for _, file := range f.Files {
			ids = append(ids, file.Identity)
		}
		for _, id := range ids {
			if id.Size > 0 {
				if _, e := hex.DecodeString(id.SHA256); e != nil {
					return fmt.Errorf("invalid disk identity hash")
				}
			}
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lease = time.Now().Add(time.Duration(desired.LeaseSeconds) * time.Second)
	wanted := map[string]planner.DiskCopy{}
	for i, f := range desired.Fetches {
		key := diskCopyKey(f)
		old := d.copies[key]
		if sameDiskFetch(old.Fetch, f) {
			f = old.Fetch
			desired.Fetches[i] = f
			wanted[key] = old
		} else {
			wanted[key] = planner.DiskCopy{Fetch: f, State: "pending"}
		}
	}
	policyBytes, _ := json.Marshal(desired)
	policy := string(policyBytes)
	same := policy == d.policy && len(wanted) == len(d.copies) && d.workerCtx != nil && d.workerCtx.Err() == nil
	for k, c := range wanted {
		old, ok := d.copies[k]
		same = same && ok && sameDiskFetch(old.Fetch, c.Fetch) && old.State != "paused" && old.State != "failed"
	}
	if same {
		return d.saveLocked()
	}
	if d.cancel != nil {
		d.cancel()
	}
	// A single worker serializes copy allocation and eviction on this node.
	previous := d.copies
	d.copies = wanted
	if e := d.saveLocked(); e != nil {
		d.copies = previous
		return e
	}
	workerCtx, cancel := context.WithCancel(ctx)
	d.cancel = cancel
	d.workerCtx = workerCtx
	d.policy = policy
	go d.work(workerCtx, desired)
	return nil
}
func (d *modelDisk) work(ctx context.Context, desired wsproto.DiskSync) {
	d.workMu.Lock()
	defer d.workMu.Unlock()
	for _, f := range desired.Fetches {
		err := d.fetch(ctx, f, desired)
		d.mu.Lock()
		c, ok := d.copies[diskCopyKey(f)]
		if ok && sameDiskFetch(c.Fetch, f) {
			if err == nil {
				c.State = "complete"
			} else if errors.Is(err, context.Canceled) {
				c.State = "paused"
			} else {
				c.State = "failed"
			}
			if err != nil {
				c.Error = "model copy did not complete"
			}
			d.copies[diskCopyKey(f)] = c
			_ = d.saveLocked()
		}
		d.mu.Unlock()
	}
}
func (d *modelDisk) check(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	for _, dir := range d.cfg.ModelDirectories {
		if _, e := os.Stat(filepath.Join(dir, ".fluid-disk-abort")); e == nil {
			return context.Canceled
		}
	}
	d.mu.Lock()
	expired := time.Now().After(d.lease)
	d.mu.Unlock()
	if expired {
		return context.Canceled
	}
	return nil
}
func (d *modelDisk) fetch(ctx context.Context, f planner.DiskFetch, desired wsproto.DiskSync) error {
	if len(f.Files) > 0 {
		return d.fetchDirectory(ctx, f)
	}
	if e := d.check(ctx); e != nil {
		return e
	}
	var source string
	for i, src := range d.cfg.ModelSources {
		if fmt.Sprintf("source-%d", i) == f.SourceID {
			root, e := d.sourceRoot(ctx, f.SourceID, src)
			if e != nil {
				return e
			}
			source = f.SourcePath
			if diskSafePath(root, source, false) != nil {
				return fmt.Errorf("source outside configured NAS root")
			}
		}
	}
	if source == "" {
		return fmt.Errorf("configured model source unavailable")
	}
	id, e := diskIdentity(source)
	if e != nil || id != f.Identity {
		return fmt.Errorf("source identity changed")
	}
	target := filepath.Join(f.Directory, f.Name)
	part := diskPartial(f)
	if e = diskSafePath(f.Directory, target, true); e != nil {
		return e
	}
	if e = diskSafePath(f.Directory, part, true); e != nil {
		return e
	}
	if id, e := diskIdentity(target); e == nil {
		if id == f.Identity {
			return nil
		}
		return fmt.Errorf("destination already exists with different identity")
	}
	// Resume data is trusted only after comparing every existing prefix byte.
	in, e := os.Open(source)
	if e != nil {
		return e
	}
	defer in.Close()
	out, e := openDiskPartial(part)
	if e != nil {
		return e
	}
	defer out.Close()
	st, e := out.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Size() > f.Identity.Size {
		return fmt.Errorf("invalid partial model")
	}
	offset := st.Size()
	if offset > 0 {
		a, b := sha256.New(), sha256.New()
		if _, e = io.CopyN(a, in, offset); e != nil {
			return e
		}
		if _, e = io.CopyN(b, out, offset); e != nil {
			return e
		}
		if !strings.EqualFold(hex.EncodeToString(a.Sum(nil)), hex.EncodeToString(b.Sum(nil))) {
			return fmt.Errorf("partial model prefix mismatch")
		}
	}
	remaining := f.Identity.Size - offset
	free, e := d.free(f.Directory)
	if e != nil {
		return e
	}
	if free-d.cfg.DiskReserveBytes < remaining {
		inv := d.inventory(ctx)
		demand := map[string]bool{}
		for _, m := range desired.Demand {
			demand[m] = true
		}
		demand[f.Model] = true
		evict, ok := planner.DiskEvictions(inv, f.Directory, remaining, demand)
		if !ok {
			return fmt.Errorf("disk reserve prevents fetch")
		}
		allowed := map[string]planner.DiskFile{}
		for _, x := range desired.Evictions {
			allowed[x.Path] = x
		}
		for _, x := range evict {
			if old, ok := allowed[x.Path]; !ok || old.Identity != x.Identity {
				return fmt.Errorf("eviction not in current plan")
			}
			if e = d.evict(x, demand); e != nil {
				return e
			}
		}
	}
	start := time.Now()
	buf := make([]byte, 1<<20)
	for offset < f.Identity.Size {
		if e = d.check(ctx); e != nil {
			_ = out.Sync()
			return e
		}
		n := min(int64(len(buf)), f.Identity.Size-offset)
		free, e = d.free(f.Directory)
		if e != nil || free-d.cfg.DiskReserveBytes < n {
			return fmt.Errorf("disk reserve reached")
		}
		read, e := io.ReadFull(in, buf[:n])
		if e != nil {
			return e
		}
		if _, e = out.Write(buf[:read]); e != nil {
			return e
		}
		offset += int64(read)
		d.mu.Lock()
		c, ok := d.copies[diskCopyKey(f)]
		if ok && sameDiskFetch(c.Fetch, f) {
			c.Bytes = offset
			c.State = "copying"
			d.copies[diskCopyKey(f)] = c
		}
		d.mu.Unlock()
	}
	if e = out.Sync(); e != nil {
		return e
	}
	if e = out.Close(); e != nil {
		return e
	}
	mt := time.Unix(0, f.Identity.MtimeNS)
	if e = os.Chtimes(part, mt, mt); e != nil {
		return e
	}
	verified, e := diskIdentity(part)
	if e != nil || verified != f.Identity {
		return fmt.Errorf("model verification failed")
	}
	after, e := diskIdentity(source)
	if e != nil || after != f.Identity {
		return fmt.Errorf("source changed during copy")
	}
	if e = d.check(ctx); e != nil {
		return e
	}
	if e = diskSafePath(f.Directory, part, false); e != nil {
		return e
	}
	if _, e = os.Lstat(target); !errors.Is(e, os.ErrNotExist) {
		return fmt.Errorf("destination appeared during copy")
	}
	if e = os.Rename(part, target); e != nil {
		return e
	}
	d.mu.Lock()
	if elapsed := d.elapsed(start); remaining > 0 && elapsed > 0 {
		rate := float64(remaining) / elapsed.Seconds()
		d.observeThroughputLocked(rate)
	}
	e = d.saveLocked()
	d.mu.Unlock()
	return e
}

func (d *modelDisk) fetchDirectory(ctx context.Context, f planner.DiskFetch) error {
	if err := d.check(ctx); err != nil {
		return err
	}
	var sourceRoot string
	for i, src := range d.cfg.ModelSources {
		if fmt.Sprintf("source-%d", i) == f.SourceID {
			root, err := d.sourceRoot(ctx, f.SourceID, src)
			if err != nil {
				return err
			}
			if diskSafePath(root, f.SourcePath, false) != nil {
				return fmt.Errorf("source outside configured NAS root")
			}
			sourceRoot = root
		}
	}
	if sourceRoot == "" {
		return fmt.Errorf("configured model source unavailable")
	}
	if err := verifyDiskModelManifest(f.SourcePath, f.Files); err != nil {
		return err
	}
	target := filepath.Join(f.Directory, f.Name)
	if err := diskSafePath(f.Directory, target, true); err != nil {
		return err
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("destination already exists")
	}
	var total int64
	for _, file := range f.Files {
		total += file.Identity.Size
	}
	free, err := d.free(f.Directory)
	if err != nil || free-d.cfg.DiskReserveBytes < total {
		return fmt.Errorf("disk reserve prevents fetch")
	}
	stage, err := os.MkdirTemp(f.Directory, ".fluid-model-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	start := time.Now()
	for _, file := range f.Files {
		if err := d.check(ctx); err != nil {
			return err
		}
		rel := filepath.Clean(filepath.FromSlash(file.Path))
		source := filepath.Join(f.SourcePath, rel)
		if diskSafePath(sourceRoot, source, false) != nil {
			return fmt.Errorf("unsafe source model file")
		}
		before, err := diskIdentity(source)
		if err != nil || before != file.Identity {
			return fmt.Errorf("source identity changed")
		}
		dest := filepath.Join(stage, rel)
		if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
			return err
		}
		in, err := os.Open(source)
		if err != nil {
			return err
		}
		out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			in.Close()
			return err
		}
		_, copyErr := io.CopyN(out, in, file.Identity.Size)
		if copyErr == nil {
			copyErr = out.Sync()
		}
		closeOutErr := out.Close()
		closeInErr := in.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeOutErr != nil {
			return closeOutErr
		}
		if closeInErr != nil {
			return closeInErr
		}
		mt := time.Unix(0, file.Identity.MtimeNS)
		if err := os.Chtimes(dest, mt, mt); err != nil {
			return err
		}
		copied, err := diskIdentity(dest)
		if err != nil || copied != file.Identity {
			return fmt.Errorf("model verification failed")
		}
		after, err := diskIdentity(source)
		if err != nil || after != file.Identity {
			return fmt.Errorf("source changed during copy")
		}
	}
	if err := verifyDiskModelManifest(f.SourcePath, f.Files); err != nil {
		return err
	}
	if err := d.check(ctx); err != nil {
		return err
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("destination appeared during copy")
	}
	if err := os.Rename(stage, target); err != nil {
		return err
	}
	d.mu.Lock()
	if elapsed := d.elapsed(start); elapsed > 0 {
		d.observeThroughputLocked(float64(total) / elapsed.Seconds())
	}
	err = d.saveLocked()
	d.mu.Unlock()
	return err
}

func verifyDiskModelManifest(root string, files []planner.DiskFetchFile) error {
	want := make(map[string]bool, len(files))
	for _, file := range files {
		rel := filepath.Clean(filepath.FromSlash(file.Path))
		if rel == "." || filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || want[rel] {
			return fmt.Errorf("invalid model directory manifest")
		}
		want[rel] = true
	}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == root {
			return nil
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("model directory contains symlink")
		}
		if entry.IsDir() {
			return nil
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("model directory contains non-regular file")
		}
		rel, err := filepath.Rel(root, path)
		if err != nil || !want[rel] {
			return fmt.Errorf("model directory changed")
		}
		delete(want, rel)
		return nil
	})
	if err != nil {
		return err
	}
	if len(want) != 0 {
		return fmt.Errorf("model directory changed")
	}
	return nil
}

func (d *modelDisk) evict(file planner.DiskFile, demand map[string]bool) error {
	if d.guard != nil {
		d.guard.Lock()
		defer d.guard.Unlock()
	}
	if !d.managed(file.Directory) {
		return fmt.Errorf("eviction outside managed directory")
	}
	if file.ModelPath != "" {
		modelPath := filepath.Clean(file.ModelPath)
		asrPath := filepath.Join(file.Directory, "asr")
		if (filepath.Dir(modelPath) != file.Directory && filepath.Dir(modelPath) != asrPath) || diskSafePath(file.Directory, modelPath, true) != nil {
			return fmt.Errorf("eviction outside managed directory")
		}
		if _, err := os.Lstat(modelPath); errors.Is(err, os.ErrNotExist) {
			return nil
		} else if err != nil {
			return err
		}
		if diskSafePath(file.Directory, file.Path, false) != nil || !diskWithin(modelPath, file.Path) {
			return fmt.Errorf("eviction outside managed directory")
		}
	} else if diskSafePath(file.Directory, file.Path, false) != nil {
		return fmt.Errorf("eviction outside managed directory")
	}
	inv := d.inventory(context.Background())
	inv.Directories = []planner.DiskDirectory{{Path: file.Directory, FreeBytes: 0}}
	safe, _ := planner.DiskEvictions(inv, file.Directory, 1<<62, demand)
	for _, x := range safe {
		if x.Path == file.Path && x.Identity == file.Identity {
			if file.ModelPath != "" {
				if x.ModelPath != file.ModelPath {
					continue
				}
				return os.RemoveAll(file.ModelPath)
			}
			return os.Remove(x.Path)
		}
	}
	return fmt.Errorf("model is protected from eviction")
}

func sameDiskFetch(a, b planner.DiskFetch) bool {
	a.Seconds = 0
	b.Seconds = 0
	a.Duration = capability.Distribution{}
	b.Duration = capability.Distribution{}
	return reflect.DeepEqual(a, b)
}

// Each observed read/copy contributes its sample count and scatter.
func (d *modelDisk) observeThroughputLocked(rate float64) {
	if rate <= 0 {
		return
	}
	d.throughputStats = capability.Pool(d.throughputStats, capability.Measure([]float64{rate}))
	d.throughput = d.throughputStats.Mean
}
