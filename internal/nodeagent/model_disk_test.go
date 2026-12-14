package nodeagent

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"vram-governor/internal/planner"
	"vram-governor/internal/wsproto"
)

func diskAgentFixture(t *testing.T) (*modelDisk, planner.DiskFetch, []byte) {
	t.Helper()
	dir, src := t.TempDir(), t.TempDir()
	data := bytes.Repeat([]byte("model payload "), 200000)
	path := filepath.Join(src, "m.gguf")
	if e := os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
	id, e := diskIdentity(path)
	if e != nil {
		t.Fatal(e)
	}
	cfg := &Config{NodeID: "arbitrary-node", ModelDirectories: []string{dir}, ModelSources: []ModelSource{{Path: src}}, DiskReserveBytes: 100, ModelFiles: map[string]string{"alias": "m.gguf"}}
	d := newModelDisk(cfg)
	d.free = func(string) (int64, error) { return 1 << 30, nil }
	d.elapsed = func(time.Time) time.Duration { return time.Millisecond }
	d.lease = time.Now().Add(time.Minute)
	f := planner.DiskFetch{NodeID: cfg.NodeID, Model: "alias", SourceID: "source-0", SourcePath: path, Directory: dir, Name: "m.gguf", Identity: id, Seconds: 1}
	d.copies[diskCopyKey(f)] = planner.DiskCopy{Fetch: f, State: "pending"}
	return d, f, data
}
func TestDiskFetchVerifyAtomicRenameAndResume(t *testing.T) {
	d, f, data := diskAgentFixture(t)
	part := diskPartial(f)
	if e := os.WriteFile(part, data[:12345], 0600); e != nil {
		t.Fatal(e)
	}
	// Simulate restart with only the durable prefix and desired-copy journal.
	d.copies[diskCopyKey(f)] = planner.DiskCopy{Fetch: f, Bytes: 12345, State: "copying"}
	d.mu.Lock()
	e := d.saveLocked()
	d.mu.Unlock()
	if e != nil {
		t.Fatal(e)
	}
	resumed := newModelDisk(d.cfg)
	resumed.free = d.free
	resumed.elapsed = d.elapsed
	resumed.lease = time.Now().Add(time.Minute)
	if resumed.copies[diskCopyKey(f)].State != "paused" {
		t.Fatal("restart did not preserve paused copy")
	}
	calls := 0
	resumed.free = func(string) (int64, error) {
		calls++
		if _, e := os.Stat(filepath.Join(f.Directory, f.Name)); !errors.Is(e, os.ErrNotExist) {
			t.Fatal("final name visible during copy")
		}
		return 1 << 30, nil
	}
	if e := resumed.fetch(context.Background(), f, wsproto.DiskSync{}); e != nil {
		t.Fatal(e)
	}
	got, e := os.ReadFile(filepath.Join(f.Directory, f.Name))
	if e != nil || !bytes.Equal(got, data) || calls == 0 {
		t.Fatal("copy mismatch", e)
	}
	if _, e := os.Stat(part); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("partial file remains")
	}
	id, e := diskIdentity(filepath.Join(f.Directory, f.Name))
	if e != nil || id != f.Identity {
		t.Fatalf("identity=%+v expected %+v err=%v", id, f.Identity, e)
	}
	if resumed.throughput <= 0 {
		t.Fatal("completed copy not measured")
	}
}
func TestDiskFetchRejectsBadHashAndCorruptResume(t *testing.T) {
	for _, kind := range []string{"hash", "prefix"} {
		t.Run(kind, func(t *testing.T) {
			d, f, _ := diskAgentFixture(t)
			if kind == "hash" {
				f.Identity.SHA256 = strings.Repeat("0", 64)
			} else {
				if e := os.WriteFile(diskPartial(f), []byte("wrong prefix"), 0600); e != nil {
					t.Fatal(e)
				}
			}
			if e := d.fetch(context.Background(), f, wsproto.DiskSync{}); e == nil {
				t.Fatal("accepted corrupt copy")
			}
			if _, e := os.Stat(filepath.Join(f.Directory, f.Name)); !errors.Is(e, os.ErrNotExist) {
				t.Fatal("published bad copy")
			}
		})
	}
}
func TestDiskReserveAndCancellation(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	d.free = func(string) (int64, error) { return f.Identity.Size + d.cfg.DiskReserveBytes - 1, nil }
	if e := d.fetch(context.Background(), f, wsproto.DiskSync{}); e == nil {
		t.Fatal("reserve ignored")
	}
	d.free = func(string) (int64, error) { return 1 << 30, nil }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e := d.fetch(ctx, f, wsproto.DiskSync{}); !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	d.lease = time.Now().Add(-time.Second)
	if e := d.fetch(context.Background(), f, wsproto.DiskSync{}); !errors.Is(e, context.Canceled) {
		t.Fatal("lease ignored", e)
	}
}
func TestDiskEvictionRepeatsSafetyChecks(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	path := filepath.Join(f.Directory, "cold.gguf")
	if e := os.WriteFile(path, []byte("cold"), 0600); e != nil {
		t.Fatal(e)
	}
	id, _ := diskIdentity(path)
	file := planner.DiskFile{Model: "cold", Path: path, Directory: f.Directory, Identity: id, Managed: true}
	d.loaded = func() map[string]bool { return map[string]bool{"cold": true} }
	if e := d.evict(file, nil); e == nil {
		t.Fatal("deleted loaded file")
	}
	d.loaded = nil
	d.cfg.DiskPinnedModels = []string{"cold"}
	if e := d.evict(file, nil); e == nil {
		t.Fatal("deleted pinned file")
	}
	d.cfg.DiskPinnedModels = nil
	if e := d.evict(file, map[string]bool{"cold": true}); e == nil {
		t.Fatal("deleted demanded file")
	}
	outside := file
	outside.Path = f.SourcePath
	if e := d.evict(outside, nil); e == nil {
		t.Fatal("deleted NAS master")
	}
	if e := d.evict(file, nil); e != nil {
		t.Fatal(e)
	}
	if _, e := os.Stat(path); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("cold file not removed")
	}
	if _, e := os.Stat(f.SourcePath); e != nil {
		t.Fatal("NAS source touched")
	}
}

func TestDiskEvictionRemovesWholeModelDirectoryIdempotently(t *testing.T) {
	d, _, _ := diskAgentFixture(t)
	modelPath := filepath.Join(d.cfg.ModelDirectories[0], "glm-ocr")
	paths := []string{
		filepath.Join(modelPath, "GLM-OCR-f16.gguf"),
		filepath.Join(modelPath, "mmproj-GLM-OCR-Q8_0.gguf"),
	}
	contents := []string{"weights", "projector"}
	for i, path := range paths {
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(contents[i]), 0600); err != nil {
			t.Fatal(err)
		}
	}
	inv := d.inventory(context.Background())
	if len(inv.Files) != 2 {
		t.Fatalf("directory model inventory: %+v", inv.Files)
	}
	first, second := inv.Files[0], inv.Files[1]
	if first.ModelPath != modelPath || second.ModelPath != modelPath {
		t.Fatalf("missing model path: %+v", inv.Files)
	}
	if err := d.evict(first, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(modelPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("model directory remains: %v", err)
	}
	if err := d.evict(second, nil); err != nil {
		t.Fatalf("second member eviction was not idempotent: %v", err)
	}
}
func TestDiskInventoryIdentityAndSeed(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	inv := d.inventory(context.Background())
	if len(inv.Sources) != 1 || !inv.Sources[0].Reachable || len(inv.Sources[0].Files) != 1 || inv.Sources[0].Files[0].Model != "alias" || inv.BytesPerSecond <= 0 {
		t.Fatalf("%+v", inv)
	}
	if len(inv.Files) != 0 || len(inv.Directories) != 1 {
		t.Fatal(inv)
	}
	if e := d.fetch(context.Background(), f, wsproto.DiskSync{}); e != nil {
		t.Fatal(e)
	}
	inv = d.inventory(context.Background())
	if len(inv.Files) != 1 || inv.Files[0].Identity != f.Identity || !inv.Files[0].Managed {
		t.Fatal(inv)
	}
}

func TestDiskInventoryListsModelDirectoriesAndASRFiles(t *testing.T) {
	cache := t.TempDir()
	write := func(path string, data string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(cache, "bge-m3_latest.gguf"), "single")
	write(filepath.Join(cache, "gemma-4-31b-it", "gemma-4-31b-it-q4_0.gguf"), "weights")
	write(filepath.Join(cache, "gemma-4-31b-it", "mmproj-gemma-4-31b-it.gguf"), "projector")
	write(filepath.Join(cache, "asr", "parakeet-tdt-0.6b-v3-onnx", "encoder.onnx"), "encoder")
	cfg := &Config{NodeID: "inventory", ModelDirectories: []string{cache}}
	d := newModelDisk(cfg)
	inv := d.inventory(context.Background())
	models := map[string][]planner.DiskFile{}
	for _, file := range inv.Files {
		models[file.Model] = append(models[file.Model], file)
	}
	if len(models["bge-m3_latest"]) != 1 || len(models["gemma-4-31b-it"]) != 2 || len(models["parakeet-tdt-0.6b-v3"]) != 1 {
		t.Fatalf("directory inventory grouping incorrect: %+v", models)
	}
	if models["gemma-4-31b-it"][0].ModelPath != filepath.Join(cache, "gemma-4-31b-it") || models["gemma-4-31b-it"][1].ModelPath != filepath.Join(cache, "gemma-4-31b-it") {
		t.Fatalf("model directory path missing: %+v", models["gemma-4-31b-it"])
	}
	if models["gemma-4-31b-it"][0].Identity.Size+models["gemma-4-31b-it"][1].Identity.Size != int64(len("weightsprojector")) {
		t.Fatal("directory member sizes were not individually inventoried")
	}
}

func TestDiskFetchCopiesAndVerifiesWholeModelDirectory(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	delete(d.copies, diskCopyKey(f))
	sourceDir := filepath.Join(d.cfg.ModelSources[0].Path, "gemma-4-31b-it")
	if err := os.Mkdir(sourceDir, 0700); err != nil {
		t.Fatal(err)
	}
	files := []planner.DiskFetchFile{}
	for name, contents := range map[string]string{"weights.gguf": "model bytes", "mmproj.gguf": "projector bytes"} {
		path := filepath.Join(sourceDir, name)
		if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		id, err := diskIdentity(path)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, planner.DiskFetchFile{Path: name, Identity: id})
	}
	f = planner.DiskFetch{NodeID: d.cfg.NodeID, Model: "gemma-4-31b-it", SourceID: "source-0", SourcePath: sourceDir, Directory: f.Directory, Name: "gemma-4-31b-it", Files: files}
	d.free = func(string) (int64, error) { return 1 << 30, nil }
	d.lease = time.Now().Add(time.Minute)
	if err := d.fetch(context.Background(), f, wsproto.DiskSync{}); err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		got, err := os.ReadFile(filepath.Join(f.Directory, f.Name, filepath.FromSlash(file.Path)))
		if err != nil {
			t.Fatal(err)
		}
		id, err := diskIdentity(filepath.Join(f.Directory, f.Name, filepath.FromSlash(file.Path)))
		if err != nil || id != file.Identity {
			t.Fatalf("directory member verification failed: %+v %v", id, err)
		}
		if len(got) != int(file.Identity.Size) {
			t.Fatalf("directory member truncated: %s", file.Path)
		}
	}
}
func TestDiskSymlinkAndTraversalSafety(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	bad := f
	bad.Directory = t.TempDir()
	if e := d.sync(context.Background(), wsproto.DiskSync{LeaseSeconds: 30, Fetches: []planner.DiskFetch{bad}}); e == nil {
		t.Fatal("unmanaged directory accepted")
	}
	bad = f
	bad.Name = "../escape"
	if e := d.sync(context.Background(), wsproto.DiskSync{LeaseSeconds: 30, Fetches: []planner.DiskFetch{bad}}); e == nil {
		t.Fatal("traversal accepted")
	}
	link := diskPartial(f)
	if e := os.Symlink(f.SourcePath, link); e != nil {
		t.Skip("symlinks unavailable: ", e)
	}
	if e := d.fetch(context.Background(), f, wsproto.DiskSync{}); e == nil {
		t.Fatal("followed partial symlink")
	}
}
func TestDiskAbortOnNodeRequest(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	if e := os.WriteFile(filepath.Join(f.Directory, ".fluid-disk-abort"), nil, 0600); e != nil {
		t.Fatal(e)
	}
	if e := d.fetch(context.Background(), f, wsproto.DiskSync{}); !errors.Is(e, context.Canceled) {
		t.Fatal("local abort ignored", e)
	}
}
func TestDiskConfigProtectsNASAndCredentials(t *testing.T) {
	d, _, _ := diskAgentFixture(t)
	if e := d.cfg.validateDisk(); e != nil {
		t.Fatal(e)
	}
	d.cfg.ModelSources[0].Path = d.cfg.ModelDirectories[0]
	if e := d.cfg.validateDisk(); e == nil {
		t.Fatal("NAS master treated as managed directory")
	}
	d.cfg.ModelSources = []ModelSource{{Path: "smb://user:secret@host/share", CredentialsFile: filepath.Join(t.TempDir(), "credentials")}}
	if e := d.cfg.validateDisk(); e == nil || strings.Contains(e.Error(), "secret") {
		t.Fatal("credentials accepted or exposed", e)
	}
}

func TestDiskSyncStartsPendingIntentRenewsAndCancels(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	entered, release := make(chan struct{}, 1), make(chan struct{})
	d.free = func(string) (int64, error) {
		select {
		case entered <- struct{}{}:
		default:
		}
		<-release
		return 1 << 30, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	desired := wsproto.DiskSync{LeaseSeconds: 30, Fetches: []planner.DiskFetch{f}}
	if e := d.sync(ctx, desired); e != nil {
		t.Fatal(e)
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("pending restart intent never started")
	}
	renewed := desired
	renewed.Fetches = append([]planner.DiskFetch{}, desired.Fetches...)
	renewed.Fetches[0].Seconds = 0.5
	if e := d.sync(ctx, renewed); e != nil {
		t.Fatal(e)
	}
	d.mu.Lock()
	worker := d.workerCtx
	d.mu.Unlock()
	if worker.Err() != nil {
		t.Fatal("progress estimate change canceled worker")
	}
	if e := d.sync(ctx, wsproto.DiskSync{LeaseSeconds: 30}); e != nil {
		t.Fatal(e)
	}
	close(release)
	d.workMu.Lock()
	d.workMu.Unlock()
	if worker.Err() == nil {
		t.Fatal("superseded plan did not cancel worker")
	}
	if _, e := os.Stat(filepath.Join(f.Directory, f.Name)); !errors.Is(e, os.ErrNotExist) {
		t.Fatal("canceled plan published model")
	}
}

func TestDiskHardlinkedPartialNeverTouchesExternalFile(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	outside := filepath.Join(t.TempDir(), "external")
	if e := os.WriteFile(outside, []byte("external data"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.Link(outside, diskPartial(f)); e != nil {
		t.Skip("hardlinks unavailable: ", e)
	}
	if e := d.fetch(context.Background(), f, wsproto.DiskSync{}); e == nil {
		t.Fatal("hardlinked partial accepted")
	}
	got, e := os.ReadFile(outside)
	if e != nil || string(got) != "external data" {
		t.Fatal("external file changed", e)
	}
}

func TestDiskSignedCommandsAuthenticateAndFenceOldPlans(t *testing.T) {
	d, _, _ := diskAgentFixture(t)
	d.cfg.CommandSigningSecret = strings.Repeat("s", 32)
	p := &commandProcessor{cfg: d.cfg, disk: d}
	p.diskOnce.Do(func() {})
	now := time.Now().UTC()
	c := wsproto.CommandPayload{ID: "disk-command", IdempotencyKey: "disk-command", NodeID: d.cfg.NodeID, Command: "disk_sync", Args: map[string]any{"lease_seconds": 30}, IssuedAt: now, ExpiresAt: now.Add(time.Minute)}
	if got := p.Handle(context.Background(), c); got.OK {
		t.Fatal("unsigned disk command accepted")
	}
	c.Signature, _ = wsproto.SignCommand(c, []byte(d.cfg.CommandSigningSecret))
	if got := p.Handle(context.Background(), c); !got.OK {
		t.Fatal(got.Error)
	}
	old := c
	old.ID = "old-plan"
	old.IdempotencyKey = old.ID
	old.IssuedAt = now.Add(-time.Second)
	old.Signature, _ = wsproto.SignCommand(old, []byte(d.cfg.CommandSigningSecret))
	if got := p.Handle(context.Background(), old); got.OK {
		t.Fatal("obsolete plan accepted")
	}
	p.disk = newModelDisk(d.cfg)
	if got := p.Handle(context.Background(), old); got.OK {
		t.Fatal("restart lost obsolete-plan fence")
	}
}

func TestDiskZeroDurationMeasurementRemainsUnknown(t *testing.T) {
	d, f, _ := diskAgentFixture(t)
	d.elapsed = func(time.Time) time.Duration { return 0 }
	inv := d.inventory(context.Background())
	if inv.BytesPerSecond != 0 {
		t.Fatal("invented bandwidth from zero-duration sample", inv.BytesPerSecond)
	}
	if e := d.fetch(context.Background(), f, wsproto.DiskSync{}); e != nil {
		t.Fatal("unmeasurable timing broke copy", e)
	}
	if d.throughput != 0 {
		t.Fatal("infinite copy bandwidth", d.throughput)
	}
}
