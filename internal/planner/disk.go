package planner

import (
	"math"
	"path"
	"sort"
	"strings"
	"time"
	"vram-governor/internal/capability"
)

// DiskIdentity hashes the first and last MiB; source mtime is preserved on copy.
type DiskIdentity struct {
	Size    int64  `json:"size"`
	MtimeNS int64  `json:"mtime_ns"`
	SHA256  string `json:"sha256"`
}
type DiskFile struct {
	Model               string       `json:"model"`
	Path                string       `json:"path"`
	ModelPath           string       `json:"model_path,omitempty"`
	Directory           string       `json:"directory"`
	Identity            DiskIdentity `json:"identity"`
	Managed             bool         `json:"managed"`
	Loaded              bool         `json:"loaded"`
	Pinned              bool         `json:"pinned"`
	Advertised          bool         `json:"advertised"`
	LastUsed            time.Time    `json:"last_used,omitempty"`
	DemandWithinHorizon bool         `json:"demand_within_horizon"`
}
type DiskDirectory struct {
	InventoryOnly bool   `json:"inventory_only,omitempty"`
	Path          string `json:"path"`
	FreeBytes     int64  `json:"free_bytes"`
	ReserveBytes  int64  `json:"reserve_bytes"`
}
type DiskSource struct {
	ID        string     `json:"id"`
	Reachable bool       `json:"reachable"`
	Files     []DiskFile `json:"files"`
}
type DiskCopy struct {
	Fetch DiskFetch `json:"fetch"`
	Bytes int64     `json:"bytes"`
	State string    `json:"state"`
	Error string    `json:"error,omitempty"`
}
type DiskInventory struct {
	ControlError    string                  `json:"control_error,omitempty"`
	NodeID          string                  `json:"node_id"`
	At              time.Time               `json:"at"`
	Files           []DiskFile              `json:"files"`
	Directories     []DiskDirectory         `json:"directories"`
	Sources         []DiskSource            `json:"sources"`
	Copies          []DiskCopy              `json:"copies"`
	Throughput      capability.Distribution `json:"throughput_distribution"`
	BytesPerSecond  float64                 `json:"bytes_per_second"`
	InstanceGateway bool                    `json:"instance_gateway"`
}
type DiskFetch struct {
	NodeID     string                  `json:"node_id"`
	Model      string                  `json:"model"`
	SourceID   string                  `json:"source_id"`
	SourcePath string                  `json:"source_path"`
	Directory  string                  `json:"directory"`
	Name       string                  `json:"name"`
	Identity   DiskIdentity            `json:"identity"`
	Files      []DiskFetchFile         `json:"files,omitempty"`
	Duration   capability.Distribution `json:"duration_distribution"`
	Seconds    float64                 `json:"seconds"`
}

// DiskFetchFile is one verified member of a directory model copy.
type DiskFetchFile struct {
	Path     string       `json:"path"`
	Identity DiskIdentity `json:"identity"`
}

// DiskEvictions orders cold files by age. The node repeats local safety checks.
func DiskEvictions(inv DiskInventory, directory string, needed int64, demand map[string]bool) ([]DiskFile, bool) {
	free := int64(0)
	found := false
	for _, d := range inv.Directories {
		if d.Path == directory {
			if d.InventoryOnly {
				return nil, false
			}
			free = d.FreeBytes - d.ReserveBytes
			found = true
		}
	}
	if !found {
		return nil, false
	}
	if needed <= free {
		return nil, true
	}
	type evictionUnit struct {
		files      []DiskFile
		models     map[string]bool
		advertised map[string]bool
		size       int64
		lastUsed   time.Time
		path       string
		protected  bool
	}
	unitsByKey := map[string]*evictionUnit{}
	units := []*evictionUnit{}
	for _, f := range inv.Files {
		key := f.Directory + "\x00file\x00" + f.Path
		if f.ModelPath != "" {
			key = f.Directory + "\x00model\x00" + f.ModelPath
		}
		unit := unitsByKey[key]
		if unit == nil {
			unit = &evictionUnit{models: map[string]bool{}, advertised: map[string]bool{}, path: f.Path}
			unitsByKey[key] = unit
			units = append(units, unit)
		}
		unit.files = append(unit.files, f)
		unit.size += f.Identity.Size
		unit.models[f.Model] = true
		if f.Advertised {
			unit.advertised[f.Model] = true
		}
		if f.LastUsed.After(unit.lastUsed) {
			unit.lastUsed = f.LastUsed
		}
		if f.Path < unit.path {
			unit.path = f.Path
		}
		if !diskReportedWithin(directory, f.Path) || f.Directory != directory || !f.Managed || f.Loaded || f.Pinned || f.DemandWithinHorizon || demand[f.Model] {
			unit.protected = true
		}
	}
	counts := map[string]int{}
	for _, unit := range units {
		for model := range unit.models {
			counts[model]++
		}
	}
	cold := []*evictionUnit{}
	for _, unit := range units {
		if !unit.protected {
			cold = append(cold, unit)
		}
	}
	sort.Slice(cold, func(i, j int) bool {
		if cold[i].lastUsed.Equal(cold[j].lastUsed) {
			return cold[i].path < cold[j].path
		}
		return cold[i].lastUsed.Before(cold[j].lastUsed)
	})
	out := []DiskFile{}
	for _, unit := range cold {
		if needed <= free {
			break
		}
		lastAdvertised := false
		for model := range unit.advertised {
			lastAdvertised = lastAdvertised || counts[model] <= 1
		}
		if lastAdvertised {
			continue
		}
		sort.Slice(unit.files, func(i, j int) bool { return unit.files[i].Path < unit.files[j].Path })
		out = append(out, unit.files...)
		free += unit.size
		for model := range unit.models {
			counts[model]--
		}
	}
	return out, needed <= free
}

func scheduleDisk(s Snapshot, chosen []Placement) (map[string]float64, []Action, bool) {
	ready := map[string]float64{}
	actions := []Action{}
	serial := map[string]float64{}
	inventories := map[string]DiskInventory{}
	for _, inv := range s.Disks {
		inv.Files = append([]DiskFile{}, inv.Files...)
		inv.Directories = append([]DiskDirectory{}, inv.Directories...)
		inventories[inv.NodeID] = inv
	}
	demand := map[string]bool{}
	for _, j := range s.Jobs {
		demand[j.Model] = true
	}
	for _, p := range chosen {
		if p.ID == "" || p.Fetch == nil {
			continue
		}
		f := *p.Fetch
		key := p.NodeID + "/" + p.Model
		if _, ok := ready[key]; ok {
			continue
		}
		inv, ok := inventories[p.NodeID]
		if !ok || (f.Seconds < 0 || math.IsNaN(f.Seconds) || math.IsInf(f.Seconds, 0)) || f.Identity.Size <= 0 {
			return nil, nil, false
		}
		remaining := f.Identity.Size
		for _, c := range inv.Copies {
			if c.Fetch.Model == f.Model && c.Fetch.Identity == f.Identity && c.Fetch.Directory == f.Directory && (c.State == "copying" || c.State == "paused") {
				remaining = max(0, remaining-c.Bytes)
			}
		}
		evictions, ok := DiskEvictions(inv, f.Directory, remaining, demand)
		if !ok {
			return nil, nil, false
		}
		for _, e := range evictions {
			actions = append(actions, Action{Kind: "evict", Model: e.Model, NodeID: p.NodeID, Path: e.Path, Reason: "cold within measured demand horizon; space required by a faster queue placement"})
			for i, d := range inv.Directories {
				if d.Path == f.Directory {
					inv.Directories[i].FreeBytes += e.Identity.Size
				}
			}
			files := []DiskFile{}
			for _, x := range inv.Files {
				if x.Path != e.Path {
					files = append(files, x)
				}
			}
			inv.Files = files
		}
		start := serial[p.NodeID]
		finish := start + f.Seconds
		ready[key] = finish
		serial[p.NodeID] = finish
		actions = append(actions, Action{Kind: "fetch", Model: p.Model, NodeID: p.NodeID, To: p.ID, Path: diskReportedJoin(f.Directory, f.Name), Start: start, Finish: finish, Fetch: &f, Reason: "fetch plus measured load and run time improves predicted queue finish"})
		for i, d := range inv.Directories {
			if d.Path == f.Directory {
				inv.Directories[i].FreeBytes -= remaining
			}
		}
		inventories[p.NodeID] = inv
	}
	return ready, actions, true
}

// AttachDisk requires node-specific reachability and throughput evidence.
func AttachDisk(s Snapshot) Snapshot {
	inventories := map[string]DiskInventory{}
	for _, inv := range s.Disks {
		inventories[inv.NodeID] = inv
	}
	out := []Placement{}
	for _, p := range s.Candidates {
		inv, known := inventories[p.NodeID]
		// A node with no configured model directories reports an empty inventory:
		// that is "unknown", not "absent" (it removed every on-demand instance).
		if known && len(inv.Directories) == 0 && len(inv.Files) == 0 {
			known = false
		}
		if !known || selectedCurrent(s, p) || p.RuntimeClass != "" {
			out = append(out, p)
			continue
		}
		local := false
		for _, f := range inv.Files {
			if f.Model == p.Model {
				local = true
			}
		}
		if local {
			p.Fetch = nil
			out = append(out, p)
			continue
		}
		var best *DiskFetch
		rate := inv.Throughput
		if rate.Mean <= 0 && positive(inv.BytesPerSecond) {
			// Older scalar reports have no scatter statistics; retain explicit uncertainty.
			rate = capability.Distribution{Mean: inv.BytesPerSecond, Spread: inv.BytesPerSecond}
		}
		if positive(rate.Mean) {
			for _, src := range inv.Sources {
				if !src.Reachable {
					continue
				}
				for _, file := range src.Files {
					if file.Model != p.Model || file.Identity.Size <= 0 || file.Identity.SHA256 == "" {
						continue
					}
					for _, dir := range inv.Directories {
						if dir.InventoryOnly {
							continue
						}
						f := DiskFetch{NodeID: p.NodeID, Model: p.Model, SourceID: src.ID, SourcePath: file.Path, Directory: dir.Path, Name: diskReportedBase(file.Path), Identity: file.Identity, Seconds: float64(file.Identity.Size) * rate.InverseMean()}
						remaining := file.Identity.Size
						for _, c := range inv.Copies {
							if c.Fetch.Model == f.Model && c.Fetch.Identity == f.Identity && c.Fetch.Directory == f.Directory && (c.State == "copying" || c.State == "paused") {
								remaining = max(0, file.Identity.Size-c.Bytes)
								f.Seconds = float64(remaining) * rate.InverseMean()
							}
						}
						f.Duration = capability.Distribution{Mean: f.Seconds, Spread: f.Seconds * math.Sqrt(rate.PredictiveVariance()) / rate.Mean}
						if _, ok := DiskEvictions(inv, dir.Path, remaining, map[string]bool{p.Model: true}); ok && (best == nil || f.Seconds < best.Seconds) {
							copy := f
							best = &copy
						}
					}
				}
			}
		}
		if best != nil {
			p.Fetch = best
			out = append(out, p)
		} else {
			s.Removed = append(s.Removed, CandidateRemoval{ID: p.ID, Model: p.Model, Reason: "model absent from node disk inventory and no reachable measured fetch fits"})
		}
	}
	s.Candidates = out
	return s
}

func withoutFetch(s Snapshot) Snapshot {
	out := []Placement{}
	for _, p := range s.Candidates {
		if p.Fetch == nil {
			out = append(out, p)
		}
	}
	s.Candidates = out
	return s
}

// Disk alternatives use the same partition search and expected-utility rule.
// The no-fetch optimum remains the counterfactual, so a copy cannot justify
// itself by appearing in its own baseline. No separate fixed work allowance.
func searchDisk(s Snapshot, budget int) Plan {
	s = Canonical(s)
	// A production pass has one floor over the whole snapshot. Searching the
	// no-fetch neighborhood first could spend the entire budget before any
	// fetch option is considered. Keep remains the no-fetch counterfactual.
	if s.budget != nil {
		base := Keep(withoutFetch(s))
		if s.incumbent != nil {
			base = *s.incumbent
		}
		s.incumbent = &base
		best := searchCore(s, budget)
		for _, a := range best.Actions {
			if a.Kind == "fetch" && !(modelFinish(s, best, a.Model) < modelFinish(s, base, a.Model)) {
				base.Evaluations, base.FloorCovered, base.FloorOptions = best.Evaluations, best.FloorCovered, best.FloorOptions
				base.FloorComplete, base.AlternativeEvaluated, base.BestAlternativeGain = best.FloorComplete, best.AlternativeEvaluated, best.BestAlternativeGain
				return base
			}
		}
		return best
	}
	baseline := searchCore(withoutFetch(s), budget)
	if baseline.PredictionUnknown {
		return baseline
	}
	hasFetch := false
	for _, p := range s.Candidates {
		hasFetch = hasFetch || p.Fetch != nil
	}
	if !hasFetch {
		return baseline
	}
	if budget > 0 {
		budget -= baseline.Evaluations
		if budget <= 0 {
			return baseline
		}
	}
	best := searchCore(s, budget)
	best.Evaluations += baseline.Evaluations
	if !ShouldChange(baseline, best) || !safeMoves(s, best) {
		return baseline
	}
	for _, a := range best.Actions {
		if a.Kind == "fetch" && !(modelFinish(s, best, a.Model) < modelFinish(s, baseline, a.Model)) {
			return baseline
		}
	}
	best.ExpectedGain, best.ExpectedLoss = ChangeValue(baseline, best)
	explainActions(s, baseline, &best)
	return annotateEvidence(s, best)
}

// Wire paths belong to the reporting node, which can run a different OS.
func diskReportedBase(p string) string { return path.Base(strings.ReplaceAll(p, "\\", "/")) }
func diskReportedJoin(dir, name string) string {
	if strings.Contains(dir, "\\") {
		return strings.TrimRight(dir, "\\") + "\\" + name
	}
	return path.Join(dir, name)
}
func diskReportedWithin(dir, file string) bool {
	d := path.Clean(strings.ReplaceAll(dir, "\\", "/"))
	f := path.Clean(strings.ReplaceAll(file, "\\", "/"))
	if (len(d) > 1 && d[1] == ':') || strings.HasPrefix(d, "//") {
		d = strings.ToLower(d)
		f = strings.ToLower(f)
	}
	return f != d && strings.HasPrefix(f, strings.TrimRight(d, "/")+"/")
}
