package planner

import (
	"fmt"
	"math"
	"path"
	"sort"
	"strings"
	"time"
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
	ControlError    string          `json:"control_error,omitempty"`
	NodeID          string          `json:"node_id"`
	At              time.Time       `json:"at"`
	Files           []DiskFile      `json:"files"`
	Directories     []DiskDirectory `json:"directories"`
	Sources         []DiskSource    `json:"sources"`
	Copies          []DiskCopy      `json:"copies"`
	BytesPerSecond  float64         `json:"bytes_per_second"`
	InstanceGateway bool            `json:"instance_gateway"`
}
type DiskFetch struct {
	NodeID     string       `json:"node_id"`
	Model      string       `json:"model"`
	SourceID   string       `json:"source_id"`
	SourcePath string       `json:"source_path"`
	Directory  string       `json:"directory"`
	Name       string       `json:"name"`
	Identity   DiskIdentity `json:"identity"`
	Seconds    float64      `json:"seconds"`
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
	counts := map[string]int{}
	for _, f := range inv.Files {
		counts[f.Model]++
	}
	cold := []DiskFile{}
	for _, f := range inv.Files {
		if !diskReportedWithin(directory, f.Path) || f.Directory != directory || !f.Managed || f.Loaded || f.Pinned || f.DemandWithinHorizon || demand[f.Model] || (f.Advertised && counts[f.Model] <= 1) {
			continue
		}
		cold = append(cold, f)
	}
	sort.Slice(cold, func(i, j int) bool {
		if cold[i].LastUsed.Equal(cold[j].LastUsed) {
			return cold[i].Path < cold[j].Path
		}
		return cold[i].LastUsed.Before(cold[j].LastUsed)
	})
	out := []DiskFile{}
	for _, f := range cold {
		if needed <= free {
			break
		}
		if f.Advertised && counts[f.Model] <= 1 {
			continue
		}
		out = append(out, f)
		counts[f.Model]--
		free += f.Identity.Size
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
		if !ok || !positive(f.Seconds) || f.Identity.Size <= 0 {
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
		if positive(inv.BytesPerSecond) {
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
						f := DiskFetch{NodeID: p.NodeID, Model: p.Model, SourceID: src.ID, SourcePath: file.Path, Directory: dir.Path, Name: diskReportedBase(file.Path), Identity: file.Identity, Seconds: float64(file.Identity.Size) / inv.BytesPerSecond}
						remaining := file.Identity.Size
						for _, c := range inv.Copies {
							if c.Fetch.Model == f.Model && c.Fetch.Identity == f.Identity && c.Fetch.Directory == f.Directory && (c.State == "copying" || c.State == "paused") {
								remaining = max(0, file.Identity.Size-c.Bytes)
								f.Seconds = math.Max(0.001, float64(remaining)/inv.BytesPerSecond)
							}
						}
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

func searchDisk(s Snapshot, budget int) Plan {
	s = Canonical(s)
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
	best := searchCore(s, budget)
	// Additional copies serve queued work while the original runs undisturbed.
	assignment := map[string]string{}
	placements := map[string]Placement{}
	for _, p := range append(append([]Placement{}, s.Placements...), s.Candidates...) {
		placements[p.ID+"/"+p.Model] = p
	}
	for _, a := range baseline.Assignments {
		assignment[a.JobID] = a.PlacementID
	}
	eval := func(assigned map[string]string) Plan {
		gs := []group{}
		chosen := []Placement{}
		index := map[string]int{}
		for _, j := range s.Jobs {
			key := assigned[j.ID] + "/" + j.Model
			i, ok := index[key]
			if !ok {
				i = len(gs)
				index[key] = i
				gs = append(gs, group{model: j.Model})
				chosen = append(chosen, placements[key])
			}
			gs[i].jobs = append(gs[i].jobs, j)
		}
		for i, p := range chosen {
			if p.ID != "" && !valid(s, p, gs[i].jobs) {
				return Plan{Unplaced: []string{"invalid-disk-group"}, Makespan: math.Inf(1)}
			}
		}
		return evaluate(s, gs, chosen)
	}
	current := baseline
	limit := budget
	if limit <= 0 {
		limit = 2000
	}
	evaluations := 0
	for _, j := range s.Jobs {
		if j.Running {
			continue
		}
		for _, p := range s.Candidates {
			if evaluations >= limit {
				break
			}
			if p.Model != j.Model || !valid(s, p, []Job{j}) {
				continue
			}
			trial := map[string]string{}
			for k, v := range assignment {
				trial[k] = v
			}
			trial[j.ID] = p.ID
			plan := eval(trial)
			evaluations++
			if better(plan, current) {
				assignment = trial
				current = plan
			}
		}
	}
	if better(current, best) {
		best = current
	}
	if len(best.Unplaced) > len(baseline.Unplaced) || (len(best.Unplaced) == len(baseline.Unplaced) && best.Makespan >= baseline.Makespan-1e-7) {
		return baseline
	}
	if !safeMoves(s, best) {
		return baseline
	}
	for _, a := range best.Actions {
		if a.Kind == "fetch" && !(modelFinish(s, best, a.Model) < modelFinish(s, baseline, a.Model)-1e-7) {
			return baseline
		}
	}
	for i := range best.Actions {
		a := &best.Actions[i]
		if a.Kind == "fetch" {
			a.Reason = fmt.Sprintf("fetch including %.3fs transfer improves queue finish %.3fs -> %.3fs", a.Finish-a.Start, baseline.Makespan, best.Makespan)
		}
	}
	best.Evaluations += evaluations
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
