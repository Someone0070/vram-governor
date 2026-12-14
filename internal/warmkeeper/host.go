package warmkeeper

import (
	"encoding/json"
	"fmt"
	"os"
	"time"
)

const DefaultHostMeminfoPath = "/run/host-meminfo/meminfo.json"
const hostMaxAge = 10 * time.Second

// HostMemory is the host exporter's wire format. Every size is in bytes.
type HostMemory struct {
	Updated      time.Time `json:"updated"`
	MemTotal     int64     `json:"mem_total_bytes"`
	MemAvailable int64     `json:"mem_available_bytes"`
	ARCSize      int64     `json:"arc_size_bytes"`
	ARCMin       int64     `json:"arc_c_min_bytes"`
}

// HostBudgetParts retains sampled terms, including the pin count at sampling
// time (which can exceed the live pin count after releases in the same tick).
type HostBudgetParts struct {
	Path            string    `json:"path"`
	Fresh           bool      `json:"fresh"`
	Updated         time.Time `json:"updated"`
	MemTotal        int64     `json:"mem_total_bytes"`
	MemAvailable    int64     `json:"mem_available_bytes"`
	CurrentPinned   int64     `json:"current_pinned_bytes"`
	ARCSize         int64     `json:"arc_size_bytes"`
	ARCMin          int64     `json:"arc_c_min_bytes"`
	ARCReclaimable  int64     `json:"arc_reclaimable_bytes"`
	SafetyFloor     int64     `json:"safety_floor_bytes"`
	ParkedKV        int64     `json:"parked_kv_bytes"`
	FallbackReserve int64     `json:"fallback_reserve_bytes"`
	FallbackReason  string    `json:"fallback_reason,omitempty"`
	Budget          int64     `json:"budget_bytes"`
}

func readHostMemory(path string, now time.Time) (HostMemory, error) {
	var sample HostMemory
	// Open once: an atomic rename must not mix metadata and content.
	f, err := os.Open(path)
	if err != nil {
		return sample, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return sample, err
	}
	if now.Sub(info.ModTime()) > hostMaxAge {
		return sample, fmt.Errorf("host memory file older than %s", hostMaxAge)
	}
	if err := json.NewDecoder(f).Decode(&sample); err != nil {
		return sample, err
	}
	if sample.Updated.IsZero() || now.Sub(sample.Updated) > hostMaxAge || sample.Updated.After(now.Add(2*time.Second)) {
		return sample, fmt.Errorf("host memory sample stale or invalid timestamp")
	}
	if sample.MemTotal <= 0 || sample.MemAvailable < 0 || sample.MemAvailable > sample.MemTotal || sample.ARCSize < 0 || sample.ARCMin < 0 || sample.ARCSize > sample.MemTotal || sample.ARCMin > sample.MemTotal {
		return sample, fmt.Errorf("invalid host memory sizes")
	}
	return sample, nil
}

func (k *Keeper) hostBudget(containerBudget, pinned, parked int64) HostBudgetParts {
	parts := HostBudgetParts{Path: k.cfg.HostMeminfoPath, CurrentPinned: pinned, ParkedKV: parked}
	sample, err := k.hostMem()
	if err != nil {
		parts.FallbackReserve = k.cfg.HostReserveBytes
		parts.FallbackReason = err.Error()
		parts.Budget = max(0, containerBudget-parts.FallbackReserve)
		if !k.hostFallbackLogged {
			k.log.Warn("host memory unavailable; using conservative reserve", "path", parts.Path, "reserve_bytes", parts.FallbackReserve, "err", err)
			k.hostFallbackLogged = true
		}
		return parts
	}
	parts.Fresh, parts.Updated = true, sample.Updated
	parts.MemTotal, parts.MemAvailable = sample.MemTotal, sample.MemAvailable
	parts.ARCSize, parts.ARCMin = sample.ARCSize, sample.ARCMin
	parts.ARCReclaimable = max(0, sample.ARCSize-sample.ARCMin)
	// Divide first to avoid overflow; round fractional 6% up to a byte.
	// Prompt caches and parked KV grow by gigabytes between ticks, and ZFS ARC
	// shrinks slowly: 8 GiB / 6% left the host at 5 GiB free on 2026-10-20.
	parts.SafetyFloor = max(int64(16<<30), sample.MemTotal/100*12+(sample.MemTotal%100*12+99)/100)
	available := sample.MemAvailable + parts.ARCReclaimable
	parts.Budget = max(0, available+pinned-parts.SafetyFloor-parked)
	return parts
}

// Recheck at admission and during chunked mlock, so a long pin cannot keep
// using an expired or shrinking host snapshot.
func (k *Keeper) hostAdmission(extra int64) bool {
	room, safe := k.hostRoom()
	return safe && extra <= room
}

func (k *Keeper) hostRoom() (int64, bool) {
	available, err := k.memAvail()
	if err != nil {
		return 0, false
	}
	total, err := k.memTotal()
	if err != nil {
		return 0, false
	}
	budget, _ := MeasuredBudget(total, available, k.pinnedBytes(), k.parts.ParkedKV, k.cfg.FloorBytes)
	host := k.hostBudget(budget, k.pinnedBytes(), k.parts.ParkedKV)
	return host.Budget - k.pinnedBytes(), !host.Fresh || host.MemAvailable >= host.SafetyFloor
}
