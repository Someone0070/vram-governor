package wsproto

import "vram-governor/internal/planner"

// Separate optional message: controllers predating the disk tier ignore it.
const MsgDiskInventory MsgType = "disk_inventory"

type DiskInventoryPayload = planner.DiskInventory

// DiskSync is a signed desired-state command. Empty Fetches cancels all copies.
// A lease expiry also stops copies after controller loss or a kill switch.
type DiskSync struct {
	Fetches      []planner.DiskFetch `json:"fetches"`
	Evictions    []planner.DiskFile  `json:"evictions"`
	Demand       []string            `json:"demand"`
	LeaseSeconds int                 `json:"lease_seconds"`
}
