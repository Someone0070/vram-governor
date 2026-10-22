// Package capability fits measured runtime costs without making placement decisions.
package capability

import (
	"encoding/json"
	"sort"
	"strings"
	"time"
)

type File struct {
	Path    string `json:"path"`
	Size    int64  `json:"size"`
	MTimeNS int64  `json:"mtime_ns"`
}
type Identity struct {
	GGUF   File  `json:"gguf"`
	MMProj *File `json:"mmproj,omitempty"`
}

func (i Identity) Key() string { b, _ := json.Marshal(i); return string(b) }
func CardKey(cards []string) string {
	c := append([]string(nil), cards...)
	sort.Strings(c)
	out := c[:0]
	for _, card := range c {
		if len(out) == 0 || out[len(out)-1] != card {
			out = append(out, card)
		}
	}
	return strings.Join(out, ";")
}

type Config struct {
	Context int `json:"context"`
	Slots   int `json:"slots"`
	// Absent flags remain unknown rather than acquiring runtime defaults.
	Flags       map[string]string `json:"flags"`
	Devices     []string          `json:"devices,omitempty"`
	TensorSplit string            `json:"tensor_split,omitempty"`
}

func normalizeCapabilityBool(value string) string {
	switch strings.ToLower(value) {
	case "1", "on", "true", "yes":
		return "true"
	case "0", "off", "false", "no":
		return "false"
	}
	return value
}
func (c Config) MTPState() string {
	if v, ok := c.Flags["mtp"]; ok {
		return normalizeCapabilityBool(v)
	}
	if v, ok := c.Flags["spec-type"]; ok {
		if v == "none" || v == "off" {
			return "false"
		}
		return "true"
	}
	if v, ok := c.Flags["model-draft"]; ok && v != "" {
		return "true"
	}
	return "unknown"
}
func (c Config) FlagKey() string {
	flags := map[string]string{}
	for k, v := range c.Flags {
		switch k {
		case "mtp", "swa-full", "flash-attn", "kv-unified":
			v = normalizeCapabilityBool(v)
		}
		flags[k] = v
	}
	b, _ := json.Marshal(struct {
		Flags   map[string]string
		Devices []string
		Split   string
	}{flags, c.Devices, c.TensorSplit})
	return string(b)
}

type Buffers struct {
	Model   float64 `json:"model"`
	KV      float64 `json:"kv"`
	SWAKV   float64 `json:"swa_kv"`
	RS      float64 `json:"rs"`
	Compute float64 `json:"compute"`
	Output  float64 `json:"output"`
}

func (b Buffers) Total() float64 { return b.Model + b.KV + b.SWAKV + b.RS + b.Compute + b.Output }

type LoadObservation struct {
	NodeID             string             `json:"node_id"`
	TargetID           string             `json:"target_id"`
	Model              string             `json:"model"`
	Identity           Identity           `json:"identity"`
	BuildID            string             `json:"build_id,omitempty"`
	Cards              []string           `json:"cards"`
	DeviceAccelerators map[string]string  `json:"device_accelerators,omitempty"`
	TelemetryAt        time.Time          `json:"telemetry_at,omitempty"`
	Config             Config             `json:"config"`
	Buffers            map[string]Buffers `json:"buffers"`
	FreeMiB            map[string]float64 `json:"free_mib"`
	StartedAt          time.Time          `json:"started_at"`
	FinishedAt         time.Time          `json:"finished_at"`
	WallSeconds        float64            `json:"wall_seconds"`
	CacheFraction      *float64           `json:"cache_fraction,omitempty"`
	Tier               string             `json:"tier"`
	Outcome            string             `json:"outcome"`
	Error              string             `json:"error,omitempty"`
	OOM                bool               `json:"oom"`
	Incomplete         []string           `json:"incomplete,omitempty"`
	Source             string             `json:"source"`
	Calibration        json.RawMessage    `json:"calibration,omitempty"`
	MemoryIncomplete   bool               `json:"memory_incomplete,omitempty"`
}
type SpeedObservation struct {
	Model       string  `json:"model"`
	TargetID    string  `json:"target_id"`
	Concurrency int     `json:"concurrency"`
	PromptTPS   float64 `json:"prompt_tps"`
	DecodeTPS   float64 `json:"decode_tps"`
	Learned     bool    `json:"learned"`
	Curve       bool    `json:"curve"`
	// Duration forecasts are captured before this finished request is added to
	// capability evidence. Zero means no forecast was available.
	PredictedSeconds float64 `json:"predicted_seconds,omitempty"`
	ActualSeconds    float64 `json:"actual_seconds,omitempty"`
}
type DevicePrediction struct {
	Distribution Distribution `json:"distribution"`
	MiB          float64      `json:"mib"`
	Fits         bool         `json:"fits"`
	Known        bool         `json:"known"`
	Confidence   float64      `json:"confidence"`
}
type Prediction struct {
	Devices    map[string]DevicePrediction `json:"devices"`
	Fits       bool                        `json:"fits"`
	Known      bool                        `json:"known"`
	Confidence float64                     `json:"confidence"`
}
type DeviceScore struct {
	PredictedMiB float64 `json:"predicted_mib"`
	ActualMiB    float64 `json:"actual_mib"`
	AbsoluteMiB  float64 `json:"absolute_mib"`
	ErrorPercent float64 `json:"error_percent"`
}
type Score struct {
	Prediction Prediction             `json:"prediction"`
	Devices    map[string]DeviceScore `json:"devices"`
	ActualFits bool                   `json:"actual_fits"`
	Correct    bool                   `json:"correct"`
	Scored     bool                   `json:"scored"`
}

// Record is an append-only load, finished-job speed, or live throughput sample.
type Record struct {
	Sequence int64             `json:"sequence"`
	ID       string            `json:"id"`
	At       time.Time         `json:"at"`
	Kind     string            `json:"kind"`
	Load     *LoadObservation  `json:"load,omitempty"`
	Speed    *SpeedObservation `json:"speed,omitempty"`
	Score    *Score            `json:"score,omitempty"`
}
