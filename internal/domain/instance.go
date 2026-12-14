package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"vram-governor/internal/capability"
)

// Card order binds tensor weights to runtime devices.
type InstanceSpec struct {
	NodeID           string            `json:"node_id"`
	ModelID          string            `json:"model_id"`
	ModelPath        string            `json:"model_path,omitempty"`
	Cards            []string          `json:"cards"`
	Devices          []string          `json:"devices,omitempty"`
	TensorSplit      []float64         `json:"tensor_split,omitempty"`
	Context          int               `json:"context"`
	Slots            int               `json:"slots"`
	MTP              bool              `json:"mtp"`
	DraftFlags       map[string]string `json:"draft_flags,omitempty"`
	CacheTypeK       string            `json:"cache_type_k,omitempty"`
	CacheTypeV       string            `json:"cache_type_v,omitempty"`
	FlashAttention   string            `json:"flash_attention,omitempty"`
	ExtraArgs        map[string]string `json:"extra_args,omitempty"`
	MaxRequestTokens int               `json:"max_request_tokens,omitempty"`
	Probe            bool              `json:"probe,omitempty"`
}

func (s InstanceSpec) Hash() string {
	b, _ := json.Marshal(s)
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}
func (s InstanceSpec) InstanceID(generation uint64) string {
	return s.Hash()[:24] + "-" + strconv.FormatUint(generation, 10)
}
func (s InstanceSpec) Validate(resolved bool) error {
	if s.NodeID == "" || s.ModelID == "" || strings.ContainsAny(s.NodeID+s.ModelID, "\x00\r\n") || len(s.Cards) == 0 || s.Context <= 0 || s.Slots <= 0 || s.Slots > s.Context {
		return fmt.Errorf("node_id, model_id, cards, positive context and slots required")
	}
	if s.MaxRequestTokens < 0 || s.MaxRequestTokens > s.Context {
		return fmt.Errorf("max_request_tokens exceeds context")
	}
	seen := map[string]bool{}
	for _, c := range s.Cards {
		if !strings.HasPrefix(c, s.NodeID+"-gpu") || seen[c] {
			return fmt.Errorf("invalid or duplicate card %q", c)
		}
		n, e := strconv.Atoi(strings.TrimPrefix(c, s.NodeID+"-gpu"))
		if e != nil || n < 0 {
			return fmt.Errorf("invalid card %q", c)
		}
		seen[c] = true
	}
	if len(s.Devices) != 0 && len(s.Devices) != len(s.Cards) {
		return fmt.Errorf("devices must match ordered cards")
	}
	seen = map[string]bool{}
	for _, d := range s.Devices {
		if d == "" || strings.ContainsAny(d, ",\x00\r\n") || strings.HasPrefix(d, "-") || seen[d] {
			return fmt.Errorf("invalid or duplicate device")
		}
		seen[d] = true
	}
	if len(s.TensorSplit) != 0 && len(s.TensorSplit) != len(s.Cards) {
		return fmt.Errorf("tensor_split must match ordered cards")
	}
	total := 0.0
	for _, v := range s.TensorSplit {
		if v <= 0 || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("tensor weights must be finite and positive")
		}
		total += v
	}
	if math.IsInf(total, 0) {
		return fmt.Errorf("tensor weights overflow")
	}
	for _, v := range []string{s.CacheTypeK, s.CacheTypeV} {
		if v != "" && v != "f16" && v != "f32" && v != "bf16" && v != "q8_0" && v != "q4_0" && v != "q4_1" && v != "q5_0" && v != "q5_1" && v != "iq4_nl" {
			return fmt.Errorf("unsupported cache type")
		}
	}
	if s.FlashAttention != "" && s.FlashAttention != "on" && s.FlashAttention != "off" && s.FlashAttention != "auto" {
		return fmt.Errorf("flash_attention must be on, off, or auto")
	}
	for k, v := range s.ExtraArgs {
		switch k {
		case "batch-size", "ubatch-size", "threads", "threads-batch":
			n, e := strconv.Atoi(v)
			if e != nil || n <= 0 {
				return fmt.Errorf("%s must be positive", k)
			}
		case "swa-full", "kv-unified":
			if v != "true" && v != "false" {
				return fmt.Errorf("%s must be boolean", k)
			}
		default:
			return fmt.Errorf("extra argument %q is not allowlisted", k)
		}
	}
	for k, v := range s.DraftFlags {
		if !s.MTP {
			return fmt.Errorf("draft flags require mtp")
		}
		switch k {
		case "spec-type":
			if v != "draft-mtp" {
				return fmt.Errorf("only draft-mtp is supported")
			}
		case "spec-draft-n-max", "spec-draft-n-min":
			n, e := strconv.Atoi(v)
			if e != nil || n < 0 || n > 64 {
				return fmt.Errorf("invalid draft bound")
			}
		default:
			return fmt.Errorf("draft flag %q is not allowlisted", k)
		}
	}
	if resolved && (s.ModelPath == "" || len(s.Devices) != len(s.Cards) || len(s.TensorSplit) != len(s.Cards)) {
		return fmt.Errorf("instance spec is unresolved")
	}
	return nil
}
func (s InstanceSpec) CapabilityConfig() capability.Config {
	flags := map[string]string{"spec-type": "none", "cache-type-k": s.CacheTypeK, "cache-type-v": s.CacheTypeV, "flash-attn": s.FlashAttention, "n-gpu-layers": "999"}
	if s.MTP {
		flags["spec-type"] = "draft-mtp"
	}
	for k, v := range s.DraftFlags {
		flags[k] = v
	}
	for k, v := range s.ExtraArgs {
		if k == "swa-full" || k == "kv-unified" {
			flags[k] = v
		}
	}
	split := make([]string, len(s.TensorSplit))
	for i, v := range s.TensorSplit {
		split[i] = strconv.FormatFloat(v, 'g', -1, 64)
	}
	return capability.Config{Context: s.Context, Slots: s.Slots, Flags: flags, Devices: append([]string(nil), s.Devices...), TensorSplit: strings.Join(split, ",")}
}

type ModelInstance struct {
	AgentRevision uint64             `json:"agent_revision,omitempty"`
	ID            string             `json:"id"`
	Generation    uint64             `json:"generation"`
	Revision      uint64             `json:"revision"`
	Spec          InstanceSpec       `json:"spec"`
	NodeID        string             `json:"node_id"`
	State         string             `json:"state"`
	DesiredState  string             `json:"desired_state"`
	CreatedAt     time.Time          `json:"created_at"`
	UpdatedAt     time.Time          `json:"updated_at"`
	LastError     string             `json:"last_error,omitempty"`
	Port          int                `json:"port,omitempty"`
	TargetID      string             `json:"target_id"`
	MemoryMiB     map[string]float64 `json:"memory_mib,omitempty"`
}
type InstanceReport struct {
	Revision   uint64             `json:"revision"`
	ID         string             `json:"id"`
	Generation uint64             `json:"generation"`
	Spec       InstanceSpec       `json:"spec"`
	State      string             `json:"state"`
	PID        int                `json:"pid"`
	StartTime  uint64             `json:"start_time"`
	Port       int                `json:"port"`
	Endpoint   string             `json:"endpoint,omitempty"`
	LastError  string             `json:"last_error,omitempty"`
	MemoryMiB  map[string]float64 `json:"memory_mib,omitempty"`
}
type ResolvedInstance struct {
	Spec           InstanceSpec        `json:"spec"`
	Identity       capability.Identity `json:"identity"`
	FreeMiB        map[string]float64  `json:"free_mib"`
	TrainedContext int                 `json:"trained_context,omitempty"`
}
