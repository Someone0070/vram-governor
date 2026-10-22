package nodeagent

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
)

func supportedCommandStateVersion(version int) bool {
	return version == 1 || version == commandStateVersion
}

// Verify the bytes the writer hashed, before decoding interface values. Compact
// reverses MarshalIndent without changing numbers, object order or string escapes.
// V1 re-marshaled decoded results, rounding large integers and sorting nested
// structs as maps. The on-disk v1 bytes still carry the correct original hash.
func decodeCommandState(body []byte) (commandStateEnvelope, error) {
	var wire struct {
		Version  int             `json:"version"`
		Checksum string          `json:"checksum"`
		State    json.RawMessage `json:"state"`
	}
	var envelope commandStateEnvelope
	if err := json.Unmarshal(body, &wire); err != nil {
		return envelope, err
	}
	if !supportedCommandStateVersion(wire.Version) || wire.Checksum == "" {
		return envelope, errors.New("unsupported command state envelope")
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, wire.State); err != nil {
		return envelope, err
	}
	sum := sha256.Sum256(compact.Bytes())
	if !strings.EqualFold(wire.Checksum, hex.EncodeToString(sum[:])) {
		return envelope, errors.New("command state checksum mismatch")
	}
	// Keep typed validation, including strict command result fields.
	if err := json.Unmarshal(body, &envelope); err != nil {
		return envelope, err
	}
	if envelope.State.Results == nil {
		return envelope, errors.New("command state results missing")
	}
	var state struct {
		Results map[string]struct {
			Result json.RawMessage `json:"result"`
		} `json:"results"`
	}
	if err := json.Unmarshal(wire.State, &state); err != nil {
		return envelope, err
	}
	for key, row := range state.Results {
		if len(row.Result) == 0 || string(row.Result) == "null" {
			continue
		}
		decoder := json.NewDecoder(bytes.NewReader(row.Result))
		decoder.UseNumber()
		var result map[string]any
		if err := decoder.Decode(&result); err != nil {
			return envelope, err
		}
		value := envelope.State.Results[key]
		value.Result = restoreStateNumbers(result).(map[string]any)
		envelope.State.Results[key] = value
	}
	return envelope, nil
}

// Small numbers retain their existing API type; large integers must survive
// replay and the next save without the float64 precision loss.
func restoreStateNumbers(value any) any {
	switch v := value.(type) {
	case json.Number:
		if n, err := v.Int64(); err != nil || n > 1<<53 || n < -(1<<53) {
			return v
		}
		if n, err := v.Float64(); err == nil {
			return n
		}
		return v
	case map[string]any:
		for k, item := range v {
			v[k] = restoreStateNumbers(item)
		}
	case []any:
		for i, item := range v {
			v[i] = restoreStateNumbers(item)
		}
	}
	return value
}

// RecoverCommandState is an offline operator action. Stop the service first.
// It opens no controller connection and performs no runtime mutation.
func RecoverCommandState(cfg *Config, log *slog.Logger, epoch string) error {
	if strings.TrimSpace(epoch) == "" {
		return errors.New("a new recovery epoch is required")
	}
	p := newCommandProcessor(cfg, log)
	if p.recoveryMarker == nil {
		return errors.New("recovery marker is required")
	}
	// Preserve a valid ledger quarantined by the v1 checksum bug. Truly corrupt
	// bytes remain archived; the explicit recovery transaction clears claims.
	if body, err := os.ReadFile(cfg.CommandStatePath + ".corrupt"); err == nil {
		if _, err := decodeCommandState(body); err == nil {
			if _, primaryErr := os.Stat(cfg.CommandStatePath); errors.Is(primaryErr, os.ErrNotExist) {
				p.readState = func(string) ([]byte, error) { return body, nil }
				p.load()
				p.readState = os.ReadFile
			}
		}
	}
	return p.RecoverCommandState(epoch)
}
