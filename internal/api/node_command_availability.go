package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"

	"vram-governor/internal/wsproto"
)

// Keep the shared protocol's strict register validator while allowing this
// controller to consume target-scoped command availability. Raw nested values
// retain their duplicate-field checks at the normal protocol boundary.
func decodeNodeCommandRegistration(body []byte) (wsproto.RegisterPayload, []string, []string, error) {
	var reg wsproto.RegisterPayload
	decoder := json.NewDecoder(bytes.NewReader(body))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return reg, nil, nil, fmt.Errorf("register payload must be an object")
	}
	fields := make(map[string]json.RawMessage)
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return reg, nil, nil, err
		}
		key, ok := keyToken.(string)
		if !ok {
			return reg, nil, nil, fmt.Errorf("invalid register key")
		}
		if _, exists := fields[key]; exists {
			return reg, nil, nil, fmt.Errorf("duplicate register field %s", key)
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return reg, nil, nil, err
		}
		fields[key] = raw
	}
	if _, err := decoder.Token(); err != nil {
		return reg, nil, nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return reg, nil, nil, fmt.Errorf("trailing register data")
	}
	var targets, accelerators []string
	for key, destination := range map[string]*[]string{"unavailable_targets": &targets, "unavailable_accelerators": &accelerators} {
		if raw, ok := fields[key]; ok {
			if err := json.Unmarshal(raw, destination); err != nil {
				return reg, nil, nil, err
			}
			delete(fields, key)
		}
	}
	canonical, err := json.Marshal(fields)
	if err != nil {
		return reg, nil, nil, err
	}
	err = json.Unmarshal(canonical, &reg)
	return reg, targets, accelerators, err
}
