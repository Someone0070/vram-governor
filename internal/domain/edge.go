package domain

import "encoding/json"

// EdgeDelivered records complete SSE data events accepted by the public writer.
type EdgeDelivered struct {
	Events []json.RawMessage `json:"events,omitempty"`
}
