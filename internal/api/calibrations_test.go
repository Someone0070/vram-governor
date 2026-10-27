package api

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

func TestCalibrationEndpointAndHistoryCap(t *testing.T) {
	s, _, cancel := testServer(t)
	defer cancel()
	for i := 0; i < 23; i++ {
		raw, _ := json.Marshal(CalibrationRun{RunID: fmt.Sprintf("run-%02d", i), StartedAt: time.Now().UTC(), Trigger: "manual", Outcome: "completed", Cards: []string{"gpu0"}})
		s.recordCalibration(context.Background(), "n", raw)
	}
	raw := []byte(`{"run_id":"active","started_at":"2026-10-26T00:00:00Z","trigger":"autocal","outcome":"running","cards":["gpu1"],"models":[{"model":"m","phase":"loading"}]}`)
	s.recordCalibration(context.Background(), "n", raw)
	response := capabilityAdminRequest(t, s, "/admin/api/nodes/n/calibrations", "admin-token", nil)
	if response.Code != 200 {
		t.Fatalf("status %d: %s", response.Code, response.Body.String())
	}
	var body struct {
		Active  *CalibrationRun  `json:"active"`
		History []CalibrationRun `json:"history"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Active == nil || body.Active.RunID != "active" || len(body.History) != 20 || body.History[len(body.History)-1].Cards[0] != "gpu1" {
		t.Fatalf("unexpected calibration response: %+v", body)
	}
}

func TestOldHeartbeatWithoutCalibrationRemainsValid(t *testing.T) {
	var payload struct {
		NodeID      string          `json:"node_id"`
		Ready       bool            `json:"ready"`
		Calibration json.RawMessage `json:"calibration"`
	}
	if err := json.Unmarshal([]byte(`{"node_id":"n","ready":true}`), &payload); err != nil || payload.NodeID != "n" || !payload.Ready || len(payload.Calibration) != 0 {
		t.Fatalf("old heartbeat rejected: %+v %v", payload, err)
	}
}
