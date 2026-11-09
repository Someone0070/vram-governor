package nodeagent

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"

	"github.com/coder/websocket"
	"vram-governor/internal/wsproto"
)

// The controller acknowledges the exact marker token after closing admission
// and checking recent and queued work. Both files live in a directory the
// agent's user owns: the systemd unit (ProtectSystem=strict, writable only
// /var/lib/vram-governor) made /run read-only, and a root-only marker was
// unreadable, so on bare metal no fence was ever acknowledged (USB worker,
// 2026-11-09). Containers ignore that sandbox, which hid it on CT200.
func calibrationMarker() string {
	if path := os.Getenv("VRAM_LLAMA_MAINTENANCE_FILE"); path != "" {
		return path
	}
	return "/var/lib/vram-governor/calibration/fence"
}

type calibrationHeartbeat struct {
	wsproto.HeartbeatPayload
	UnavailableTargets      []string `json:"unavailable_targets"`
	UnavailableAccelerators []string `json:"unavailable_accelerators"`
	CalibrationToken        *string  `json:"calibration_token"`
	CalibrationIdleSeconds  int      `json:"calibration_idle_seconds"`
	CalibrationGranted      bool     `json:"calibration_granted"`
}

func calibrationProgress() json.RawMessage {
	path := os.Getenv("VRAM_CALIBRATION_PROGRESS_FILE")
	if path == "" {
		path = "/run/vram-governor/calibration.json"
	}
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 || len(data) > 1<<20 || !json.Valid(data) {
		return nil
	}
	return json.RawMessage(data)
}

func sendCalibrationHeartbeat(ctx context.Context, conn *websocket.Conn, nodeID string, ready bool, availability ...commandAvailability) error {
	data, err := os.ReadFile(calibrationMarker())
	token := ""
	seconds := 3600 // vram-llama-autocal.timer runs hourly
	if err == nil {
		var marker struct {
			Token       string `json:"token"`
			IdleSeconds int    `json:"idle_seconds"`
		}
		if json.Unmarshal(data, &marker) == nil && strings.TrimSpace(marker.Token) != "" {
			token = marker.Token
			if marker.IdleSeconds > 0 {
				seconds = marker.IdleSeconds
			}
		} else {
			token = "invalid-maintenance-marker"
		}
	} else if !os.IsNotExist(err) {
		token = "unreadable-maintenance-marker"
	}
	ack, _ := os.ReadFile(calibrationMarker() + ".ack")
	granted := token != "" && string(ack) == token
	var blocked commandAvailability
	if len(availability) > 0 {
		blocked = availability[0]
	}
	return sendEnvelope(ctx, conn, wsproto.MsgHeartbeat, calibrationHeartbeat{UnavailableTargets: blocked.Targets, UnavailableAccelerators: blocked.Accelerators, HeartbeatPayload: wsproto.HeartbeatPayload{NodeID: nodeID, Ready: ready, Calibration: calibrationProgress()}, CalibrationToken: &token, CalibrationIdleSeconds: seconds, CalibrationGranted: granted})
}

func recordCalibrationAck(payload []byte) {
	var ack wsproto.AckPayload
	if json.Unmarshal(payload, &ack) != nil || !ack.OK || !strings.HasPrefix(ack.Message, "calibration:") {
		return
	}
	token := strings.TrimPrefix(ack.Message, "calibration:")
	data, err := os.ReadFile(calibrationMarker())
	if err != nil {
		return
	}
	var marker struct {
		Token string `json:"token"`
	}
	if json.Unmarshal(data, &marker) != nil || marker.Token != token {
		return
	}
	// 0640: autocal (root) and the GPU filler read it
	if err := os.WriteFile(calibrationMarker()+".ack", []byte(token), 0640); err != nil {
		slog.Warn("calibration fence acknowledgement could not be written", "path", calibrationMarker()+".ack", "error", err)
	}
}
