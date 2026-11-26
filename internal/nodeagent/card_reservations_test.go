package nodeagent

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"vram-governor/internal/wsproto"
)

func TestNodeAgentCardReservationsWritesAtomicallyAndKeepsPrevious(t *testing.T) {
	path := filepath.Join(t.TempDir(), "card-reservations.json")
	if err := writeCardReservations(path, map[string]string{"node-gpu4": "mining", "node-gpu14": "llm", "bad": "mining"}); err != nil {
		t.Fatal(err)
	}
	var got struct {
		Cards map[string]string   `json:"cards"`
		Uses  map[string][]string `json:"uses"`
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &got) != nil {
		t.Fatalf("read reservation state: %v", err)
	}
	if got.Cards["gpu4"] != "mining" || got.Cards["gpu14"] != "llm" || got.Cards["bad"] != "" {
		t.Fatalf("unexpected local reservation map: %#v", got.Cards)
	}
	if err := writeCardReservationsWithUses(path, map[string]string{"gpu9": "comfy"}, map[string][]string{"gpu9": {"comfy", "mining"}}); err != nil {
		t.Fatal(err)
	}
	data, err = os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &got) != nil || got.Cards["gpu9"] != "comfy" || len(got.Uses["gpu9"]) != 2 || got.Uses["gpu9"][0] != "comfy" || got.Uses["gpu9"][1] != "mining" {
		t.Fatalf("uses reservation state=%s err=%v", data, err)
	}
	if err := writeCardReservations(path, map[string]string{"node-gpu4": "none"}); err != nil {
		t.Fatal(err)
	}
	previous, err := os.ReadFile(path + ".previous")
	if err != nil || json.Unmarshal(previous, &got) != nil || got.Cards["gpu4"] != "mining" {
		t.Fatalf("previous snapshot not retained: %s (%v)", previous, err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) == ".tmp" {
			t.Fatalf("temporary file was left behind: %s", entry.Name())
		}
	}
}

func TestNodeAgentCardReservationsHandlesPushPayload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "card-reservations.json")
	if err := handleCardReservationsPayload([]byte(`{"cards":{"gpu4":"comfy"},"uses":{"gpu4":["comfy","mining"]}}`), path); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	var got struct {
		Cards map[string]string   `json:"cards"`
		Uses  map[string][]string `json:"uses"`
	}
	if err != nil || json.Unmarshal(data, &got) != nil || got.Cards["gpu4"] != "comfy" || len(got.Uses["gpu4"]) != 2 {
		t.Fatalf("written push payload=%s err=%v", data, err)
	}
	if err := handleCardReservationsPayload([]byte(`{}`), path); err == nil {
		t.Fatal("payload without cards map was accepted")
	}
}

func TestNodeAgentCardReservationsReservedCardIDs(t *testing.T) {
	got := reservedCardIDs(map[string]string{"gpu0": "none", "gpu1": "llm", "gpu2": "mining", "gpu3": "comfy"})
	if len(got) != 2 || got[0] != "gpu2" || got[1] != "gpu3" {
		t.Fatalf("reserved cards = %#v", got)
	}
}

// The agent's ack reader hands card reservations to the durable file; an ack
// without them leaves the last copy alone (2026-11-22).
func TestNodeAgentCardReservationsFromAck(t *testing.T) {
	path := filepath.Join(t.TempDir(), "card-reservations.json")
	t.Setenv("VRAM_CARD_RESERVATIONS_FILE", path)
	ack := wsproto.AckPayload{OK: true, CardReservations: map[string]string{"gpu4": "comfy", "gpu14": "mining", "gpu11": "none"}, Uses: map[string][]string{"gpu4": {"comfy", "mining"}}}
	if err := writeCardReservationsWithUses(cardReservationsPath(), ack.CardReservations, ack.Uses); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(data), `"gpu4": "comfy"`) && !strings.Contains(string(data), `"gpu4":"comfy"`) {
		t.Fatalf("file %q err %v", data, err)
	}
	var got struct {
		Uses map[string][]string `json:"uses"`
	}
	if json.Unmarshal(data, &got) != nil || len(got.Uses["gpu4"]) != 2 {
		t.Fatalf("ack uses missing from file: %s", data)
	}
}
