package nodeagent

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

var reservationGPUIndex = regexp.MustCompile(`(?:^|-)gpu([0-9]+)$`)

func cardReservationsPath() string {
	if path := strings.TrimSpace(os.Getenv("VRAM_CARD_RESERVATIONS_FILE")); path != "" {
		return path
	}
	return "/var/lib/vram-governor/card-reservations.json"
}

func handleCardReservationsPayload(data []byte, path string) error {
	var payload struct {
		Cards map[string]string   `json:"cards"`
		Uses  map[string][]string `json:"uses"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	if payload.Cards == nil {
		return fmt.Errorf("card reservations payload has no cards map")
	}
	return writeCardReservationsWithUses(path, payload.Cards, payload.Uses)
}

// writeCardReservations atomically replaces the durable desired-state file.
// A previous snapshot is retained for readers that encounter a transient
// primary-file read error during replacement or permission repair.
func writeCardReservations(path string, payload map[string]string) error {
	return writeCardReservationsWithUses(path, payload, nil)
}

func writeCardReservationsWithUses(path string, payload map[string]string, requestedUses map[string][]string) error {
	cards := make(map[string]string, len(payload))
	uses := make(map[string][]string, len(requestedUses))
	for id, owner := range payload {
		index := reservationGPUIndex.FindStringSubmatch(strings.TrimSpace(id))
		if len(index) != 2 {
			continue
		}
		cards["gpu"+index[1]] = strings.ToLower(strings.TrimSpace(owner))
	}
	for id, cardUses := range requestedUses {
		index := reservationGPUIndex.FindStringSubmatch(strings.TrimSpace(id))
		if len(index) == 2 {
			uses["gpu"+index[1]] = append([]string{}, cardUses...)
		}
	}
	for index, uuid := range nvidiaGPUUUIDs() {
		if owner, ok := cards["gpu"+index]; ok {
			cards[uuid] = owner
		}
		if cardUses, ok := uses["gpu"+index]; ok {
			uses[uuid] = append([]string{}, cardUses...)
		}
	}
	body, err := json.Marshal(struct {
		Cards map[string]string   `json:"cards"`
		Uses  map[string][]string `json:"uses,omitempty"`
	}{cards, uses})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return err
	}
	if prior, err := os.ReadFile(path); err == nil {
		if err := atomicWriteCardReservations(path+".previous", prior, 0640); err != nil {
			return err
		}
	}
	return atomicWriteCardReservations(path, body, 0640)
}

func nvidiaGPUUUIDs() map[string]string {
	command := exec.Command("nvidia-smi", "--query-gpu=index,uuid", "--format=csv,noheader")
	output, err := command.Output()
	if err != nil {
		return nil
	}
	result := make(map[string]string)
	for _, line := range strings.Split(string(output), "\n") {
		parts := strings.SplitN(strings.TrimSpace(line), ",", 2)
		if len(parts) != 2 {
			continue
		}
		index, uuid := strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
		if _, err := strconv.Atoi(index); err == nil && strings.HasPrefix(uuid, "GPU-") {
			result[index] = uuid
		}
	}
	return result
}

func atomicWriteCardReservations(path string, body []byte, mode os.FileMode) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".card-reservations-*.tmp")
	if err != nil {
		return err
	}
	temp := file.Name()
	defer os.Remove(temp)
	if err := file.Chmod(mode); err != nil {
		file.Close()
		return err
	}
	if _, err := file.Write(body); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temp, path); err != nil {
		return fmt.Errorf("replace card reservations: %w", err)
	}
	return nil
}

func reservedCardIDs(payload map[string]string) []string {
	var cards []string
	for id, owner := range payload {
		owner = strings.ToLower(strings.TrimSpace(owner))
		if owner != "" && owner != "none" && owner != "llm" {
			cards = append(cards, id)
		}
	}
	sort.Strings(cards)
	return cards
}
