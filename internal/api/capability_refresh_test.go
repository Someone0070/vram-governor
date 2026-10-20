package api

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"vram-governor/internal/domain"
	"vram-governor/internal/wsproto"
)

func TestCapabilityRefreshIndependentAdaptersAndLogChanges(t *testing.T) {
	srv, manager, cancel := testServer(t)
	defer cancel()
	var logs bytes.Buffer
	srv.log = slog.New(slog.NewTextHandler(&logs, nil))
	ads := []wsproto.AdapterAdvertisement{
		{ID: "bad", Adapter: "llamacpp", Endpoint: "http://runtime", MaxAcceleratorsPerWorkload: 3},
		{ID: "one", Adapter: "llamacpp", Endpoint: "http://one", AcceleratorIndex: 1},
		{ID: "two", Adapter: "llamacpp", Endpoint: "http://two", AcceleratorIndex: 2},
	}
	apply := func() {
		t.Helper()
		if err := srv.registerAdapterAdvertisementsWithDefaults("cmp170", ads, domain.CapabilityContractVersion, domain.ResidencyCapabilities{}, domain.CapacityBudget{}, 1); err != nil {
			t.Fatal(err)
		}
	}
	apply()
	apply()
	valid, invalid := 0, 0
	for _, target := range manager.Targets() {
		switch target.ID {
		case "cmp170-one", "cmp170-two":
			if !target.Enabled || target.CapabilityError != "" {
				t.Fatalf("valid target not updated: %+v", target)
			}
			valid++
		case "cmp170-bad":
			if target.Enabled || !strings.Contains(target.CapabilityError, "exceeds inherited ceiling 1") {
				t.Fatalf("missing validation reason: %+v", target)
			}
			invalid++
		}
	}
	if valid != 2 || invalid != 1 {
		t.Fatalf("valid=%d unavailable=%d", valid, invalid)
	}
	if n := strings.Count(logs.String(), "adapter capability unavailable"); n != 1 {
		t.Fatalf("repeated validation log: %s", logs.String())
	}
	ads[0].MaxAcceleratorsPerWorkload = 2
	apply()
	if n := strings.Count(logs.String(), "adapter capability unavailable"); n != 2 {
		t.Fatalf("changed error not logged: %s", logs.String())
	}
	ads[0].MaxAcceleratorsPerWorkload = 1
	apply()
	for _, target := range manager.Targets() {
		if target.ID == "cmp170-bad" && (!target.Enabled || target.CapabilityError != "") {
			t.Fatalf("valid refresh did not recover: %+v", target)
		}
	}
}
