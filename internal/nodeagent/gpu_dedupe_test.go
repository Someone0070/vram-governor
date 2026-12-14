package nodeagent

import (
	"testing"

	"vram-governor/internal/wsproto"
)

func TestAMDCardsAlreadyReportedByNvidiaSMIAreNotListedTwice(t *testing.T) {
	// 780M node: an nvidia-smi stand-in reports the iGPU, amdgpu sysfs too.
	standIn := []wsproto.AcceleratorTelemetry{{Index: 0, Name: "AMD Radeon 780M Graphics", Vendor: "nvidia"}}
	sysfs := []wsproto.AcceleratorTelemetry{{Name: "AMD Radeon (0x1900)", Vendor: "amd", PCIBusID: "0000:c5:00.0"}}
	if got := withoutReportedCards(standIn, sysfs); len(got) != 0 {
		t.Fatalf("duplicate iGPU kept: %+v", got)
	}
	// CT200: a real NVIDIA card plus a distinct AMD card stays two cards.
	nvidia := []wsproto.AcceleratorTelemetry{{Index: 0, Name: "NVIDIA GeForce RTX 4070 SUPER", Vendor: "nvidia", PCIBusID: "0000:01:00.0"}}
	amd := []wsproto.AcceleratorTelemetry{{Name: "AMD Radeon RX 6900 XT", Vendor: "amd", PCIBusID: "0000:03:00.0"}}
	if got := withoutReportedCards(nvidia, amd); len(got) != 1 {
		t.Fatalf("distinct AMD card dropped: %+v", got)
	}
	// same PCI address is the same card
	same := []wsproto.AcceleratorTelemetry{{Name: "AMD Radeon RX 6900 XT", Vendor: "amd", PCIBusID: "0000:01:00.0"}}
	if got := withoutReportedCards(nvidia, same); len(got) != 0 {
		t.Fatalf("card at an already reported PCI address kept: %+v", got)
	}
}
