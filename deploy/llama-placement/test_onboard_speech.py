import importlib.machinery
import importlib.util
from pathlib import Path

SCRIPT = Path(__file__).with_name("vram-gpu-onboard")
loader = importlib.machinery.SourceFileLoader("vram_gpu_onboard_speech", str(SCRIPT))
spec = importlib.util.spec_from_loader(loader.name, loader)
onboard = importlib.util.module_from_spec(spec)
loader.exec_module(onboard)


def fake_cards(count):
    rows, table, cuda = [], {}, []
    for i in range(count):
        pci = f"0000:{i + 1:02x}:00.0"
        uuid = f"GPU-{i:04d}"
        rows.append((pci, "nvidia", f"Card {i}", uuid))
        table[uuid] = i
        cuda.append(pci)
    return rows, table, cuda


def test_speech_targets_and_maps_cover_two_discovered_cards():
    cards, table, cuda_pci = fake_cards(2)
    maps = onboard.speech_device_maps(cards, table, cuda_devices=cuda_pci, vulkan_devices=[])
    assert maps[0] == "gpu0=0,gpu1=1"
    targets = onboard.speech_runtime_targets({"node_id": "worker181", "node_name": "worker"}, cards, table)
    assert [target["target_id"] for target in targets] == ["worker-speech-gpu0", "worker-speech-gpu1"]
    assert [target["accelerator_id"] for target in targets] == ["worker181-gpu0", "worker181-gpu1"]


def test_ten_card_discovery_has_no_fixed_route_limit():
    cards, table, cuda_pci = fake_cards(10)
    assert len(onboard.speech_runtime_targets({"node_id": "n", "node_name": "host"}, cards, table)) == 10
    assert onboard.speech_device_maps(cards, table, cuda_devices=cuda_pci, vulkan_devices=[])[0].count(",") == 9


def test_reserved_card_is_excluded_but_no_llm_card_remains_for_speech():
    cards, table, _ = fake_cards(3)
    reserved = [{"id": "gpu1", "use": "mining"}]
    usable = [card for card in cards if not onboard.is_reserved(card, table, reserved)]
    no_llm = [{"id": "gpu2", "use": "images"}]
    llama = [card for card in usable if not onboard.is_reserved(card, table, no_llm)]
    speech = onboard.speech_runtime_targets({"node_id": "node", "node_name": "host"}, usable, table)
    assert [row["accelerator_id"] for row in speech] == ["node-gpu0", "node-gpu2"]
    assert [card[3] for card in llama] == ["GPU-0000"]


def test_runtime_target_update_is_idempotent_and_preserves_other_units():
    cards, table, _ = fake_cards(2)
    original = ("node_id: node\nruntime_targets:\n"
                "  - target_id: node-comfy\n    unit: comfy.service\n"
                "  - target_id: old-speech\n    unit: vram-governor-speech.service\n")
    updated, changed = onboard.update_speech_runtime_targets(original, {"node_id": "node", "node_name": "host"}, cards, table)
    assert changed
    assert "node-comfy" in updated and "old-speech" not in updated
    assert updated.count("vram-governor-speech.service") == 2
    again, changed_again = onboard.update_speech_runtime_targets(updated, {"node_id": "node", "node_name": "host"}, cards, table)
    assert not changed_again
    assert again == updated


def test_generated_dropin_removes_stale_fixed_cuda_mapping():
    cards, table, cuda_pci = fake_cards(2)
    generated = onboard.speech_device_dropin(cards, table, cuda_devices=cuda_pci, vulkan_devices=[])
    assert "VG_CUDA_DEVICES=gpu0=0,gpu1=1" in generated
    assert "gpu3=1" not in generated


def test_flow_style_speech_targets_are_kept_not_duplicated():
    # the worker's real agent file: inline speech targets named worker181-speech-*;
    # onboarding added usb-worker-70b54c-speech-* beside them and the agent
    # crash-looped on "multiple targets on the same card" (2026-11-22)
    cards = [("0000:01:00.0", "RTX 3090", 24576, "GPU-a"), ("0000:02:00.0", "Quadro", 24576, "GPU-b")]
    table = {"GPU-a": 3, "GPU-b": 0}
    agent_text = (
        "node_id: usb-worker-70b54c\n"
        "runtime_targets:\n"
        "  - {target_id: worker181-speech-gpu0, unit: vram-governor-speech.service, accelerator_id: usb-worker-70b54c-gpu0}\n"
        "  - {target_id: worker181-speech-gpu3, unit: vram-governor-speech.service, accelerator_id: usb-worker-70b54c-gpu3}\n"
        "next: kept\n")
    agent = {"node_id": "usb-worker-70b54c", "node_name": "usb-worker-70b54c"}
    updated, _ = onboard.update_speech_runtime_targets(agent_text, agent, cards, table)
    assert updated.count("vram-governor-speech.service") == 2, updated
    assert "worker181-speech-gpu0" in updated and "worker181-speech-gpu3" in updated
    assert "usb-worker-70b54c-speech" not in updated
    assert "next: kept" in updated


def test_new_speech_target_ids_never_start_with_the_node_id():
    cards = [("0000:01:00.0", "RTX 3090", 24576, "GPU-a")]
    targets = onboard.speech_runtime_targets({"node_id": "cmp170-node", "node_name": "cmp170-node"}, cards, {"GPU-a": 4})
    assert [x["target_id"] for x in targets] == ["cmp170-speech-gpu4"], targets
    targets = onboard.speech_runtime_targets({"node_id": "usb-worker-70b54c", "node_name": "usb-worker-70b54c"}, cards, {"GPU-a": 3})
    assert [x["target_id"] for x in targets] == ["lb-usb-worker-70b54c-speech-gpu3"], targets
