import ast
import os
import subprocess
import tempfile
import types
import unittest
from unittest import mock


HERE = os.path.dirname(__file__)


def selected_module(filename, names, namespace=None):
    path = os.path.join(HERE, filename)
    with open(path, encoding="utf-8") as source:
        tree = ast.parse(source.read())
    nodes = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    module = ast.Module(body=nodes, type_ignores=[])
    result = types.ModuleType("selected")
    result.__dict__.update(namespace or {})
    exec(compile(ast.fix_missing_locations(module), path, "exec"), result.__dict__)
    return result


class StableRoleTests(unittest.TestCase):
    def test_speech_device_maps_follow_stable_pci_identity(self):
        onboard = selected_module("vram-gpu-onboard", {"speech_device_maps", "speech_device_dropin"}, {
            "normalize_pci": lambda value: value.lower(),
            "uuid_key": lambda value: value if not value or value.startswith("GPU-") else "GPU-" + value,
            "cuda_pci": lambda: [], "vulkan_pci": lambda: [],
        })
        gpus = [("0000:01:00.0", "nvidia", "Card A"), ("0000:02:00.0", "amd", "Card B")]
        table = {"0000:01:00.0": 4, "0000:02:00.0": 1}
        maps = onboard.speech_device_maps(
            gpus, table, ["0000:02:00.0", "0000:01:00.0"],
            [("0000:02:00.0", "B"), ("0000:01:00.0", "A")])
        self.assertEqual(maps, ("gpu1=0,gpu4=1", "gpu1=0,gpu4=1"))
        self.assertEqual(onboard.speech_device_maps(gpus[:1], table, ["0000:01:00.0"], [])[0], "gpu4=0")
        dropin = onboard.speech_device_dropin(gpus[:1], table, ["0000:01:00.0"], [])
        self.assertIn("Environment=VG_CUDA_DEVICES=gpu4=0", dropin)
        self.assertIn("Environment=VG_VULKAN_DEVICES=\n", dropin)

    def test_agent_speech_and_comfy_bindings_follow_present_stable_identity(self):
        onboard = selected_module("vram-gpu-onboard", {"update_agent_gpu_bindings"}, {"re": __import__("re")})
        source = (
            "node_id: cmp170-node\n"
            "comfyui:\n  accelerator_index: 0\n"
            "runtime_targets:\n"
            "  - {target_id: cmp170-speech, unit: speech.service, accelerator_id: cmp170-node-gpu0}\n"
            "  - {target_id: cmp170-speech-gpu1, unit: speech.service, accelerator_id: cmp170-node-gpu1}\n"
            "  - {target_id: cmp170-video-managed, unit: comfy.service}\n"
            "next_key: unchanged\n")
        agent = {"node_id": "cmp170-node", "comfyui": {"accelerator_index": 0}}
        updated, changed = onboard.update_agent_gpu_bindings(source, agent, {"gpu4"})
        self.assertTrue(changed)
        self.assertIn("accelerator_index: 4", updated)
        self.assertIn("target_id: cmp170-speech, unit: speech.service, accelerator_id: cmp170-node-gpu4", updated)
        self.assertIn("target_id: cmp170-speech-gpu1, unit: speech.service, accelerator_id: cmp170-node-gpu1", updated)
        self.assertIn("target_id: cmp170-video-managed, unit: comfy.service, accelerator_id: cmp170-node-gpu4", updated)
        self.assertIn("next_key: unchanged", updated)

    def test_persisted_speech_routes_are_disabled_and_reenabled_without_deletion(self):
        onboard = selected_module("vram-gpu-onboard", {"sync_speech_runtime_state"}, {"json": __import__("json")})
        raw = '{"targets":[{"id":"node-speech-gpu1","adapter":"speech","accelerator_index":1},{"id":"node-speech-gpu4","adapter":"speech","accelerator_index":4}]}'
        absent, changed = onboard.sync_speech_runtime_state(raw, "node", {"gpu4"})
        self.assertTrue(changed)
        state = __import__("json").loads(absent)
        self.assertEqual(len(state["targets"]), 2)
        self.assertTrue(state["targets"][0]["disabled"])
        self.assertEqual(state["targets"][0]["accelerator_id"], "node-gpu1")
        self.assertFalse(state["targets"][1].get("disabled", False))
        returned, changed = onboard.sync_speech_runtime_state(absent, "node", {"gpu1", "gpu4"})
        self.assertTrue(changed)
        self.assertFalse(__import__("json").loads(returned)["targets"][0]["disabled"])

    def test_calibration_key_uses_stable_identity_like_quickcal(self):
        # 2026-10-27: quickcal saved "gpu3:20480" records but placement looked up
        # "Vulkan0:20480" (map read backwards), so the new card got no models.
        placement = selected_module("vram-llama-placement", {"calibration_key"}, {
            "os": os, "device_identities": lambda cards: {"gpu3": "Vulkan0"},
            "DiscoveryIncomplete": RuntimeError,
        })
        with tempfile.NamedTemporaryFile(delete=False) as f:
            f.write(b"x" * 10)
        try:
            key = placement.calibration_key("glm-ocr", f.name, [("Vulkan0", 20480)])
        finally:
            os.unlink(f.name)
        self.assertTrue(key.endswith("|gpu3:20480"), key)

    def test_nvidia_smi_failure_without_nvidia_cards_is_complete(self):
        # 2026-10-27: CMP had only an AMD RX 7900 XT left; nvidia-smi exits 17
        # and onboarding refused to run although discovery was complete.
        onboard = selected_module("vram-gpu-onboard", {"physical_gpus", "nvidia_gpus_on_bus"}, {
            "subprocess": subprocess, "os": os, "re": __import__("re"),
            "normalize_pci": lambda value: value,
        })
        with tempfile.TemporaryDirectory() as root:
            for name, vendor, klass in [("pci-05-00.0", "0x1002", "0x030000"), ("pci-00-1f.3", "0x10de", "0x040300")]:
                os.makedirs(os.path.join(root, name))
                with open(os.path.join(root, name, "vendor"), "w") as f:
                    f.write(vendor + "\n")
                with open(os.path.join(root, name, "class"), "w") as f:
                    f.write(klass + "\n")
            self.assertFalse(onboard.nvidia_gpus_on_bus(root))  # NVIDIA audio only, no display
            with open(os.path.join(root, "pci-00-1f.3", "class"), "w") as f:
                f.write("0x030200\n")
            self.assertTrue(onboard.nvidia_gpus_on_bus(root))
        self.assertTrue(onboard.nvidia_gpus_on_bus("/nonexistent/pci"))  # unknown counts as present
        with mock.patch.object(subprocess, "run", side_effect=subprocess.CalledProcessError(17, "nvidia-smi")), \
             mock.patch.dict(onboard.__dict__, {"nvidia_gpus_on_bus": lambda: False}), \
             mock.patch.object(os, "listdir", return_value=[]):
            self.assertEqual(onboard.physical_gpus(), [])

    def test_discovery_errors_and_zero_cards_with_index_are_incomplete(self):
        onboard = selected_module("vram-gpu-onboard", {"validate_discovery", "physical_gpus", "nvidia_gpus_on_bus"}, {
            "subprocess": subprocess, "os": os, "re": __import__("re"),
            "normalize_pci": lambda value: value,
        })
        with self.assertRaises(RuntimeError):
            onboard.validate_discovery([], {"0000:01:00.0": 0})
        with self.assertRaises(RuntimeError):
            onboard.validate_discovery([], {})
        # nvidia-smi failures are raised and handled before onboard mutations.
        with mock.patch.object(subprocess, "run", side_effect=OSError("nvidia-smi unavailable")), \
             mock.patch.object(os, "listdir", return_value=[]), \
             mock.patch.dict(onboard.__dict__, {"nvidia_gpus_on_bus": lambda: True}):
            with self.assertRaises(RuntimeError):
                onboard.physical_gpus()
        with open(os.path.join(HERE, "vram-gpu-onboard"), encoding="utf-8") as f:
            source = f.read()
        self.assertIn('timeout=30, check=True', source)
        self.assertIn('leaving routes and role state unchanged', source)

    def test_unreadable_gpu_index_is_not_treated_as_empty(self):
        onboard = selected_module("vram-gpu-onboard", {"read_index"}, {"INDEX": "unreadable-index"})
        with mock.patch("builtins.open", side_effect=OSError("permission denied")):
            with self.assertRaises(OSError):
                onboard.read_index()

    def test_only_confirmed_absence_is_disabled_and_present_unmatched_is_unresolved(self):
        onboard = selected_module("vram-gpu-onboard", {"classify_role_cards"})
        roles = {"gpu0": ["gpu0"], "gpu1": ["gpu1"], "split": ["gpu0", "gpu1"]}
        absent, unresolved = onboard.classify_role_cards(roles, {"gpu0", "gpu1"}, {"gpu0": "CUDA0"})
        self.assertEqual(absent, {})
        self.assertEqual(unresolved, {"gpu1": ["gpu1"], "split": ["gpu1"]})
        absent, unresolved = onboard.classify_role_cards(roles, {"gpu0"}, {"gpu0": "CUDA0"})
        self.assertEqual(absent, {"gpu1": ["gpu1"], "split": ["gpu1"]})
        self.assertEqual(unresolved, {})

    def test_failed_vulkan_pci_match_stays_unresolved_even_if_names_match(self):
        onboard = selected_module("vram-gpu-onboard", {"device_for"}, {
            "cuda_pci": lambda: [], "vulkan_pci": lambda: [],
            "same_name": lambda left, right: left.lower() in right.lower(),
        })
        self.assertIsNone(onboard.device_for(
            "0000:01:00.0", "amd", "Radeon 6900 XT", {"Vulkan0": "Radeon 6900 XT"}, set()))

    def test_recheck_reenables_returned_card_and_timer_is_installed(self):
        with open(os.path.join(HERE, "vram-gpu-onboard"), encoding="utf-8") as f:
            source = f.read()
        self.assertIn('recheck = "--recheck" in sys.argv', source)
        self.assertIn('if not recheck or role in old_absent:', source)
        with open(os.path.join(HERE, "vram-gpu-onboard-recheck.timer"), encoding="utf-8") as f:
            timer = f.read()
        self.assertIn("OnUnitActiveSec=5min", timer)

    def test_returned_cards_and_new_routes_trigger_calibration_even_on_recheck(self):
        with open(os.path.join(HERE, "vram-gpu-onboard"), encoding="utf-8") as f:
            source = f.read()
        self.assertIn("if role in old_absent:\n                returned_roles.append(role)", source)
        self.assertIn("if new_cards or new_units or returned_roles:", source)
        self.assertNotIn("if new_cards and not recheck:", source)

    def test_autocal_calibrates_everything_missing_in_one_run(self):
        with open(os.path.join(HERE, "vram-llama-autocal"), encoding="utf-8") as f:
            source = f.read()
        self.assertIn("BUDGET_SECONDS=${QUICKCAL_BUDGET_SECONDS:-0}", source)
        quickcal = selected_module("vram-llama-quickcal", {"budget_limit"})
        self.assertIsNone(quickcal.budget_limit("0"))
        self.assertIsNone(quickcal.budget_limit("-5"))
        self.assertEqual(quickcal.budget_limit("900"), 900)

    def test_placement_keeps_previous_preset_on_discovery_or_present_match_failure(self):
        with open(os.path.join(HERE, "vram-llama-placement"), encoding="utf-8") as f:
            source = f.read()
        self.assertIn("keeping previous preset for {OUT}", source)
        self.assertIn("present card device match unresolved", source)
        self.assertIn("keeping previous preset", source)

    def test_name_based_roles_migrate_and_ambiguous_names_stay_unresolved(self):
        onboard = selected_module("vram-gpu-onboard", {"migrate_role_cards"}, {"re": __import__("re")})
        roles, changed = onboard.migrate_role_cards(
            {"gpu0": ["CUDA0"], "gpus1-2": ["Vulkan1", "CUDA1"], "split": ["same"]},
            {"CUDA0": ["gpu1"], "Vulkan1": ["gpu2"], "CUDA1": ["gpu3"], "same": ["gpu4", "gpu5"]})
        self.assertTrue(changed)
        self.assertEqual(roles["gpu0"], ["gpu1"])
        self.assertEqual(roles["gpus1-2"], ["gpu2", "gpu3"])
        self.assertEqual(roles["split"], ["same"])

    def test_removed_route_is_marked_and_return_clears_absence(self):
        onboard = selected_module("vram-gpu-onboard", {"absent_role_cards"})
        roles = {"gpu0": ["gpu0"], "gpus1-2": ["gpu1", "gpu2"]}
        self.assertEqual(onboard.absent_role_cards(roles, {"gpu1", "gpu2"}), {"gpu0": ["gpu0"]})
        self.assertEqual(onboard.absent_role_cards(roles, {"gpu0", "gpu1", "gpu2"}), {})
        with open(os.path.join(HERE, "vram-gpu-onboard"), encoding="utf-8") as f:
            source = f.read()
        self.assertIn('["systemctl", "disable", "--now", unit]', source)
        self.assertIn('["systemctl", "enable", "--now", "--no-block", unit]', source)
        self.assertIn('roles["_absent_cards"] = absent', source)

    def test_renumbered_route_resolves_all_cards_or_none(self):
        placement = selected_module("vram-llama-placement", {"resolve_role_cards"}, {"sys": __import__("sys")})
        roles = {"gpu0": ["gpu0"], "gpu2": ["gpu2"], "gpus1-2": ["gpu1", "gpu2"]}
        after_removal = placement.resolve_role_cards(roles, {"gpu1": "Vulkan0", "gpu2": "CUDA0"})
        self.assertEqual(after_removal["gpu0"], [])
        self.assertEqual(after_removal["gpus1-2"], ["Vulkan0", "CUDA0"])
        after_return = placement.resolve_role_cards(roles, {"gpu0": "CUDA0", "gpu1": "Vulkan0", "gpu2": "CUDA1"})
        self.assertEqual(after_return["gpu0"], ["CUDA0"])
        self.assertEqual(after_return["gpus1-2"], ["Vulkan0", "CUDA1"])

    def test_calibration_keys_reuse_measurement_after_renumbering(self):
        placement = selected_module("vram-llama-placement", {"rekey_calibration_records"})
        old = {"role|gpus1-2|model|100|123|CUDA0:11264;CUDA1:8192": {"tg1": 24.5, "device": "CUDA0,CUDA1"}}
        records, changed = placement.rekey_calibration_records(
            old, {"CUDA0": "gpu2", "CUDA1": "gpu1"}, {"gpu2": "CUDA0", "gpu1": "Vulkan1"})
        self.assertTrue(changed)
        self.assertEqual(records["role|gpus1-2|model|100|123|gpu2:11264;gpu1:8192"]["tg1"], 24.5)
        self.assertEqual(records["role|gpus1-2|model|100|123|gpu2:11264;gpu1:8192"]["device"], "CUDA0,Vulkan1")

    def test_quickcal_skips_devices_without_current_capacity(self):
        quickcal = selected_module("vram-llama-quickcal", {"candidate_sets_weight"}, {
            "MAX_SET_CARDS": 4,
        })
        sets = quickcal.candidate_sets_weight(20000, ["CUDA0", "CUDA1"], {"CUDA0": 12000}, False)
        self.assertEqual(sets, [])

    def test_subprocess_text_reader_replaces_invalid_utf8(self):
        p = subprocess.Popen(["python", "-c", "import os; os.write(2, bytes([0xa0]))"],
                             stderr=subprocess.PIPE, text=True, encoding="utf-8", errors="replace")
        with p.stderr:
            self.assertEqual(p.stderr.read(), "\ufffd")
        self.assertEqual(p.wait(), 0)
        with open(os.path.join(HERE, "vram-llama-quickcal"), encoding="utf-8") as f:
            source = f.read()
        self.assertIn("stderr=subprocess.PIPE, text=True, errors=\"replace\"", source)

    def test_autocal_keeps_router_idle_gate_and_reports_fence_refusal(self):
        with open(os.path.join(HERE, "vram-llama-autocal"), encoding="utf-8") as f:
            source = f.read()
        self.assertLess(source.index("idle ||"), source.index('token=$(python3 - "$MAINTENANCE"'))
        self.assertIn("controller did not acknowledge the maintenance fence", source)
        self.assertNotIn("queued work; trying again", source)


if __name__ == "__main__":
    unittest.main()
