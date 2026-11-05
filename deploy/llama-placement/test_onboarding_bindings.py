import os
import unittest

from test_roles_stability import HERE, selected_module


class OnboardingBindingTests(unittest.TestCase):
    def test_router_template_has_shared_and_cuda_only_bindings(self):
        onboard = selected_module("vram-gpu-onboard", {"router_device_environment"})
        with open(os.path.join(HERE, "vram-gpu-onboard"), encoding="utf-8") as f:
            source = f.read()
        for setting in (
            "Environment=LLAMA_ARG_BACKEND_SAMPLING=1",
            "Environment=LLAMA_ARG_CACHE_RAM=0",
            "Environment=CUDA_DEVICE_ORDER=PCI_BUS_ID",
        ):
            self.assertIn(setting, source)
        _, cuda = onboard.router_device_environment(["CUDA0"])
        self.assertIn("CUDA_CACHE_MAXSIZE=4294967296", cuda)
        self.assertIn("CUDA_CACHE_PATH=/var/cache/cuda-jit", cuda)
        env, vulkan = onboard.router_device_environment(["Vulkan0"])
        self.assertEqual(env, "/usr/bin/env CUDA_VISIBLE_DEVICES= ")
        self.assertEqual(vulkan, "")

    def test_comfy_dropin_follows_stable_uuid_and_skips_reserved_or_absent_cards(self):
        onboard = selected_module("vram-gpu-onboard", {"comfy_device_dropin"}, {
            "uuid_key": lambda value: value if value.startswith("GPU-") else "GPU-" + value,
        })
        gpu = ("0000:01:00.0", "nvidia", "5090", "uuid-5090")
        dropin, error = onboard.comfy_device_dropin(
            {"comfyui": {"accelerator_index": 4}}, [gpu], {"GPU-uuid-5090": 4})
        self.assertIsNone(error)
        self.assertIn("CUDA_VISIBLE_DEVICES=GPU-uuid-5090", dropin)
        # Reserved cards are excluded from available_gpus before this binding step.
        dropin, error = onboard.comfy_device_dropin(
            {"comfyui": {"accelerator_index": 4}}, [], {"GPU-uuid-5090": 4})
        self.assertIsNone(dropin)
        self.assertIn("absent or reserved", error)

    def test_owned_entries_get_their_systemd_unit_once(self):
        # without journal_unit the agent cannot see a stopped router and
        # logged "discovery failed" every pass (2026-11-05)
        onboard = selected_module("vram-gpu-onboard", {"ensure_journal_units", "agent_blocks"}, {"re": __import__("re")})
        config = (
            "llamacpp:\n  servers:\n  - id: legacy\n    journal_unit: llama-server.service\n"
            "    endpoint: http://127.0.0.1:8080\n  - id: gpu8\n    endpoint: http://127.0.0.1:8202\n"
            "comfyui:\n  accelerator_index: 4\n")
        units = {"8080": "llama-other.service", "8202": "llama-gpu8.service"}
        updated, changed = onboard.ensure_journal_units(config, units)
        self.assertTrue(changed)
        self.assertIn("  - id: gpu8\n    journal_unit: llama-gpu8.service\n", updated)
        self.assertIn("journal_unit: llama-server.service", updated)  # existing kept
        self.assertNotIn("llama-other.service", updated)
        self.assertEqual(onboard.ensure_journal_units(updated, units), (updated, False))

    def test_device_maps_are_refreshed_and_tunnel_has_no_router_dependencies(self):
        onboard = selected_module("vram-gpu-onboard", {
            "update_device_accelerator_indexes", "agent_blocks", "remove_llama_tunnel_dependencies",
        }, {"re": __import__("re")})
        config = (
            "llamacpp:\n  servers:\n    - id: owned\n      router_managed: true\n"
            "      device_accelerator_indexes: {CUDA0: 0, Vulkan1: 1, CUDA1: 2}\n"
            "      slots: 4\n    - id: handmade\n      slots: 2\n")
        updated, changed = onboard.update_device_accelerator_indexes(
            config, {"CUDA0": 4, "Vulkan1": 1})
        self.assertTrue(changed)
        self.assertEqual(updated.count("device_accelerator_indexes: {CUDA0: 4, Vulkan1: 1}"), 2)
        self.assertIn("router_managed: true", updated)
        self.assertIn("slots: 2", updated)
        removed, changed = onboard.update_device_accelerator_indexes(updated, {})
        self.assertTrue(changed)
        self.assertNotIn("device_accelerator_indexes", removed)
        tunnel = "After=network-online.target llama-gpu4.service comfy-harness.service\nWants=llama-gpu4.service\n"
        updated_tunnel, changed = onboard.remove_llama_tunnel_dependencies(tunnel)
        self.assertTrue(changed)
        self.assertNotIn("llama-", updated_tunnel)
        self.assertIn("After=network-online.target comfy-harness.service", updated_tunnel)
        with open(os.path.join(HERE, "..", "cmp-runtime", "vram-governor-runtime-tunnel.service"), encoding="utf-8") as f:
            template = f.read()
        self.assertIn("Onboarding generates the per-router reverse forwards", template)
        self.assertNotRegex(template, r"(?m)^(?:Wants|After)=.*llama-.*\.service")


if __name__ == "__main__":
    unittest.main()
