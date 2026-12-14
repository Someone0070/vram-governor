import os
import importlib.machinery
import importlib.util
import unittest

from test_roles_stability import HERE, selected_module


class OnboardingBindingTests(unittest.TestCase):
    def test_router_template_has_shared_and_cuda_only_bindings(self):
        onboard = selected_module("vram-gpu-onboard", {"router_device_environment"})
        loader = importlib.machinery.SourceFileLoader(
            "onboard_template_test", os.path.join(HERE, "vram-gpu-onboard"))
        spec = importlib.util.spec_from_loader(loader.name, loader)
        template_module = importlib.util.module_from_spec(spec)
        loader.exec_module(template_module)
        with open(os.path.join(HERE, "vram-gpu-onboard"), encoding="utf-8") as f:
            source = f.read()
        for setting in (
            "Environment=LLAMA_ARG_BACKEND_SAMPLING=1",
            "Environment=LLAMA_ARG_CACHE_RAM=0",
            "Environment=CUDA_DEVICE_ORDER=PCI_BUS_ID",
            "TimeoutStartSec=600s",
        ):
            self.assertIn(setting, source)
        generated = template_module.UNIT.format(label="GPU 9", role="gpu9", port=8209,
                                                env="", cuda_cache_env="")
        self.assertIn("TimeoutStartSec=600s", generated)
        self.assertIn("llama.cpp router: GPU 9", generated)
        env, cuda = onboard.router_device_environment(["CUDA0"], vk_visible="")
        self.assertEqual(env, "")
        self.assertIn("CUDA_CACHE_MAXSIZE=4294967296", cuda)
        self.assertIn("CUDA_CACHE_PATH=/var/cache/cuda-jit", cuda)
        env, vulkan = onboard.router_device_environment(["Vulkan0"], vk_visible="")
        self.assertEqual(env, "/usr/bin/env CUDA_VISIBLE_DEVICES= ")
        self.assertEqual(vulkan, "")

    def test_integrated_gpu_is_hidden_from_routers_only_beside_a_discrete_one(self):
        onboard = selected_module("vram-gpu-onboard", {"router_device_environment", "discrete_vulkan_indices"},
                                  {"re": __import__("re")})
        worker = ("GPU0:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_INTEGRATED_GPU\n"
                  "GPU1:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_DISCRETE_GPU\n"
                  "GPU2:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_DISCRETE_GPU\n"
                  "GPU3:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_CPU\n")
        self.assertEqual(onboard.discrete_vulkan_indices(worker), "1,2")
        no_igpu = "GPU0:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_DISCRETE_GPU\nGPU1:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_CPU\n"
        self.assertEqual(onboard.discrete_vulkan_indices(no_igpu), "")
        igpu_only = "GPU0:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_INTEGRATED_GPU\n"
        self.assertEqual(onboard.discrete_vulkan_indices(igpu_only), "")
        env, _ = onboard.router_device_environment(["CUDA0"], vk_visible="1,2")
        self.assertEqual(env, "/usr/bin/env GGML_VK_VISIBLE_DEVICES=1,2 ")
        env, _ = onboard.router_device_environment(["Vulkan0"], vk_visible="1,2")
        self.assertEqual(env, "/usr/bin/env CUDA_VISIBLE_DEVICES= GGML_VK_VISIBLE_DEVICES=1,2 ")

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

    def test_public_ports_use_the_node_range_and_skip_other_tunnels(self):
        # 2026-11-09: a joined node may only listen in its own range (9500+),
        # and CT200's instance tunnel already forwarded 9478
        import json, tempfile
        onboard = selected_module("vram-gpu-onboard", {"public_port", "foreign_tunnel_ports", "hold_port_slot"},
                                  {"os": os, "re": __import__("re"), "json": json})
        self.assertEqual(onboard.public_port({"runtime_tunnel": {"port_range_start": 9500, "port_range_end": 9519}}, 0), 9500)
        self.assertIsNone(onboard.public_port({"runtime_tunnel": {"port_range_start": 9500, "port_range_end": 9519}}, 20))
        self.assertEqual(onboard.public_port({"node_id": "cmp"}, 8), 9478)  # legacy numbering
        with tempfile.TemporaryDirectory() as units:
            tunnel = os.path.join(units, "vram-governor-runtime-tunnel.service")
            open(tunnel, "w").write("ExecStart=/usr/bin/ssh -NT -R 127.0.0.1:9470:127.0.0.1:8200 x@lb\n")
            open(os.path.join(units, "vram-governor-instance-tunnel.service"), "w").write("ExecStart=/usr/bin/ssh -NT -R 127.0.0.1:9478:127.0.0.1:8290 x@lb\n")
            open(os.path.join(units, "llama-gpu0.service"), "w").write("ExecStart=/x/llama-server --port 8200\n")
            onboard.TUNNEL = tunnel
            self.assertEqual(onboard.foreign_tunnel_ports(units), {9478})
            ports = os.path.join(units, "route-ports.json")
            open(ports, "w").write(json.dumps({"gpu4": 1, "gpu11": 8}))
            onboard.PORTS = ports
            onboard.write = lambda path, text, *a: open(path, "w").write(text)
            onboard.hold_port_slot("gpu11", 8, "held:9478")
            self.assertEqual(json.load(open(ports)), {"gpu4": 1, "held:9478": 8})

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
