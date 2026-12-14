import ast
import importlib.machinery
import importlib.util
import json
import os
import tempfile
import time
import types
import unittest
from unittest import mock

HERE = os.path.dirname(__file__)

QUICKCAL = os.path.join(HERE, "vram-llama-quickcal")
tree = ast.parse(open(QUICKCAL, encoding="utf-8").read())
names = {"run_journal_key", "journal_append", "journal_load", "budget_limit"}
quickcal = types.ModuleType("quickcal")
quickcal.os, quickcal.json, quickcal.time = os, json, time
exec(compile(ast.fix_missing_locations(ast.Module(
    body=[n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in names], type_ignores=[])),
    QUICKCAL, "exec"), quickcal.__dict__)

loader = importlib.machinery.SourceFileLoader("placement_durability", os.path.join(HERE, "vram-llama-placement"))
spec = importlib.util.spec_from_loader(loader.name, loader)
P = importlib.util.module_from_spec(spec)
loader.exec_module(P)


class RunJournalTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.model = os.path.join(self.dir.name, "m.gguf")
        with open(self.model, "wb") as f:
            f.write(b"x" * 10)
        self.journal = os.path.join(self.dir.name, "sub", "runs.jsonl")

    def tearDown(self):
        self.dir.cleanup()

    def key(self, device="CUDA0", stable=None, split=None):
        config = {"device": device}
        if split:
            config["tensor-split"] = split
        return quickcal.run_journal_key("m", self.model, config, {"flash-attn": "on"}, {}, "build1", stable or {})

    def test_measurement_is_on_disk_the_moment_it_finishes(self):
        quickcal.journal_append(self.journal, self.key(), {"device": "CUDA0"}, {"tg1": 50.0})
        self.assertEqual(quickcal.journal_load(self.journal), {self.key(): {"tg1": 50.0}})

    def test_torn_last_line_after_a_crash_keeps_every_earlier_measurement(self):
        quickcal.journal_append(self.journal, self.key(), {"device": "CUDA0"}, {"tg1": 50.0})
        with open(self.journal, "a", encoding="utf-8") as f:
            f.write('{"key": "half-writ')
        self.assertEqual(len(quickcal.journal_load(self.journal)), 1)

    def test_failed_runs_are_recorded_but_retried(self):
        quickcal.journal_append(self.journal, self.key(), {"device": "CUDA0"}, None)
        self.assertEqual(quickcal.journal_load(self.journal), {})

    def test_key_follows_the_card_not_its_index(self):
        before = self.key("CUDA0", {"CUDA0": "GPU-aaa"})
        after_renumbering = self.key("CUDA1", {"CUDA1": "GPU-aaa"})
        self.assertEqual(before, after_renumbering)
        self.assertNotEqual(before, self.key("CUDA0", {"CUDA0": "GPU-bbb"}))

    def test_key_changes_with_model_file_build_or_placement(self):
        base = self.key()
        self.assertNotEqual(base, self.key(split="50,50"))
        self.assertNotEqual(base, quickcal.run_journal_key("m", self.model, {"device": "CUDA0"}, {"flash-attn": "on"}, {}, "build2", {}))
        with open(self.model, "ab") as f:
            f.write(b"y")
        self.assertNotEqual(base, self.key())

    def test_missing_journal_is_empty(self):
        self.assertEqual(quickcal.journal_load(self.journal), {})

    def test_budget_zero_means_no_limit(self):
        self.assertIsNone(quickcal.budget_limit("0"))
        self.assertEqual(quickcal.budget_limit("900"), 900)


class StaleFenceTests(unittest.TestCase):
    def test_lock_holder_clears_a_fence_left_by_a_dead_run(self):
        with open(os.path.join(HERE, "vram-llama-autocal"), encoding="utf-8") as f:
            source = f.read()
        lock = source.index('flock -n 9 ||')
        clear = source.index('rm -f "$MAINTENANCE" "$MAINTENANCE.ack"', lock)
        create = source.index('with open(sys.argv[1], "x") as marker')
        self.assertLess(lock, clear)
        self.assertLess(clear, create)


class CapacityDriftTests(unittest.TestCase):
    def test_two_mib_driver_drift_keeps_the_record(self):
        data = {"sweep|qwen|1|2|GPU-5090:32108": {"pool": 1},
                "mtp|qwen|1|2|CUDA0:32108|50,50": {"x": 1},
                "slotcost|qwen|1|2": {"tokens": 5}}
        out, changed = P.rekey_capacity_drift(data, {"GPU-5090": 32106, "CUDA0": 32106})
        self.assertTrue(changed)
        self.assertEqual(out, {"sweep|qwen|1|2|GPU-5090:32106": {"pool": 1},
                               "mtp|qwen|1|2|CUDA0:32106|50,50": {"x": 1},
                               "slotcost|qwen|1|2": {"tokens": 5}})

    def test_real_capacity_change_is_a_new_calibration(self):
        data = {"sweep|q|1|2|GPU-q:24576": {"pool": 1}}
        out, changed = P.rekey_capacity_drift(data, {"GPU-q": 22528})
        self.assertFalse(changed)
        self.assertEqual(out, data)

    def test_nothing_is_dropped_when_the_new_key_exists(self):
        data = {"sweep|q|1|2|GPU-q:32108": {"pool": 1}, "sweep|q|1|2|GPU-q:32106": {"pool": 2}}
        out, _ = P.rekey_capacity_drift(data, {"GPU-q": 32106})
        self.assertEqual(out, data)

    def test_save_keeps_the_previous_version(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "cal.json")
            with mock.patch.object(P, "CALIBRATION", path):
                P.save_calibration({"a": 1})
                P.save_calibration({"b": 2})
            for name, expected in ((path, {"b": 2}), (path + ".prev", {"a": 1})):
                with open(name, encoding="utf-8") as f:
                    self.assertEqual(json.load(f), expected)


class IntegratedGpuTests(unittest.TestCase):
    def test_integrated_gpu_is_never_a_target(self):
        cards = [("CUDA0", "NVIDIA GeForce RTX 3090", 24176), ("CUDA1", "Quadro RTX 6000", 24037),
                 ("Vulkan0", "Intel(R) UHD Graphics 630", 48112)]
        kept = P.drop_integrated_vulkan(cards, {"Intel(R) UHD Graphics 630"})
        self.assertEqual([c[0] for c in kept], ["CUDA0", "CUDA1"])

    def test_vulkaninfo_types_decide_and_an_igpu_only_machine_keeps_it(self):
        both = ("GPU0:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_INTEGRATED_GPU\n\tdeviceName = Intel(R) UHD Graphics 630 (CFL GT2)\n"
                "GPU1:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_DISCRETE_GPU\n\tdeviceName = NVIDIA GeForce RTX 3090\n"
                "GPU2:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_CPU\n\tdeviceName = llvmpipe (LLVM 20.1.2, 256 bits)\n")
        igpu_only = "GPU0:\n\tdeviceType = PHYSICAL_DEVICE_TYPE_INTEGRATED_GPU\n\tdeviceName = Radeon 780M\n"
        for summary, expected in ((both, {"Intel(R) UHD Graphics 630"}), (igpu_only, set())):
            result = mock.Mock(stdout=summary)
            with mock.patch.object(P.subprocess, "run", return_value=result):
                self.assertEqual(P.integrated_vulkan_names(), expected)


class RenumberedCardTests(unittest.TestCase):
    def test_single_card_record_follows_its_card_after_renumbering(self):
        data = {"role|gpu0|gemma|1|2|gpu0:24037": {"device": "CUDA0", "projector_device": "CUDA0", "pool": 9},
                "role|gpu3|gemma|1|2|gpu3:24176": {"device": "CUDA0", "pool": 8},
                "role|gpus0-3|gemma|1|2|gpu0:24037;gpu3:24176": {"device": "CUDA0,CUDA1"}}
        out, changed = P.repoint_single_card_records(data, {"gpu0": "CUDA1", "gpu3": "CUDA0"})
        self.assertTrue(changed)
        self.assertEqual(out["role|gpu0|gemma|1|2|gpu0:24037"]["device"], "CUDA1")
        self.assertEqual(out["role|gpu0|gemma|1|2|gpu0:24037"]["projector_device"], "CUDA1")
        self.assertEqual(out["role|gpu3|gemma|1|2|gpu3:24176"]["device"], "CUDA0")
        self.assertEqual(out["role|gpus0-3|gemma|1|2|gpu0:24037;gpu3:24176"]["device"], "CUDA0,CUDA1")


if __name__ == "__main__":
    unittest.main()
