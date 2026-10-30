"""Portable unit tests for preset persistence, recorder wrappers and shim parsing."""
import importlib.util
import importlib.machinery
import json
import os
import types
import unittest
from contextlib import contextmanager, redirect_stdout
from io import StringIO


HERE = os.path.dirname(os.path.abspath(__file__))


def load_module(name, filename):
    loader = importlib.machinery.SourceFileLoader(name, os.path.join(HERE, filename))
    spec = importlib.util.spec_from_loader(name, loader)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@contextmanager
def scratch_files():
    paths = []
    def path(name):
        value = os.path.join(HERE, ".gpu-presets-test-%s-%d-%s" % (name, os.getpid(), len(paths)))
        paths.append(value)
        return value
    try:
        yield path
    finally:
        for value in paths:
            try:
                os.remove(value)
            except OSError:
                pass


presets = load_module("vram_gpu_presets", "vram-gpu-presets")
hook = load_module("vram_gpu_preset_hook_test", "vram_gpu_preset_hook.py")


class FakeNvml:
    NVML_FAN_POLICY_MANUAL = 1

    def __init__(self, uuids=("GPU-a",)):
        self.handles = list(range(len(uuids)))
        self.uuids = dict(zip(self.handles, uuids))
        self.calls = []

    def nvmlDeviceGetCount(self):
        return len(self.handles)

    def nvmlDeviceGetHandleByIndex(self, index):
        return index

    def nvmlDeviceGetUUID(self, handle):
        return self.uuids[handle]

    def nvmlDeviceGetName(self, handle):
        return "Fake GPU"

    def nvmlDeviceGetPciInfo(self, handle):
        return types.SimpleNamespace(busId="0000:%02x:00.0" % handle)

    def nvmlDeviceGetPowerManagementLimitConstraints(self, handle):
        return 100000, 350000

    def nvmlDeviceSetPowerManagementLimit(self, handle, value):
        self.calls.append(("power", value))

    def nvmlDeviceSetGpcClkVfOffset(self, handle, value):
        self.calls.append(("core", value))

    def nvmlDeviceSetMemClkVfOffset(self, handle, value):
        self.calls.append(("memory-offset", value))

    def nvmlDeviceSetGpuLockedClocks(self, handle, low, high):
        self.calls.append(("graphics-lock", low, high))

    def nvmlDeviceResetGpuLockedClocks(self, handle):
        self.calls.append(("graphics-reset",))

    def nvmlDeviceSetMemoryLockedClocks(self, handle, low, high):
        self.calls.append(("memory-lock", low, high))

    def nvmlDeviceResetMemoryLockedClocks(self, handle):
        self.calls.append(("memory-reset",))

    def nvmlDeviceGetPowerManagementLimit(self, handle):
        return 300000

    def nvmlDeviceGetGpcClkVfOffset(self, handle):
        return 0

    def nvmlDeviceGetMemClkVfOffset(self, handle):
        return 0


class PresetTests(unittest.TestCase):
    def test_event_folding_records_values_and_resets_as_null(self):
        with scratch_files() as path:
            events, history = path("events.jsonl"), path("history.jsonl")
            rows = [
                {"utc": "t1", "uuid": "GPU-a", "field": "graphics_lock_mhz", "value": [900, 1800], "source": "nvidia-smi"},
                {"utc": "t2", "uuid": "GPU-a", "field": "graphics_lock_mhz", "value": None, "source": "reset"},
                {"utc": "t3", "uuid": "GPU-a", "field": "fans.0", "value": None, "source": "hook"},
            ]
            with open(events, "w", encoding="utf-8") as stream:
                for row in rows:
                    stream.write(json.dumps(row) + "\n")
            store = {}
            offset = presets.fold_events(store, history, events, 0)
            self.assertEqual(store["GPU-a"]["graphics_lock_mhz"], None)
            self.assertEqual(store["GPU-a"]["fans"], {"0": None})
            self.assertEqual(offset, os.path.getsize(events))
            with open(history, encoding="utf-8") as stream:
                history_rows = [json.loads(line) for line in stream]
            self.assertEqual(len(history_rows), 3)
            self.assertEqual(history_rows[1]["old"], [900, 1800])
            self.assertIsNone(history_rows[1]["new"])

    def test_readback_debounce_own_apply_and_initial_defaults(self):
        with scratch_files() as path:
            history = path("history.jsonl")
            store, pending, baseline = {}, {}, {"power_limit_w": 350}
            values = {"power_limit_w": 300}
            presets.capture_stable(store, history, pending, "GPU-a", values, baseline, 0)
            presets.capture_stable(store, history, pending, "GPU-a", values, baseline, 29)
            self.assertNotIn("GPU-a", store)
            presets.capture_stable(store, history, pending, "GPU-a", values, baseline, 30)
            self.assertEqual(store["GPU-a"]["power_limit_w"], 300)
            # The value already applied by the daemon is the baseline, so polling it
            # cannot create a readback change, even beyond the suppression window.
            baseline["power_limit_w"] = 250
            presets.capture_stable(store, history, pending, "GPU-a", {"power_limit_w": 250}, baseline, 100, 90)
            self.assertEqual(store["GPU-a"]["power_limit_w"], 300)
            with open(history, encoding="utf-8") as stream:
                self.assertEqual(len(stream.readlines()), 1)

    def test_stable_boot_defaults_are_not_a_preset(self):
        with scratch_files() as path:
            history = path("history.jsonl")
            baseline = {"power_limit_w": 350, "core_offset_mhz": 0}
            store, pending = {}, {}
            for now in (0, 5, 10, 15, 20, 25, 30, 60):
                presets.capture_stable(store, history, pending,
                    "GPU-a", dict(baseline), baseline, now)
            self.assertEqual(store, {})

    def test_restore_edge_only_on_first_sight_and_reappearance(self):
        store = {"GPU-a": {"power_limit_w": 300}}
        self.assertTrue(presets.should_restore("GPU-a", set(), store))
        self.assertFalse(presets.should_restore("GPU-a", {"GPU-a"}, store))
        # A dropped card leaves the present set; it is a new sighting on return.
        self.assertTrue(presets.should_restore("GPU-a", set(), store))

    def test_apply_clamps_power_orders_fields_and_resets_locks(self):
        nvml = FakeNvml()
        device = {"uuid": "GPU-a", "handle": 0}
        entry = {"power_limit_w": 400, "core_offset_mhz": 200, "mem_offset_mhz": 810,
                 "graphics_lock_mhz": None, "memory_lock_mhz": [9000, 10000]}
        logs = []
        presets.apply_entry(nvml, device, entry, 320, log=logs.append)
        self.assertEqual(nvml.calls, [("power", 320000), ("core", 200), ("memory-offset", 810),
                                      ("graphics-reset",), ("memory-lock", 9000, 10000)])
        self.assertIn("clamped 400.000 -> 320.000 W", logs[0])
        constrained = FakeNvml()
        presets.apply_entry(constrained, device, {"power_limit_w": 400}, 400)
        self.assertEqual(constrained.calls, [("power", 350000)])
        conflict = FakeNvml()
        conflicts = []
        presets.apply_entry(conflict, device, {"power_limit_w": 400}, 50, log=conflicts.append)
        self.assertEqual(conflict.calls, [])
        self.assertIn("exceeds the boot ceiling", conflicts[0])

    def test_shared_card_only_applies_power(self):
        nvml = FakeNvml()
        entry = {"power_limit_w": 250, "core_offset_mhz": 200, "mem_offset_mhz": 810,
                 "graphics_lock_mhz": [1500, 1800], "memory_lock_mhz": [9000, 10000],
                 "fans": {"0": 80}}
        presets.apply_entry(nvml, {"uuid": "GPU-a", "handle": 0}, entry, 300, shared=True)
        self.assertEqual(nvml.calls, [("power", 250000)])

    def test_shim_parser_and_uuid_index_pci_resolution(self):
        fields, selector = presets.parse_smi_events(["-i", "1", "-pl", "300", "-rgc"])
        self.assertEqual(fields, [("power_limit_w", "300"), ("graphics_lock_mhz", None)])
        self.assertEqual(selector, "1")
        nvml = FakeNvml(("GPU-a", "GPU-b"))
        self.assertEqual([d["uuid"] for d in presets.event_targets(nvml, "1")], ["GPU-b"])
        self.assertEqual([d["uuid"] for d in presets.event_targets(nvml, "0000:01:00.0")], ["GPU-b"])
        self.assertEqual([d["uuid"] for d in presets.event_targets(nvml, "01:00.0")], ["GPU-b"])
        self.assertEqual([d["uuid"] for d in presets.event_targets(nvml, "GPU-a,GPU-b")], ["GPU-a", "GPU-b"])
        self.assertEqual(presets.parse_smi_events(["--power-limit=275"])[0], [("power_limit_w", "275")])
        with scratch_files() as scratch:
            filler_path = scratch("filler.env")
            with open(filler_path, "w", encoding="utf-8") as stream:
                stream.write("FILLER_PCI=00000000:01:00.0\n")
            self.assertEqual(presets.resolve_shared_uuid(nvml, filler_path), "GPU-b")

    def test_atomic_store_write_round_trips_json(self):
        with scratch_files() as scratch:
            path = scratch("presets.json")
            presets.atomic_json(path, {"GPU-a": {"power_limit_w": 300}})
            with open(path, encoding="utf-8") as stream:
                self.assertEqual(json.load(stream), {"GPU-a": {"power_limit_w": 300}})
            prefix = os.path.basename(path) + "."
            self.assertEqual([name for name in os.listdir(HERE) if name.startswith(prefix) and name.endswith(".swap")], [])

    def test_cli_show_and_forget(self):
        with scratch_files() as path:
            store_path, history_path = path("store.json"), path("history.jsonl")
            presets.STORE, presets.HISTORY = store_path, history_path
            original = {"GPU-a": {"name": "Fake GPU", "power_limit_w": 300}}
            presets.atomic_json(store_path, original)
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(presets.cli(["show"]), 0)
            self.assertEqual(json.loads(output.getvalue()), original)
            self.assertEqual(presets.cli(["forget", "GPU-a"]), 0)
            self.assertEqual(presets.load_json(store_path, None), {})
            with open(history_path, encoding="utf-8") as stream:
                row = json.loads(stream.readline())
            self.assertEqual(row["source"], "forget")
            self.assertEqual(row["old"], original["GPU-a"])

    def test_hook_passes_success_results_and_exceptions_and_records_only_success(self):
        with scratch_files() as scratch:
            path = scratch("hook-events.jsonl")
            hook.EVENTS = path
            calls = []
            module = types.SimpleNamespace(nvmlDeviceGetUUID=lambda handle: "GPU-test")
            module.nvmlDeviceSetPowerManagementLimit = lambda handle, limit: (calls.append((handle, limit)), "result")[1]
            def fail(handle, offset):
                calls.append((handle, offset))
                raise RuntimeError("driver rejected value")
            module.nvmlDeviceSetGpcClkVfOffset = fail
            hook.wrap_setters(module)
            self.assertEqual(module.nvmlDeviceSetPowerManagementLimit("h", 250000), "result")
            with self.assertRaisesRegex(RuntimeError, "driver rejected"):
                module.nvmlDeviceSetGpcClkVfOffset("h", 200)
            with open(path, encoding="utf-8") as stream:
                rows = [json.loads(line) for line in stream]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["uuid"], "GPU-test")
            self.assertEqual(rows[0]["field"], "power_limit_w")
            self.assertEqual(rows[0]["value"], 250)


class FakeCard:
    def __init__(self, uuid, power=370.0, core=0, fail=()):
        self.uuid, self.power, self.core, self.mem, self.fail = uuid, power, core, 0, set(fail)


class FakeNVML:
    """Just enough NVML for tick(): readable power/offsets, settable, failures."""
    def __init__(self, cards):
        self.cards = cards
    def nvmlDeviceGetCount(self): return len(self.cards)
    def nvmlDeviceGetHandleByIndex(self, i): return self.cards[i]
    def nvmlDeviceGetUUID(self, h): return h.uuid
    def nvmlDeviceGetName(self, h): return "Fake GPU"
    def nvmlDeviceGetPowerManagementLimit(self, h): return int(h.power * 1000)
    def nvmlDeviceGetPowerManagementLimitConstraints(self, h): return (100000, 450000)
    def nvmlDeviceGetGpcClkVfOffset(self, h): return h.core
    def nvmlDeviceGetMemClkVfOffset(self, h): return h.mem
    def nvmlDeviceGetNumFans(self, h): return 0
    def _check(self, h, name):
        if name in h.fail:
            raise RuntimeError("NVML_ERROR_NOT_SUPPORTED")
    def nvmlDeviceSetPowerManagementLimit(self, h, mw): self._check(h, "power"); h.power = mw / 1000.0
    def nvmlDeviceSetGpcClkVfOffset(self, h, v): self._check(h, "core"); h.core = v
    def nvmlDeviceSetMemClkVfOffset(self, h, v): self._check(h, "mem"); h.mem = v


class TickTests(unittest.TestCase):
    def run_ticks(self, nvml, store, shared="", seconds=90, events=None, path=None):
        state = {"present": [], "ceilings": {}, "event_offset": 0}
        presets.HISTORY, presets.EVENTS = path("history"), path("events")
        if events:
            with open(presets.EVENTS, "w", encoding="utf-8") as f:
                for row in events:
                    f.write(json.dumps(row) + "\n")
        pending, own = {}, {}
        with redirect_stdout(StringIO()):
            for now in range(0, seconds, 5):
                presets.tick(nvml, store, state, pending, own, shared, float(now))
        return state

    def test_failed_restore_never_saves_the_default_over_the_preset(self):
        # a set that fails after reboot leaves the driver default on the card;
        # comparing against the store would save that default 30 s later
        card = FakeCard("GPU-a", power=370.0, core=0, fail={"core"})
        store = {"GPU-a": {"power_limit_w": 150.0, "core_offset_mhz": 200}}
        with scratch_files() as path:
            self.run_ticks(FakeNVML([card]), store, path=path)
        self.assertEqual(store["GPU-a"]["core_offset_mhz"], 200)
        self.assertEqual(card.power, 150.0)

    def test_clamped_restore_keeps_the_higher_preset(self):
        card = FakeCard("GPU-a", power=400.0)
        store = {"GPU-a": {"power_limit_w": 450.0}}
        with scratch_files() as path:
            self.run_ticks(FakeNVML([card]), store, path=path)
        self.assertEqual(card.power, 400.0)  # boot ceiling
        self.assertEqual(store["GPU-a"]["power_limit_w"], 450.0)

    def test_change_after_restore_is_saved_once_stable(self):
        card = FakeCard("GPU-a", power=370.0)
        store = {"GPU-a": {"power_limit_w": 150.0}}
        nvml = FakeNVML([card])
        with scratch_files() as path:
            state = self.run_ticks(nvml, store, seconds=10, path=path)
            card.power = 160.0  # changed by another tool, no recorder event
            pending, own = {}, {}
            with redirect_stdout(StringIO()):
                for now in range(100, 140, 5):
                    presets.tick(nvml, store, state, pending, own, "", float(now))
        self.assertEqual(store["GPU-a"]["power_limit_w"], 160.0)

    def test_shared_card_clock_events_are_not_folded(self):
        card = FakeCard("GPU-lb", power=400.0)
        events = [{"uuid": "GPU-lb", "field": "graphics_lock_mhz", "value": [1950, 1950], "source": "mining-profile"},
                  {"uuid": "GPU-lb", "field": "power_limit_w", "value": 380.0, "source": "nvidia-smi"}]
        store = {}
        with scratch_files() as path:
            self.run_ticks(FakeNVML([card]), store, shared="GPU-lb", seconds=10, events=events, path=path)
        self.assertNotIn("graphics_lock_mhz", store.get("GPU-lb", {}))
        self.assertEqual(store["GPU-lb"]["power_limit_w"], 380.0)


if __name__ == "__main__":
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(PresetTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    print("GPU_PRESETS_TESTS_OK" if result.wasSuccessful() else "GPU_PRESETS_TESTS_FAILED")
    raise SystemExit(not result.wasSuccessful())
