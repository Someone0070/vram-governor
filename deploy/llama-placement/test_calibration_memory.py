"""Offline measured-memory calibration tests (no GPU or server is contacted)."""
import ast
import concurrent.futures
import importlib.machinery
import importlib.util
import io
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
import urllib.request
from unittest import mock

HERE = Path(__file__).resolve().parent
loader = importlib.machinery.SourceFileLoader("placement_memory_tests", str(HERE / "vram-llama-placement"))
spec = importlib.util.spec_from_loader(loader.name, loader)
P = importlib.util.module_from_spec(spec)
loader.exec_module(P)


def quickcal_module():
    # Avoid the Linux-only mmap setup and all main()/hardware discovery work.
    source = (HERE / "vram-llama-quickcal").read_text(encoding="utf-8")
    tree = ast.parse(source)
    patterns = {"_BUFFER", "_CLIP", "_KV_HEADER", "_N_SWA"}
    nodes = [n for n in tree.body if isinstance(n, ast.FunctionDef) or
             (isinstance(n, ast.Assign) and any(getattr(t, "id", "") in patterns for t in n.targets))]
    q = types.ModuleType("quickcal_memory_tests")
    q.__dict__.update(os=os, re=re, math=math, threading=threading, time=time, json=json, sys=sys,
                      subprocess=subprocess, urllib=__import__("urllib"), concurrent=__import__("concurrent"), P=P,
                      PREFETCH_RESERVE=8 << 30, TEST_CONTEXT=8192, TEST_SLOTS=4, SERVER_SLOTS=8, SAFETY=1 << 30, SPILL_MIB=4096,
                      CARD_CAPACITY={}, PROGRESS={"document": None, "path": None},
                      FAILURE_LOG_LOCK=threading.Lock())
    exec(compile(ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[])), str(HERE / "vram-llama-quickcal"), "exec"), q.__dict__)
    return q


class ImmediateThread:
    def __init__(self, target=None, args=(), **kwargs):
        self.target, self.args = target, args
    def start(self):
        self.target(*self.args)
    def join(self, timeout=None):
        pass


class FakeProcess:
    def __init__(self, log, failed=False):
        self.stderr = list(log)
        self.done = failed
    def poll(self):
        return 1 if self.done else None
    def terminate(self):
        self.done = True
    kill = terminate
    def wait(self, timeout=None):
        self.done = True
        return 0


class MemoryTests(unittest.TestCase):
    def setUp(self):
        self.q = quickcal_module()
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.q.FAILURE_LOG_ROOT = str(Path(self.tmp.name) / "logs")
        self.q.PROGRESS = {"document": {"run_id": "test-run", "models": [{"model": "qwen"}]},
                           "path": str(Path(self.tmp.name) / "progress.json"),
                           "models_by_path": {"/models/qwen.gguf": "qwen"}}
        self.config = {"device": "CUDA5"}
        self.capacities = {"CUDA5": 24080}

    def measured(self, rs=600, parallel=1):
        return {"memory": {"CUDA5": {"model": 19783.68, "compute": 512, "output": 32,
                                    "projector": 16, "KV": 163.84, "RS": rs * parallel}},
                "context": 8192, "server_slots": parallel, "stream_cap": 8,
                "tg1": 10, "pp": 1000,
                "curve": [{"concurrency": n, "tg": n * 10, "pp": 1000} for n in (1, 2, 4, 8)]}

    def test_rs_is_normalized_by_actual_load_parallel_in_every_pool(self):
        for parallel in (1, 4, 8, 64):
            measured = self.measured(parallel=parallel)
            for slots in (1, 2, 4, 8):
                expected = max(0, int((24080 - 19783.68 - 512 - 32 - 16 - 600 * slots - 1024) / .02))
                self.assertEqual(self.q.measured_pool_for_slots(self.config, measured, self.capacities, slots), expected)
        # A pool needs one full test request plus a working margin per extra
        # stream (the LB admits by actual use), not 8192 tokens per slot: 4 now
        # fit where the worst-case rule allowed 2 (2026-11-22).
        est = self.q.estimate(self.config, self.measured(parallel=64), self.capacities)
        self.assertEqual(est["slots"], 4)
        self.assertEqual(est["pool"], self.q.measured_pool_for_slots(self.config, self.measured(), self.capacities, 4))
        self.assertEqual(self.q.estimate(self.config, self.measured(parallel=64), self.capacities, pool=20000)["slots"], 4)
        # the old worst-case rule is still available: a margin of a full request per slot
        self.assertEqual(self.q.estimate(self.config, self.measured(parallel=64), self.capacities, working_margin=8192)["slots"], 2)

    def test_test_cap_is_largest_fit_and_at_least_one(self):
        self.assertEqual(self.q.test_stream_cap(self.measured(parallel=8), ["CUDA5"], self.capacities), 4)
        self.assertEqual(self.q.test_stream_cap(self.measured(rs=800), ["CUDA5"], self.capacities), 3)
        self.assertEqual(self.q.test_stream_cap(self.measured(), ["CUDA5"], {"CUDA5": 1}), 1)
        self.assertEqual(self.q.test_stream_cap(self.measured(rs=0), ["CUDA5"], self.capacities), 8)

    def test_each_device_constrains_pool_and_parallel(self):
        m = self.measured()
        m["memory"]["CUDA0"] = {"model": 1000, "KV": 819.2, "RS": 2000}
        capacities = dict(self.capacities, CUDA0=6200)
        self.assertEqual(self.q.test_stream_cap(m, ["CUDA0", "CUDA5"], capacities), 1)
        self.assertEqual(self.q.measured_pool_for_slots({"device": "CUDA0,CUDA5"}, m, capacities, 2), 1760)

    def test_swa_uses_reported_cells_for_target_slots(self):
        memory, swa = self.q.log_memory([
            "print_info: n_swa = 1024\n",
            "creating SWA KV cache, size = 8704 cells\n",
            "CUDA5 KV buffer size = 4352 MiB\n",
            "creating non-SWA KV cache, size = 8192 cells\n",
            "CUDA5 KV buffer size = 512 MiB\n",
            "CUDA5 RS buffer size = 800 MiB\n"], None)
        self.assertEqual(memory["CUDA5"]["SWA_KV"], 4352)
        for slots in (1, 4, 8):
            fixed, rate = self.q.memory_parts(memory, 8192, "CUDA5", slots, 8, swa)
            self.assertEqual(fixed, slots * 100 + (1024 * slots + 512) * .5)
            self.assertEqual(rate, 512 / 8192)
        # An unlabeled window retains legacy handling as token-dependent KV.
        fixed, rate = self.q.memory_parts(memory, 8192, "CUDA5", 2, 8)
        self.assertEqual(fixed, 200)
        self.assertEqual(rate, (4352 + 512) / 8192)

    def test_second_kv_sample_preserves_fixed_cost_and_rs_basis(self):
        m = self.measured(parallel=4)
        m["memory"]["CUDA5"]["KV"] = 200 + 8192 * .02
        m["kv_sample"] = {"context": 4096, "memory": {"CUDA5": {"KV": 200 + 4096 * .02}}}
        fixed, rate = self.q.memory_parts(m["memory"], 8192, "CUDA5", 2, 4, sample=m["kv_sample"])
        self.assertAlmostEqual(rate, .02)
        self.assertAlmostEqual(fixed, 19783.68 + 512 + 32 + 16 + 1200 + 200)

    def fake_servers(self, rs=600, failed=False):
        calls = []
        def start(args, **kwargs):
            calls.append(args)
            slots = int(args[args.index("-np") + 1])
            context = int(args[args.index("-c") + 1])
            log = ["CUDA5 model buffer size = 19783.68 MiB\n",
                   "CUDA5 compute buffer size = 512 MiB\n",
                   "CUDA5 KV buffer size = %.2f MiB\n" % (context * .02),
                   "CUDA5 RS buffer size = %.2f MiB\n" % (slots * rs),
                   "offloaded 48/48 layers\n"]
            if failed:
                log += ["allocating 1197.00 MiB on device 5: cudaMalloc failed: out of memory\n",
                        "llama_init_from_model: failed to allocate buffer for rs cache\n"]
            return FakeProcess(log, failed=failed)
        return calls, start

    def run_config(self, rs=600, failed=False):
        calls, start = self.fake_servers(rs, failed)
        self.q.CARD_CAPACITY.update(self.capacities)
        events = []
        with mock.patch.object(self.q.subprocess, "Popen", side_effect=start), \
             mock.patch.object(self.q.threading, "Thread", ImmediateThread), \
             mock.patch.object(self.q.time, "sleep"), \
             mock.patch.object(self.q, "amd_memory", return_value=(0, False)), \
             mock.patch.object(P, "mmproj_path", return_value=None), \
             mock.patch.object(self.q.urllib.request, "urlopen", return_value=types.SimpleNamespace(status=200)), \
             mock.patch.object(self.q, "_post", return_value={"timings": {"predicted_per_second": 10, "prompt_per_second": 1000}}):
            result = self.q.run_config("qwen", "/models/qwen.gguf", self.config, {}, {}, 30000,
                                       progress=lambda *a, **k: events.append((a, k)))
        return result, calls, events

    def test_unknown_rs_gets_one_minimal_load_then_only_fitting_test_parallel(self):
        result, calls, events = self.run_config()
        self.assertEqual([int(args[args.index("-np") + 1]) for args in calls], [1, 4])
        self.assertEqual([int(args[args.index("-c") + 1]) for args in calls], [8192, 8192])
        self.assertEqual(result["server_slots"], 4)
        self.assertEqual(result["stream_cap"], 4)
        self.assertEqual(result["memory"]["CUDA5"]["RS"], 2400)
        self.assertLessEqual(max(p["concurrency"] for p in result["curve"]), 4)
        self.assertTrue(any(k.get("stream_cap") == 4 for _, k in events))

    def test_cap_one_reuses_minimal_server_and_light_model_can_sweep_above_eight(self):
        result, calls, _ = self.run_config(rs=2200)
        self.assertEqual(len(calls), 1)
        self.assertEqual(result["stream_cap"], 1)
        self.assertEqual(result["server_slots"], 1)
        result, calls, _ = self.run_config(rs=0)
        self.assertEqual([int(args[args.index("-np") + 1]) for args in calls], [1, 64])
        self.assertEqual(result["stream_cap"], 64)

    def test_failed_minimal_test_is_logged_and_not_followed_by_larger_loads(self):
        result, calls, _ = self.run_config(failed=True)
        self.assertIsNone(result)
        self.assertEqual(len(calls), 1)
        log = Path(self.q.FAILURE_LOG_ROOT) / "test-run" / "qwen-CUDA5-8192x1.log"
        self.assertIn("1197.00 MiB", log.read_text())
        self.assertIn("rs cache", self.q.PROGRESS["document"]["models"][0]["last_error"])

    def test_failed_allocation_formats_and_retry_reduction(self):
        cases = [("allocating 1197.00 MiB on device 5: cudaMalloc failed: out of memory", 1197),
                 ("failed to allocate rs cache buffer of size 1073741824", 1024),
                 ("failed to allocate buffer of size 2 GiB", 2048),
                 ("failed to allocate buffer of size 512 KiB", .5),
                 ("failed to allocate buffer for rs cache", None)]
        for line, expected in cases:
            self.assertEqual(self.q.oom_deficit_mib([line]), expected)
        self.assertEqual(self.q.retry_pool(100000, 2, self.config, self.measured(), {"deficit_mib": 100}), 94750)
        self.assertEqual(self.q.retry_pool(100000, 2, self.config, self.measured(), {}), 90000)

    def test_confirm_bisects_to_the_largest_pool_that_loads(self):
        # 2026-11-19: estimated 125k x4 for gemma-4-31b on the 5090 where 58k
        # loads; one shrink by the failed allocation never got there.
        m = self.measured()
        m["curve"] = [{"concurrency": 2, "tg": 20}]
        m["stream_cap"] = 2
        limit = 50000
        calls = []
        def probe(pool, slots, attention):
            calls.append((pool, slots, attention))
            if pool == "fit":
                return {"fits": False}  # fit load unavailable: fall back to the search
            return {"fits": pool <= limit, "pool": pool, "slots": slots}
        pool, slots, on, off = self.q.confirm_measured(self.config, m, self.capacities, 200000, 8192, probe)
        expected = self.q.measured_pool_for_slots(self.config, m, self.capacities, 2)
        self.assertEqual(calls[:2], [("fit", 2, "on"), (expected, 2, "on")])
        self.assertLessEqual(len(calls), 5)
        self.assertEqual(slots, 2)
        self.assertTrue(on["fits"])
        self.assertLessEqual(pool, limit)
        self.assertGreater(pool, 16384)  # better than the minimum
        self.assertIsNone(off)  # the first load did not fit: no off comparison

    def test_speckv_starts_from_the_confirmed_pool_and_never_records_a_failed_size(self):
        # 2026-11-19: confirmed 102144 x4 on the 5090, the speckv probes re-derived
        # 125657 from the raw estimate, failed, and 125657 x4 became the record.
        q = self.q
        confirmed, estimate = 102144, 125657
        calls = []
        saved = (q.P.read_gguf_metadata, q.P.kv_cache_bytes, getattr(q, "publish_speckv_probe", None),
                 getattr(q, "confirm_flash_attn_probe", None))
        try:
            q.P.read_gguf_metadata = lambda path: {"general.architecture": "x", "x.context_length": 262144}
            q.P.kv_cache_bytes = lambda meta, n, k, v: n * (2 if k == "f16" else 1)
            q.publish_speckv_probe = lambda *a, **k: None
            def probe(path, preset, options, port, capacities, speckv=False):
                limit = confirmed if preset["cache-type-k"] == "f16" else 150000
                size = limit if preset["ctx-size"] == "fit" else int(preset["ctx-size"])
                calls.append((preset["cache-type-k"], preset["ctx-size"] if preset["ctx-size"] == "fit" else size))
                return {"fits": size <= limit, "pool": size, "served_tps": 200 if preset["cache-type-k"] == "f16" else 150}
            q.confirm_flash_attn_probe = probe
            chosen, cache, draft = q.measure_speckv("m.gguf", "m", {"device": "CUDA1"}, {}, 1, {}, {}, confirmed, 4, 8192, {})
            self.assertEqual(calls[0], ("f16", confirmed))  # the confirmed size, not the estimate
            self.assertNotIn(("f16", estimate), calls)
            self.assertLessEqual(int(chosen["ctx-size"]), 150000)
            # nothing loads at all: the confirmed f16 size stays the record
            q.confirm_flash_attn_probe = lambda *a, **k: {"fits": False}
            chosen, cache, draft = q.measure_speckv("m.gguf", "m", {"device": "CUDA1"}, {}, 1, {}, {}, confirmed, 4, 8192, {})
            self.assertEqual((int(chosen["ctx-size"]), int(chosen["parallel"]), chosen["cache-type-k"]), (confirmed, 4, "f16"))
        finally:
            q.P.read_gguf_metadata, q.P.kv_cache_bytes = saved[0], saved[1]
            if saved[2]: q.publish_speckv_probe = saved[2]
            if saved[3]: q.confirm_flash_attn_probe = saved[3]

    def test_fit_load_context_is_read_from_the_log(self):
        self.assertEqual(self.q.fitted_context(["llama_context:          n_ctx         = 102144"]), 102144)
        self.assertEqual(self.q.fitted_context(["srv load_model: initializing, n_slots = 8, n_ctx_slot = 16384, kv_unified = 'true'"]), 131072)
        self.assertIsNone(self.q.fitted_context(["nothing here"]))

    def test_confirm_takes_one_fit_load_and_skips_off_on_a_slow_link(self):
        # the 4090 on a PCIe gen2 x1 riser: ~60 s per load
        m = self.measured()
        calls = []
        def probe(pool, slots, attention):
            calls.append((pool, slots, attention))
            return {"fits": True, "pool": 50000 if pool == "fit" else pool, "slots": slots, "load_s": 61.0}
        pool, slots, on, off = self.q.confirm_measured(self.config, m, self.capacities, 200000, 8192, probe)
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0][0], "fit")
        self.assertEqual(pool, 50000)
        self.assertIsNone(off)
        calls[:] = []
        def fast(pool, slots, attention):
            calls.append((pool, slots, attention))
            return {"fits": True, "pool": 50000 if pool == "fit" else pool, "slots": slots, "load_s": 8.0}
        self.q.confirm_measured(self.config, m, self.capacities, 200000, 8192, fast)
        self.assertEqual([c[2] for c in calls], ["on", "off"])  # a fast card still compares attention modes

    def test_role_model_allowlist_limits_a_role_to_its_models(self):
        import tempfile, json as _json
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "role-models.json")
            saved = P.ROLE_MODELS
            try:
                P.ROLE_MODELS = path
                self.assertIsNone(P.role_model_allowlist("gpu4"))  # no file: unrestricted
                with open(path, "w") as f:
                    _json.dump({"gpu4": ["qwen3.8-27b-q5_k_m"], "gpu14": ["qwen3.8-27b-q5_k_m"]}, f)
                self.assertEqual(P.role_model_allowlist("gpu14"), {"qwen3.8-27b-q5_k_m"})
                self.assertIsNone(P.role_model_allowlist("gpu0"))  # unlisted role: unrestricted
            finally:
                P.ROLE_MODELS = saved

    def test_shared_pool_allows_more_slots_than_one_full_context_each(self):
        # qwen on the 4090: a ~29k pool must allow 4 kv-unified slots
        m = self.measured(rs=150)  # qwen3.8's recurrent state is ~150 MiB per sequence
        m["curve"] = [{"concurrency": 4, "tg": 140}, {"concurrency": 2, "tg": 96}]
        m["stream_cap"] = 4
        def probe(pool, slots, attention):
            return {"fits": True, "pool": 29440 if pool == "fit" else pool, "slots": slots, "load_s": 61.0}
        pool, slots, on, off = self.q.confirm_measured(self.config, m, self.capacities, 262144, 8192, probe)
        self.assertEqual((pool, slots), (29440, 4))

    def test_confirm_loads_are_bounded_when_nothing_fits(self):
        m = self.measured()
        calls = []
        def probe(pool, slots, attention):
            calls.append((pool, slots, attention))
            return {"fits": False}
        self.assertEqual(self.q.confirm_measured(self.config, m, self.capacities, 65536, 8192, probe)[0], 0)
        for slots in {c[1] for c in calls}:
            self.assertLessEqual(len([c for c in calls if c[1] == slots]), 4)  # fit load included
        self.assertLessEqual(len(calls), 8)

    def test_successful_confirm_uses_second_load_for_attention_comparison(self):
        calls = []
        def probe(pool, slots, attention):
            calls.append((pool, slots, attention))
            return {"fits": attention == "on", "pool": 30000 if pool == "fit" else pool, "slots": slots}
        result = self.q.confirm_measured(self.config, self.measured(), self.capacities, 65536, 8192, probe)
        self.assertEqual([c[2] for c in calls], ["on", "off"])
        self.assertTrue(result[2]["fits"])
        self.assertFalse(result[3]["fits"])

    def test_log_retention_sanitizes_names_and_progress_without_truncating_stderr(self):
        for i in range(23):
            self.q.failed_load("qwen", "CUDA5", 8192 + i, 4,
                               ["init: failed to open /secret/models/qwen.gguf\n"])
        directory = Path(self.q.FAILURE_LOG_ROOT) / "test-run"
        self.assertEqual(len(list(directory.glob("*.log"))), 20)
        last = directory / "qwen-CUDA5-8214x4.log"
        self.assertIn("/secret/models/qwen.gguf", last.read_text())
        progress = json.loads(Path(self.q.PROGRESS["path"]).read_text())
        self.assertEqual(progress["models"][0]["last_error"], "init: failed to open qwen.gguf")
        self.q.failed_load("qwen", "CUDA5", 8214, 4, ["second failure\n"])
        self.assertIn("second failure", last.read_text())
        self.assertEqual(len(list(directory.glob("*.log"))), 20)
        summary = self.q.error_summary(["init: failed at C:\\private\\models\\m.gguf\n"])
        self.assertEqual(summary, "init: failed at m.gguf")

    def test_stderr_write_failure_still_publishes_error(self):
        with mock.patch.object(self.q.os, "makedirs", side_effect=OSError("read only")), \
             mock.patch.object(self.q, "write_progress_document") as publish, \
             mock.patch.object(self.q.sys, "stderr", io.StringIO()):
            self.q.failed_load("qwen", "CUDA5", 8192, 1, ["cudaMalloc failed: out of memory\n"])
        self.assertIn("out of memory", self.q.PROGRESS["document"]["models"][0]["last_error"])
        publish.assert_called_once()

    def test_single_live_confirm_preserves_oom_and_uses_no_preflight_load(self):
        preset = {"device": "CUDA5", "ctx-size": "65536", "parallel": "8"}
        proc = FakeProcess(["allocating 1197.00 MiB on device 5: cudaMalloc failed: out of memory\n",
                            "server exiting due to model loading error\n"], failed=True)
        with mock.patch.object(self.q.subprocess, "Popen", return_value=proc) as start, \
             mock.patch.object(self.q.threading, "Thread", ImmediateThread), \
             mock.patch.object(P, "mmproj_path", return_value=None), \
             mock.patch.object(P, "loads_on_gpus", side_effect=AssertionError("duplicate preflight")), \
             mock.patch.object(self.q, "amd_memory", return_value=(0, False)):
            result = self.q.confirm_flash_attn_probe("/models/qwen.gguf", preset, {}, 30000, self.capacities)
        start.assert_called_once()
        self.assertFalse(result["fits"])
        self.assertEqual(result["deficit_mib"], 1197)
        self.assertIn("loading error", result["last_error"])
        self.assertTrue((Path(self.q.FAILURE_LOG_ROOT) / "test-run" / "qwen-CUDA5-65536x8.log").exists())

    def test_live_confirm_checks_buffers_offload_and_stops_the_process(self):
        preset = {"device": "CUDA5", "ctx-size": "8192", "parallel": "1"}
        for extra, expected in (([], True), (["CUDA5 compute buffer size = 4000 MiB\n"], False)):
            proc = FakeProcess(["offloaded 48/48 layers\n", "CUDA5 model buffer size = 19783 MiB\n"] + extra)
            with mock.patch.object(self.q.subprocess, "Popen", return_value=proc), \
                 mock.patch.object(self.q.threading, "Thread", ImmediateThread), \
                 mock.patch.object(self.q.time, "sleep"), \
                 mock.patch.object(P, "mmproj_path", return_value=None), \
                 mock.patch.object(self.q, "amd_memory", return_value=(0, False)), \
                 mock.patch.object(self.q.urllib.request, "urlopen", return_value=types.SimpleNamespace(status=200)), \
                 mock.patch.object(self.q, "_post", return_value={"timings": {"predicted_per_second": 10}}):
                result = self.q.confirm_flash_attn_probe("/models/qwen.gguf", preset, {}, 30000, self.capacities)
            self.assertEqual(result["fits"], expected)
            self.assertTrue(proc.done)

    def test_placement_failure_callback_receives_complete_stderr(self):
        log = ["CUDA5 model buffer size = 19783 MiB\n", "cudaMalloc failed: out of memory\n"]
        proc = FakeProcess(log, failed=True)
        captured, out = [], []
        with mock.patch.object(P.subprocess, "Popen", return_value=proc), \
             mock.patch.object(P.threading, "Thread", ImmediateThread), \
             mock.patch.object(P, "mmproj_path", return_value=None):
            result = P.loads_on_gpus("missing.gguf", {"device": "CUDA5"}, {},
                                     on_failure=lambda lines: captured.extend(lines), log_out=out)
        self.assertFalse(result)
        self.assertEqual(captured, log)
        self.assertEqual(out, log)

    def test_draft_pair_size_rejects_evidence_models_and_checks_probe_kv(self):
        preset = {"device": "CUDA5", "ctx-size": "8192"}
        sizes = {"main": int(16.42 * (1 << 30)), "draft": int(13.43 * (1 << 30))}
        with mock.patch.object(self.q.os.path, "getsize", side_effect=sizes.__getitem__), \
             mock.patch.object(P, "kv_cache_bytes", return_value=512 << 20) as kv:
            self.assertFalse(self.q.draft_fits("main", "draft", {}, {}, preset, self.capacities))
            self.assertEqual(kv.call_count, 2)
        sizes = {"main": 10 << 30, "draft": 2 << 30}
        with mock.patch.object(self.q.os.path, "getsize", side_effect=sizes.__getitem__), \
             mock.patch.object(P, "kv_cache_bytes", return_value=512 << 20):
            self.assertTrue(self.q.draft_fits("main", "draft", {}, {}, preset, self.capacities))
            self.assertFalse(self.q.draft_fits("main", "draft", {}, {}, preset, {"CUDA5": 12000}))

    def test_speckv_skips_oversize_draft_without_any_draft_load(self):
        meta = {"tokenizer.ggml.model": "llama", "tokenizer.ggml.tokens": ["a", "b"]}
        sizes = {"main": int(16.42 * (1 << 30)), "draft": int(13.43 * (1 << 30))}
        preset = {"device": "CUDA5", "ctx-size": "8192", "parallel": "1"}
        calls = []
        def probe(path, candidate, *args, **kwargs):
            calls.append(candidate)
            self.assertNotIn("model-draft", candidate)
            return {"fits": True, "served_tps": 100}
        with mock.patch.object(P, "read_gguf_metadata", return_value=meta), \
             mock.patch.object(self.q.os.path, "getsize", side_effect=sizes.__getitem__), \
             mock.patch.object(P, "kv_cache_bytes", return_value=512 << 20), \
             mock.patch.object(self.q, "confirm_flash_attn_probe", side_effect=probe), \
             mock.patch.object(self.q, "publish_speckv_probe"), \
             mock.patch.object(self.q.sys, "stdout", io.StringIO()) as output:
            _, _, draft = self.q.measure_speckv("main", "gemma", preset, {}, 30000, self.capacities,
                                               self.measured(), 8192, 1, 8192, {"main": "main", "draft": "draft"})
        self.assertEqual(len(calls), 2)  # only the two cache candidates
        self.assertEqual(draft["reason"], "draft does not fit")
        self.assertIn("draft does not fit", output.getvalue())

    def test_confirm_supports_short_trained_context_and_skips_impossible_budgets(self):
        calls = []
        def probe(pool, slots, attention):
            calls.append((pool, slots, attention))
            return {"fits": True, "pool": 4096 if pool == "fit" else pool, "slots": slots}
        result = self.q.confirm_measured(self.config, self.measured(), self.capacities, 4096, 4096, probe)
        self.assertEqual(result[:2], (4096, 1))
        self.assertEqual(len(calls), 2)
        calls[:] = []
        result = self.q.confirm_measured(self.config, self.measured(), {"CUDA5": 1000}, 65536, 8192, probe)
        self.assertEqual(result[0], 0)
        self.assertEqual(calls, [])

    def test_swa_target_sequence_count_constrains_test_parallel(self):
        measured = {"memory": {"CUDA5": {"model": 12000, "KV": 512, "SWA_KV": 4352}},
                    "context": 8192, "server_slots": 8, "swa": {"cells": 8704, "n_swa": 1024}}
        self.assertEqual(self.q.test_stream_cap(measured, ["CUDA5"], {"CUDA5": 16000}), 4)
        # 12000 + 512 KV + (1024*4+512)/2 SWA + 1024 safety fits;
        # increasing to five sequences does not.
        fixed, rate = self.q.memory_parts(measured["memory"], 8192, "CUDA5", 4, 8, measured["swa"])
        self.assertLessEqual(fixed + rate * 8192 + 1024, 16000)

    def test_error_summary_removes_quoted_paths_with_spaces_and_multiple_lines(self):
        lines = ["first error\nlast error at '/private/model files/m.gguf'\n"]
        self.assertEqual(self.q.error_summary(lines), "last error at 'm.gguf'")
        self.assertEqual(self.q.error_summary([r'error at "C:\private files\m.gguf"']), 'error at "m.gguf"')
        self.assertEqual(self.q.error_summary(["info: loaded"], "buffers exceed CUDA5"), "buffers exceed CUDA5")

    def test_auxiliary_memory_probe_uses_loaded_parallel_and_separate_swa(self):
        measured = self.measured(parallel=4)
        self.q.CARD_CAPACITY.update(self.capacities)
        def loads(path, preset, options, **kwargs):
            self.assertEqual(preset["parallel"], "4")
            self.assertLessEqual(int(preset["ctx-size"]), self.q.measured_pool_for_slots(
                self.config, measured, self.capacities, 4))
            kwargs["log_out"].extend(["creating SWA KV cache, size = 4608 cells\n",
                                      "CUDA5 KV buffer size = 2304 MiB\n",
                                      "creating non-SWA KV cache, size = 4096 cells\n",
                                      "CUDA5 KV buffer size = 81.92 MiB\n"])
            return True
        with mock.patch.object(P, "loads_on_gpus", side_effect=loads) as probe, \
             mock.patch.object(P, "mmproj_path", return_value=None):
            self.q.memory_probe("/models/qwen.gguf", self.config, measured, {}, {}, 65536)
        probe.assert_called_once()
        self.assertEqual(measured["kv_sample"]["context"], 4096)
        self.assertEqual(measured["kv_sample"]["memory"]["CUDA5"]["KV"], 81.92)
        self.assertEqual(measured["kv_sample"]["memory"]["CUDA5"]["SWA_KV"], 2304)

    def test_failed_cpu_state_probe_keeps_partial_stderr_but_returns_no_measurement(self):
        log = ["CPU RS buffer size = 100 MiB\n", "failed to allocate buffer of size 1048576\n"]
        proc = FakeProcess(log, failed=True)
        with mock.patch.object(self.q.subprocess, "Popen", return_value=proc):
            result = self.q._state_mib("/models/qwen.gguf", {}, 30000, {}, 8192, 8)
        self.assertIsNone(result)
        saved = Path(self.q.FAILURE_LOG_ROOT) / "test-run" / "qwen-none-8192x8.log"
        self.assertEqual(saved.read_text(), "".join(log))

    def test_draft_on_split_route_must_fit_first_device_as_well_as_total(self):
        preset = {"device": "CUDA0,CUDA5", "ctx-size": "8192", "tensor-split": "90,10"}
        sizes = {"main": 16 << 30, "draft": 8 << 30}
        with mock.patch.object(self.q.os.path, "getsize", side_effect=sizes.__getitem__), \
             mock.patch.object(P, "kv_cache_bytes", return_value=0):
            self.assertFalse(self.q.draft_fits("main", "draft", {}, {}, preset, {"CUDA0": 20000, "CUDA5": 24080}))
            preset["tensor-split"] = "10,90"
            self.assertTrue(self.q.draft_fits("main", "draft", {}, {}, preset, {"CUDA0": 20000, "CUDA5": 24080}))

    def test_quantized_cache_candidates_rebudget_rs_at_their_own_slots(self):
        measured = self.measured(parallel=4)
        original = json.loads(json.dumps(measured))
        pool, slots = self.q.cache_candidate_size(self.config, measured, self.capacities, .5, 200000)
        self.assertEqual(slots, 4)  # one full request + a margin per extra stream (2026-11-22)
        self.assertAlmostEqual(pool, self.q.measured_pool_for_slots(self.config, measured, self.capacities, slots) * 2, delta=1)
        self.assertEqual(measured, original)
        pool, slots = self.q.cache_candidate_size(self.config, measured, self.capacities, .5, 4096)
        self.assertEqual((pool, slots), (4096, 1))

    def test_speckv_q4_and_fitting_external_draft_use_measured_candidate_sizes(self):
        meta = {"tokenizer.ggml.model": "llama", "tokenizer.ggml.tokens": ["a", "b"]}
        preset = {"device": "CUDA5", "ctx-size": "8192", "parallel": "1"}
        sizes = {"main": 10 << 30, "draft": 1 << 30}
        calls = []
        def probe(path, candidate, *args, **kwargs):
            calls.append(dict(candidate))
            cache = candidate["cache-type-k"]
            self.assertLessEqual(int(candidate["parallel"]), 4)
            return {"fits": True, "served_tps": 130 if "model-draft" in candidate else
                    {"f16": 100, "q8_0": 120, "q4_0": 140}[cache],
                    "greedy_outputs": ["bad" if cache == "q4_0" else "good"]}
        def kv(meta, context, k, v):
            return {"f16": 512 << 20, "q8_0": 256 << 20, "q4_0": 128 << 20}[k]
        measured = self.measured(parallel=4)
        measured["stream_cap"] = 4
        with mock.patch.object(P, "read_gguf_metadata", return_value=meta), \
             mock.patch.object(self.q.os.path, "getsize", side_effect=sizes.__getitem__), \
             mock.patch.object(P, "kv_cache_bytes", side_effect=kv), \
             mock.patch.object(self.q, "confirm_flash_attn_probe", side_effect=probe), \
             mock.patch.object(self.q, "publish_speckv_probe"), \
             mock.patch.object(self.q.sys, "stdout", io.StringIO()):
            chosen, cache, draft = self.q.measure_speckv("main", "gemma", preset, {}, 30000, self.capacities,
                                                        measured, 8192, 1, 8192, {'main': 'main', 'draft': 'draft'})
        self.assertEqual(len(calls), 5)
        self.assertEqual(cache["winner"], "q8_0")
        self.assertTrue(draft["kept"])
        self.assertEqual(chosen["model-draft"], "draft")
        self.assertEqual([c["cache-type-k"] for c in calls[:3]], ["f16", "q8_0", "q4_0"])
        self.assertNotIn("model-draft", calls[-2])
        self.assertIn("model-draft", calls[-1])


if __name__ == "__main__":
    unittest.main()
