"""Offline regression tests; no GPUs, router or controller required."""
import configparser
import io
import importlib.machinery
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
loader = importlib.machinery.SourceFileLoader("placement", str(HERE / "vram-llama-placement"))
spec = importlib.util.spec_from_loader(loader.name, loader)
P = importlib.util.module_from_spec(spec)
loader.exec_module(P)


class PrefixTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.model = str(Path(self.tmp.name) / "model.gguf")
        Path(self.model).write_bytes(b"model")
        self.placed = {"device": "CUDA0", "ctx-size": "8192", "parallel": "1"}
        self.cards = [("CUDA0", 24000)]
        self.flags = {"ctx-checkpoints": "8", "checkpoint-min-step": "0"}
        self.cache = str(Path(self.tmp.name) / "cache.json")
        for target, value in [("CALIBRATION", self.cache), ("read_gguf_metadata", lambda _: {"general.architecture": "test", "test.ssm": True}), ("job_sizes", lambda: {}), ("subprocess.run", lambda *a, **k: subprocess.CompletedProcess([], 0, "build", ""))]:
            obj, attr = (P.subprocess, "run") if target == "subprocess.run" else (P, target)
            mock = patch.object(obj, attr, value)
            mock.start()
            self.addCleanup(mock.stop)

    def measure(self, fail=False):
        def loads(path, preset, options, memory, capacities, reuse_probe):
            if fail:
                return False
            memory["CUDA0"] = {"model": 1}
            reuse_probe["result"].update(prompt_ms=10 if "ctx-checkpoints" in preset else 20, cached_tokens=100)
            return True
        with patch.object(P, "loads_on_gpus", side_effect=loads) as probe:
            result = P.measured_prefix_settings("model", self.model, self.placed, {}, self.cards, allow_probe=True)
        self.assertTrue(probe.called)
        return result

    def test_start_uses_matching_cache_without_probe(self):
        self.assertEqual(self.measure(), self.flags)
        with patch.object(P, "loads_on_gpus", side_effect=AssertionError("startup probed")):
            self.assertEqual(P.measured_prefix_settings("model", self.model, self.placed, {}, self.cards), self.flags)
            out = str(Path(self.tmp.name) / "preset.ini")
            with patch.multiple(P, BASE=out + ".base", OUT=out, POOLS=out + ".json", models=lambda: {"model": self.model}, devices=lambda: self.cards, placement=lambda *a: ({"device": "CUDA0"}, "test"), context_pool=lambda *a: (8192, 1, 8192, {}), with_mtp=lambda *a: (8192, 1, 8192, {}, "")), patch.dict(os.environ, {"VG_LLAMA_ROLE": ""}), patch.object(sys, "argv", ["placement"]):
                # Include kv-unified in the cache identity used by main.
                placed = dict(self.placed, **{"kv-unified": "1"})
                with patch.object(P, "loads_on_gpus", side_effect=lambda *a, **k: False):
                    P.measured_prefix_settings("model", self.model, placed, {}, self.cards, allow_probe=True)
                data = P.load_calibration()
                key = next(k for k in data if '"kv-unified"' in k)
                data[key] = {"flags": self.flags}
                P.save_calibration(data)
                P.main()
                self.assertIn("ctx-checkpoints = 8", Path(out).read_text())
                with patch.object(sys, "argv", ["placement", "--calibrate-prefix"]):
                    self.assertEqual(P.main(), 0)
                    old = Path(out).read_text().replace("ctx-checkpoints = 8\n", "")
                    Path(out).write_text(old)
                    self.assertEqual(P.main(), 10)
                    self.assertEqual(Path(out).read_text(), old)
                Path(self.cache).unlink()
                P.main()
                self.assertNotIn("ctx-checkpoints", Path(out).read_text())
                self.assertNotIn("swa-full", Path(out).read_text())
                self.assertNotIn("cache-idle-slots", Path(out).read_text())

    def test_non_role_run_publishes_placed_model_pool(self):
        out = str(Path(self.tmp.name) / "preset.ini")
        pools_path = str(Path(self.tmp.name) / "pools.json")
        expected = {"pool_tokens": 12288, "slots": 3, "max_request_tokens": 8192, "vision": False}
        with patch.multiple(
            P,
            BASE=out + ".base",
            OUT=out,
            POOLS=pools_path,
            models=lambda: {"model": self.model},
            devices=lambda: self.cards,
            placement=lambda *a: (dict(self.placed), "test placement"),
            context_pool=lambda *a: (12288, 3, 8192, {}),
            with_mtp=lambda *a: (12288, 3, 8192, {}, ""),
        ), patch.dict(os.environ, {"VG_LLAMA_ROLE": ""}), patch.object(sys, "argv", ["placement"]):
            P.main()

        self.assertEqual(json.loads(Path(pools_path).read_text()), {"model": expected})

    def test_mismatched_identity_uses_plain_preset(self):
        self.measure()
        with patch.object(P, "loads_on_gpus", side_effect=AssertionError("cache miss probed")):
            for placed in [dict(self.placed, parallel="2"), dict(self.placed, device="Vulkan1"), dict(self.placed, **{"ctx-size": "16384"})]:
                self.assertEqual(P.measured_prefix_settings("model", self.model, placed, {}, self.cards), {})
            with patch.object(P.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "new build", "")):
                self.assertEqual(P.measured_prefix_settings("model", self.model, self.placed, {}, self.cards), {})
            Path(self.model).write_bytes(b"changed model")
            self.assertEqual(P.measured_prefix_settings("model", self.model, self.placed, {}, self.cards), {})

    def test_probe_deadline_uses_first_sample_and_kills_server(self):
        clock = [0.0]
        sample_time = [3.0]
        timers = []
        class Timer:
            def __init__(self, remaining, callback):
                self.remaining, self.callback = remaining, callback
                timers.append(self)
            def start(self):
                pass
            def cancel(self):
                pass
        class Process:
            stderr = ["offloaded 1/1 layers\n", "CUDA0 model buffer size = 1 MiB\n"]
            killed = False
            def poll(self):
                return None
            def kill(self):
                self.killed = True
            def wait(self, timeout=None):
                return 0
        proc = Process()
        def urlopen(request, timeout):
            if isinstance(request, str):
                clock[0] = 2.0
                response = io.BytesIO()
                response.status = 200
                return response
            clock[0] = sample_time[0]
            return io.StringIO(json.dumps({"usage": {"completion_tokens": 128, "prompt_tokens_details": {"cached_tokens": 100}}, "timings": {"prompt_ms": 1000}}))
        budget = {"started": 0, "deadline": 600, "candidates": 3}
        with patch.object(P.subprocess, "Popen", return_value=proc), patch.object(P, "mmproj_path", return_value=None), patch.object(P.threading, "Timer", Timer), patch.object(P.time, "monotonic", side_effect=lambda: clock[0]), patch.object(P.urllib.request, "urlopen", side_effect=urlopen):
            self.assertTrue(P.loads_on_gpus(self.model, self.placed, {}, reuse_probe={"length": 256, "warm_tokens": 128, "result": {}, "budget": budget}))
            clock[0] = 0
            sample_time[0] = 20
            timed_out_budget = {"started": 0, "deadline": 600, "candidates": 3}
            self.assertFalse(P.loads_on_gpus(self.model, self.placed, {}, reuse_probe={"length": 256, "warm_tokens": 128, "result": {}, "budget": timed_out_budget}))
        self.assertEqual(budget["load_s"], 2)
        self.assertEqual(budget["prefill_s"], 1)
        self.assertEqual(budget["deadline"], 12)
        self.assertEqual([t.remaining for t in timers], [600, 9, 600])
        self.assertTrue(proc.killed)
        # The watchdog terminates a blocked server, including during bootstrap.
        proc.killed = False
        timers[-1].callback()
        self.assertTrue(proc.killed)

    def test_atomic_cache_and_failed_probe(self):
        real_replace = os.replace
        def replace(src, dst):
            self.assertEqual(Path(src).parent, Path(dst).parent)
            self.assertNotEqual(src, dst)
            self.assertTrue(json.loads(Path(src).read_text()))
            self.assertFalse(Path(dst).exists())
            real_replace(src, dst)
        with patch.object(P.os, "replace", side_effect=replace) as replace_mock:
            self.measure(fail=True)
        replace_mock.assert_called_once()
        self.assertEqual(next(iter(P.load_calibration().values()))["flags"], {})
        self.assertEqual(list(Path(self.tmp.name).glob("cache.json.*")), [])

    def test_winner_comparison(self):
        self.assertTrue(P.prefix_changed({}, self.flags, {}))
        self.assertFalse(P.prefix_changed(self.flags, self.flags, {}))
        self.assertTrue(P.prefix_changed(self.flags, {}, {}))
        self.assertFalse(P.prefix_changed(self.flags, {}, self.flags))

    @unittest.skipIf(os.name == "nt", "POSIX shell integration requires Unix")
    def test_autocal_prefix_predicate_in_shell(self):
        text = (HERE / "vram-llama-autocal").read_text()
        function = re.search(r"prefix_regeneration_needed\(\) \{.*?^\}", text, re.M | re.S).group()
        bash = shutil.which("bash")
        if not bash:
            self.skipTest("bash is unavailable")
        for status, stopped, ack, expected in [(10, " router", "token", 0), (0, " router", "token", 1), (10, "", "token", 1), (10, " router", "stale", 1)]:
            script = function + '\ncat() { echo "$ACK"; }\nprefix_regeneration_needed "$STATUS" router\n'
            env = dict(os.environ, STATUS=str(status), stopped=stopped, ACK=ack, token="token", MAINTENANCE="unused")
            self.assertEqual(subprocess.call([bash, "-c", script], env=env), expected)

    def test_autocal_requests_regeneration_only_changed_idle_fenced(self):
        text = (HERE / "vram-llama-autocal").read_text()
        self.assertLess(text.index('idle || { echo "router became busy before calibration'), text.index('systemctl stop "$unit"'))
        self.assertLess(text.index('systemctl stop "$unit"'), text.index('--calibrate-prefix &'))
        # the decisive check runs under the acknowledged fence; an earlier
        # passive --prefix-check only decides whether to request the fence
        self.assertLess(text.index('if ! python3 - "$MAINTENANCE.ack"'), text.index('--prefix-check && prefix_pending=1'))
        self.assertLess(text.index('pending_work ||'), text.index('if ! python3 - "$MAINTENANCE.ack"'))


if __name__ == "__main__":
    unittest.main()
