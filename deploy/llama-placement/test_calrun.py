import importlib.machinery
import ast
import builtins
import json as json_module
import json
import os
import signal
import sys
import types
import unittest
from unittest import mock

HERE = os.path.dirname(__file__)
quick_tree = ast.parse(open(os.path.join(HERE, "vram-llama-quickcal"), encoding="utf-8").read())
quick_functions = {node.name: node for node in quick_tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}
quick_module = ast.Module(body=[quick_functions[name] for name in ("load_job", "selected_job_cards", "calibration_output_path")], type_ignores=[])
quick = {"json": json_module, "os": os, "re": __import__("re")}
exec(compile(ast.fix_missing_locations(quick_module), "vram-llama-quickcal", "exec"), quick)
runner = importlib.machinery.SourceFileLoader("calrun_runner", os.path.join(HERE, "vram-llama-calrun")).load_module()


def job(**overrides):
    value = {"run_id": "cal-123", "accelerator_ids": ["node-gpu0"], "models": ["model-a"],
             "prompt_tokens": [128, 512], "output_tokens": 64, "slots": [1, 4], "speckv": False,
             "kv_types": ["f16"], "draft": False, "budget_seconds": 600, "apply": False}
    value.update(overrides)
    return value


class CalrunTests(unittest.TestCase):
    def test_job_file_parsing_and_apply_output(self):
        with mock.patch.object(builtins, "open", mock.mock_open(read_data=json_module.dumps(job()))):
            parsed = quick["load_job"]("job.json")
        with mock.patch.object(builtins, "open", mock.mock_open(read_data=json_module.dumps(job(run_id="../unsafe")))):
            with self.assertRaises(ValueError):
                quick["load_job"]("job.json")
        self.assertEqual(parsed["run_id"], "cal-123")
        self.assertEqual(quick["calibration_output_path"](parsed, "/live.json").replace("\\", "/"), "/var/lib/vram-governor/calibration-runs/cal-123.json")
        self.assertEqual(quick["calibration_output_path"](job(apply=True), "/live.json"), "/live.json")

    def test_selected_cards_are_restricted(self):
        cards = [("card0", 24000), ("card1", 16000), ("card2", 12000)]
        identities = {"card0": "gpu0", "card1": "gpu1", "card2": "gpu2"}
        selected = quick["selected_job_cards"](cards, identities, job(accelerator_ids=["node-gpu1", "node-gpu2"]))
        self.assertEqual([row[0] for row in selected], ["card1", "card2"])

    def test_router_selection_includes_split_routes_using_selected_card(self):
        config = {"llamacpp": {"servers": [
            {"journal_unit": "llama-one.service", "accelerator_index": 0},
            {"journal_unit": "llama-split.service", "accelerator_index": 1, "companion_accelerator_indexes": [0]},
            {"journal_unit": "llama-two.service", "accelerator_index": 2},
        ]}}
        fake_yaml = types.SimpleNamespace(safe_load=lambda stream: config)
        with mock.patch.dict(sys.modules, {"yaml": fake_yaml}), \
             mock.patch.object(runner, "AGENT_CONFIG", "node-agent.yaml"), \
             mock.patch.object(builtins, "open", mock.mock_open(read_data="config")):
            units = runner.router_units(job(accelerator_ids=["node-a-gpu0"]))
        self.assertEqual(units, ["llama-one.service", "llama-split.service"])

    def test_drain_waits_for_processing_slots_before_returning(self):
        config = {"llamacpp": {"servers": [{"journal_unit": "llama-one.service", "endpoint": "http://127.0.0.1:8200"}]}}
        fake_yaml = types.SimpleNamespace(safe_load=lambda stream: config)
        responses = [json.dumps([{"is_processing": True}]), json.dumps([{"is_processing": False}])]
        class Response:
            def __init__(self, value): self.value = value
            def __enter__(self): return self
            def __exit__(self, *args): pass
            def read(self, limit): return self.value.encode()
        opened = []
        def urlopen(url, timeout):
            opened.append(url)
            return Response(responses.pop(0))
        with mock.patch.dict(sys.modules, {"yaml": fake_yaml}), \
             mock.patch.object(runner, "AGENT_CONFIG", "node-agent.yaml"), \
             mock.patch.object(builtins, "open", mock.mock_open(read_data="config")), \
             mock.patch.object(runner.urllib.request, "urlopen", side_effect=urlopen), \
             mock.patch.object(runner.time, "sleep") as sleep:
            runner.wait_for_routers_idle(job(), ["llama-one.service"])
        self.assertEqual(len(opened), 2)
        sleep.assert_called_once()

    def test_runner_restarts_routers_after_failure_and_cancel(self):
        calls = []
        def systemctl(args, **kwargs):
            calls.append((args[1], args[2]))
            return mock.Mock(returncode=0)
        class FailedChild:
            pid = 777
            def wait(self): return 3
            def poll(self): return 3
        progress_open = mock.mock_open(read_data='{"models":[{"model":"model-a","phase":"failed"}]}')
        failed_state = mock.Mock()
        patches = [mock.patch.object(runner, "parse_job", return_value=job()), mock.patch.object(runner, "router_units", return_value=["llama-one.service"]), mock.patch.object(runner, "wait_for_routers_idle"), mock.patch.object(runner, "write_state", failed_state), mock.patch.object(runner, "RUN_DIR", "."), mock.patch.object(runner, "LOCK", "lock"), mock.patch.object(runner, "PID", "pid"), mock.patch.object(runner, "STATE", "progress"), mock.patch.object(runner.os, "makedirs"), mock.patch.object(runner.os, "unlink"), mock.patch.object(builtins, "open", progress_open), mock.patch.object(runner.subprocess, "run", side_effect=systemctl), mock.patch.object(runner.subprocess, "Popen", return_value=FailedChild())]
        with patches[0], patches[1], patches[2], patches[3], patches[4], patches[5], patches[6], patches[7], patches[8], patches[9], patches[10], patches[11], patches[12]:
            runner.run_job("job.json")
        self.assertIn(("start", "llama-one.service"), calls, repr(failed_state.call_args))
        self.assertEqual(failed_state.call_args.args[1], "failed")

        calls.clear()
        class CancelChild:
            pid = 778
            def __init__(self): self.done = False
            def wait(self):
                signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)
                self.done = True
                return -signal.SIGTERM
            def poll(self): return None if not self.done else -signal.SIGTERM
        cancelled_state = mock.Mock()
        with patches[0], patches[1], patches[2], mock.patch.object(runner, "write_state", cancelled_state), patches[4], patches[5], patches[6], patches[7], patches[8], patches[9], patches[10], mock.patch.object(runner.subprocess, "run", side_effect=systemctl), mock.patch.object(runner.subprocess, "Popen", return_value=CancelChild()), mock.patch.object(runner.os, "killpg", create=True) as killpg:
            runner.run_job("job.json")
        killpg.assert_called_with(778, signal.SIGTERM)
        self.assertIn(("start", "llama-one.service"), calls)
        self.assertEqual(cancelled_state.call_args.args[1], "cancelled")


if __name__ == "__main__":
    unittest.main()
