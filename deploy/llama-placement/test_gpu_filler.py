import ast
import os
import tempfile
import time
import types
import unittest

HERE = os.path.dirname(__file__)


def load(names):
    path = os.path.join(HERE, "vram-gpu-filler")
    with open(path, encoding="utf-8") as source:
        tree = ast.parse(source.read())
    module = types.ModuleType("filler")
    module.os = os
    module.json = __import__("json")
    module.time = time
    module.log = lambda message: module.logs.append(message)
    module.logs = []
    module.STALE_FENCE_LOGGED = False
    body = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in names]
    exec(compile(ast.fix_missing_locations(ast.Module(body=body, type_ignores=[])), path, "exec"), module.__dict__)
    return module


class FillerCalibrationSignalTests(unittest.TestCase):
    def proc(self, root, pid, *args):
        os.makedirs(os.path.join(root, str(pid)))
        with open(os.path.join(root, str(pid), "cmdline"), "wb") as f:
            f.write(b"\0".join(arg.encode() for arg in args) + b"\0")

    def test_dry_quickcal_does_not_stop_the_miner(self):
        # 2026-10-28: the hourly autocal ran `quickcal --check` and stopped the
        # miner for ~45 s every hour although nothing touched the GPU.
        filler = load({"quickcal_benchmarking"})
        with tempfile.TemporaryDirectory() as root:
            self.proc(root, 10, "python3", "/usr/local/sbin/vram-llama-quickcal", "--check")
            self.proc(root, 11, "python3", "/usr/local/sbin/vram-llama-quickcal", "--dry-run")
            self.proc(root, 12, "bash", "/usr/local/sbin/vram-llama-autocal")
            self.assertFalse(filler.quickcal_benchmarking(root))
            self.proc(root, 13, "python3", "/usr/local/sbin/vram-llama-quickcal", "--missing", "--budget-seconds", "900")
            self.assertTrue(filler.quickcal_benchmarking(root))

    def test_acknowledged_maintenance_fence_counts_as_calibrating(self):
        filler = load({"calibrating", "quickcal_benchmarking", "calibration_process_alive", "calibration_holds"})
        with tempfile.TemporaryDirectory() as root:
            marker = os.path.join(root, "maint")
            filler.MAINTENANCE = marker
            filler.quickcal_benchmarking = lambda proc="/proc": False
            self.assertFalse(filler.calibrating())
            with open(marker, "w") as f:
                f.write('{"token": "tok-1", "idle_seconds": 3600}\n')  # autocal's marker format
            self.assertFalse(filler.calibrating())  # fence requested, not acknowledged
            with open(marker + ".ack", "w") as f:
                f.write("tok-0\n")
            self.assertFalse(filler.calibrating())  # stale ack
            with open(marker + ".ack", "w") as f:
                f.write("tok-1\n")
            self.assertTrue(filler.calibrating())

    def test_stale_acknowledged_fence_without_process_is_ignored_after_sixty_seconds(self):
        filler = load({"calibrating", "calibration_process_alive", "quickcal_benchmarking", "calibration_holds"})
        with tempfile.TemporaryDirectory() as root:
            marker = os.path.join(root, "fence")
            with open(marker, "w", encoding="utf-8") as stream:
                stream.write('{"token":"tok-stale"}')
            with open(marker + ".ack", "w", encoding="utf-8") as stream:
                stream.write("tok-stale")
            old = time.time() - 61
            os.utime(marker, (old, old))
            filler.MAINTENANCE = marker
            filler.calibration_process_alive = lambda proc="/proc": False
            filler.quickcal_benchmarking = lambda proc="/proc": False
            self.assertFalse(filler.calibrating("CUDA4"))
            self.assertTrue(any("ignored stale calibration fence" in line for line in filler.logs))

    def test_calibration_holds_only_the_cards_it_uses(self):
        # 2026-11-19: the 5090 finished calibrating and sat idle, not mining,
        # until the 4090 was done too.
        filler = load({"calibration_holds"})
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "calibration.json")
            def write(doc):
                with open(path, "w") as f:
                    __import__("json").dump(doc, f)
            write({"outcome": "running", "cards_in_use": ["CUDA5"]})
            self.assertFalse(filler.calibration_holds("CUDA1", path))
            self.assertTrue(filler.calibration_holds("CUDA5", path))
            write({"outcome": "running"})  # an older quickcal: every card held
            self.assertTrue(filler.calibration_holds("CUDA1", path))
            write({"outcome": "running", "cards_in_use": []})
            self.assertTrue(filler.calibration_holds(None, path))  # unknown card: held
            os.remove(path)
            self.assertTrue(filler.calibration_holds("CUDA1", path))  # unreadable: held

    def test_load_pinned_to_another_card_does_not_stop_this_miner(self):
        filler = load({"targets_other_card"})
        with tempfile.TemporaryDirectory() as root:
            self.proc(root, 20, "llama-server", "--port", "1", "-dev", "CUDA5")
            self.proc(root, 21, "llama-server", "--device", "CUDA1,CUDA5")
            self.proc(root, 22, "llama-server", "--models-dir", "/x")
            self.assertTrue(filler.targets_other_card(20, "CUDA1", root))
            self.assertFalse(filler.targets_other_card(21, "CUDA1", root))
            self.assertFalse(filler.targets_other_card(22, "CUDA1", root))  # no device list: may use any card
            self.assertFalse(filler.targets_other_card(20, None, root))


if __name__ == "__main__":
    unittest.main()
