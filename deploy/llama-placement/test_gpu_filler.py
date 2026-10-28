import ast
import os
import tempfile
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
        filler = load({"calibrating", "quickcal_benchmarking"})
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


if __name__ == "__main__":
    unittest.main()
