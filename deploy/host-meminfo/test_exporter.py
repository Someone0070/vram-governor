"""Dependency-free fixture and atomic-publication tests."""
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest import mock

spec = importlib.util.spec_from_file_location(
    "host_exporter", Path(__file__).with_name("warm-keeper-host-meminfo.py"))
exporter = importlib.util.module_from_spec(spec)
spec.loader.exec_module(exporter)


class ExporterTests(unittest.TestCase):
    def test_meminfo_and_optional_arc(self):
        with tempfile.TemporaryDirectory() as directory:
            proc = Path(directory)
            (proc / "meminfo").write_text(
                "MemTotal: 131072000 kB\nMemAvailable: 5242880 kB\n", encoding="ascii")
            sample = exporter.snapshot(proc)
            self.assertEqual(sample["mem_total_bytes"], 131072000 * 1024)
            self.assertEqual(sample["mem_available_bytes"], 5242880 * 1024)
            self.assertEqual(sample["arc_size_bytes"], 0)
            self.assertEqual(sample["arc_c_min_bytes"], 0)
            stats = proc / "spl/kstat/zfs/arcstats"
            stats.parent.mkdir(parents=True)
            stats.write_text(
                "13 1 0x01 99 4752 1 1\nname type data\nsize 4 17179869184\nc_min 4 4294967296\n",
                encoding="ascii")
            sample = exporter.snapshot(proc)
            self.assertEqual(sample["arc_size_bytes"], 17179869184)
            self.assertEqual(sample["arc_c_min_bytes"], 4294967296)
            self.assertIsNotNone(exporter.datetime.datetime.fromisoformat(sample["updated"]).tzinfo)
            stats.write_text("size 4 42\n", encoding="ascii")
            with self.assertRaises(ValueError):
                exporter.snapshot(proc)

    def test_atomic_replacement_and_failure_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "meminfo.json"
            exporter.publish(output, {"version": 1})
            replace = os.replace

            def inspect_replace(source, destination):
                self.assertEqual(Path(source).parent, output.parent)
                self.assertEqual(json.loads(output.read_text())["version"], 1)
                self.assertEqual(json.loads(Path(source).read_text())["version"], 2)
                replace(source, destination)

            with mock.patch.object(exporter.os, "replace", side_effect=inspect_replace):
                exporter.publish(output, {"version": 2})
            self.assertEqual(json.loads(output.read_text())["version"], 2)
            with mock.patch.object(exporter.os, "replace", side_effect=OSError("failed")):
                with self.assertRaises(OSError):
                    exporter.publish(output, {"version": 3})
            self.assertEqual(json.loads(output.read_text())["version"], 2)
            self.assertEqual(list(output.parent.iterdir()), [output])

    def test_two_second_loop(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "meminfo.json"
            with mock.patch("sys.argv", ["exporter", "--output", str(output)]):
                with mock.patch.object(exporter, "snapshot", return_value={"ok": True}):
                    with mock.patch.object(exporter.time, "monotonic", side_effect=[0, 0.25]):
                        with mock.patch.object(exporter.time, "sleep", side_effect=KeyboardInterrupt) as sleep:
                            with self.assertRaises(KeyboardInterrupt):
                                exporter.main()
                            sleep.assert_called_once_with(1.75)
            self.assertEqual(json.loads(output.read_text()), {"ok": True})


if __name__ == "__main__":
    unittest.main()
