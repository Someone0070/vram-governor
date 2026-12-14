import json
import os
import tempfile
import types
import unittest

from test_roles_stability import HERE, selected_module


class GPUUUIDTableTests(unittest.TestCase):
    def run_case(self, initial, gpus):
        state = dict(initial)
        def write(path, content):
            state.clear()
            state.update(json.loads(content))
        onboard = selected_module("vram-gpu-onboard", {"stable_indexes"}, {
            "read_index": lambda: dict(state), "write": write, "INDEX": "unused", "json": json,
            "uuid_key": lambda value: value if not value or value.startswith("GPU-") else "GPU-" + value,
        })
        result = onboard.stable_indexes(gpus)
        return result, state

    def test_shared_index_fixtures(self):
        cases = [
            ({"0000:04:00.0": 4}, [("0000:04:00.0", "nvidia", "3080 Ti", "uuid-a")], "uuid-a", 4),
            ({"GPU-uuid-a": 4, "0000:04:00.0": 4}, [("0000:05:00.0", "nvidia", "5090", "uuid-a")], "uuid-a", 4),
            ({"GPU-uuid-a": 4, "0000:04:00.0": 4}, [("0000:04:00.0", "nvidia", "2080 Ti", "uuid-b")], "uuid-b", 0),
            ({"0000:04:00.0": 4}, [("0000:04:00.0", "amd", "RX", "")], "0000:04:00.0", 4),
        ]
        for initial, gpus, key, expected in cases:
            with self.subTest(key=key):
                table, saved = self.run_case(initial, gpus)
                table_key = key if key.startswith("0000:") else f"GPU-{key}"
                self.assertEqual(table[table_key], expected)
                self.assertEqual(saved[table_key], expected)

    def test_reserved_card_is_excluded_from_speech_maps(self):
        onboard = selected_module("vram-gpu-onboard", {"speech_device_maps"}, {
            "normalize_pci": lambda value: value.lower(), "cuda_pci": lambda: [], "vulkan_pci": lambda: [],
            "uuid_key": lambda value: value if not value or value.startswith("GPU-") else "GPU-" + value,
        })
        gpus = [("0000:04:00.0", "nvidia", "Mining", "uuid-miner"), ("0000:05:00.0", "amd", "LB", "")]
        maps = onboard.speech_device_maps(gpus[1:], {"GPU-uuid-miner": 7, "0000:05:00.0": 2}, ["0000:04:00.0", "0000:05:00.0"], [])
        self.assertEqual(maps[0], "gpu2=1")


if __name__ == "__main__":
    unittest.main()
