import os
import re
import tempfile
import types
import unittest


HERE = os.path.dirname(__file__)


def load_helpers():
    path = os.path.join(HERE, "vram-gpu-onboard")
    names = {"normalize_pci", "parse_vulkan_summary", "amd_name_from_vulkan", "amd_name_from_lspci", "amd_name_from_pci_description", "amd_pci_ids_name"}
    with open(path, encoding="utf-8") as source:
        tree = __import__("ast").parse(source.read())
    module = types.ModuleType("amd_names")
    module.__dict__.update({"os": os, "re": re})
    selected = [node for node in tree.body if isinstance(node, __import__("ast").FunctionDef) and node.name in names]
    exec(compile(__import__("ast").fix_missing_locations(__import__("ast").Module(body=selected, type_ignores=[])), path, "exec"), module.__dict__)
    return module


class AMDNameFixtureTests(unittest.TestCase):
    def test_vulkan_summary_names_are_matched_by_pci(self):
        module = load_helpers()
        fixture = """GPU0:
\tdeviceName = AMD Radeon RX 7900 XT (RADV NAVI31)
\tpciDomain = 0
\tpciBus = 3
\tpciDevice = 0
\tpciFunction = 0
GPU1:
\tdeviceName = AMD Radeon RX 6900 XT (RADV NAVI21)
\tpciDomain = 0
\tpciBus = 4
\tpciDevice = 0
\tpciFunction = 0
"""
        self.assertEqual(module.amd_name_from_vulkan(fixture, "0000:03:00.0"), "AMD Radeon RX 7900 XT (RADV NAVI31)")
        self.assertEqual(module.amd_name_from_vulkan(fixture, "0000:04:00.0"), "AMD Radeon RX 6900 XT (RADV NAVI21)")

    def test_lspci_mm_and_pci_ids_fixture_names(self):
        module = load_helpers()
        lspci = '03:00.0 "VGA compatible controller" "Advanced Micro Devices, Inc. [AMD/ATI]" "Navi 31 [Radeon RX 7900 XT/7900 XTX]" "ASRock" "Device 1234"'
        self.assertEqual(module.amd_name_from_lspci(lspci), "AMD Radeon RX 7900 XT/7900 XTX")
        with tempfile.TemporaryDirectory() as root:
            path = os.path.join(root, "pci.ids")
            with open(path, "w", encoding="utf-8") as output:
                output.write("1002  Advanced Micro Devices, Inc. [AMD/ATI]\n\t744c  Navi 31 [Radeon RX 7900 XT/7900 XTX]\n\t73bf  Navi 21 [Radeon RX 6900 XT/6800 XT]\n")
            self.assertEqual(module.amd_pci_ids_name("0x744c", (path,)), "AMD Radeon RX 7900 XT/7900 XTX")
            self.assertEqual(module.amd_pci_ids_name("0x73bf", (path,)), "AMD Radeon RX 6900 XT/6800 XT")


if __name__ == "__main__":
    unittest.main()
