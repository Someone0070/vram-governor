import importlib.machinery
import importlib.util
import os
import unittest

HERE = os.path.dirname(__file__)
loader = importlib.machinery.SourceFileLoader("srbminer_update", os.path.join(HERE, "srbminer-update"))
spec = importlib.util.spec_from_loader("srbminer_update", loader)
U = importlib.util.module_from_spec(spec)
loader.exec_module(U)


class SrbminerUpdateTests(unittest.TestCase):
    def test_versions_from_tags_and_directories(self):
        self.assertEqual(U.version_of("3.8.2"), (3, 8, 2))
        self.assertEqual(U.version_of("v3.10.0"), (3, 10, 0))
        self.assertEqual(U.version_of("/opt/srbminer/SRBMiner-Multi-3-8-0"), (3, 8, 0))
        self.assertGreater(U.version_of("3.10.0"), U.version_of("3.9.9"))  # numeric, not text
        self.assertIsNone(U.version_of("current"))

    def test_picks_official_linux_tarball_only(self):
        release = {"assets": [
            {"name": "SRBMiner-Multi-3-8-2-Linux.tar.md5"},
            {"name": "srbminer_custom-3.8.2.tar.gz"},
            {"name": "SRBMiner-Multi-3-8-2-win64.zip"},
            {"name": "SRBMiner-Multi-3-8-2-Linux.tar.gz", "digest": "sha256:" + "0" * 64},
        ]}
        self.assertEqual(U.linux_asset(release)["name"], "SRBMiner-Multi-3-8-2-Linux.tar.gz")
        self.assertIsNone(U.linux_asset({"assets": [{"name": "srbminer_custom-3.8.2.tar.gz"}]}))

    def test_api_port_from_miner_command(self):
        self.assertEqual(U.api_port("/opt/srbminer/current/SRBMiner-MULTI --api-enable --api-port 21551"), 21551)
        self.assertIsNone(U.api_port("/opt/srbminer/current/SRBMiner-MULTI --api-enable"))

    def test_unverified_download_is_refused(self):
        with self.assertRaises(RuntimeError):
            U.download({"name": "x.tar.gz", "browser_download_url": "http://invalid/"}, os.devnull)


if __name__ == "__main__":
    unittest.main()
