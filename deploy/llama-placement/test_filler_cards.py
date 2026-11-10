import importlib.machinery
import importlib.util
import io
import json
import os
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))


def load_filler():
    loader = importlib.machinery.SourceFileLoader("vram_gpu_filler", os.path.join(HERE, "vram-gpu-filler"))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


class FillerCardScopeTests(unittest.TestCase):
    def setUp(self):
        self.filler = load_filler()
        busy = json.dumps({"queue_running": [["job"]], "queue_pending": []}).encode()
        self.urlopen = mock.patch.object(self.filler.urllib.request, "urlopen",
                                         side_effect=lambda *a, **k: io.BytesIO(busy))
        self.urlopen.start()
        idle_speech = mock.Mock(stdout="")
        self.run = mock.patch.object(self.filler.subprocess, "run", return_value=idle_speech)
        self.run.start()

    def tearDown(self):
        mock.patch.stopall()

    def test_comfy_job_on_another_card_leaves_this_filler_mining(self):
        with mock.patch.object(self.filler, "listener_cards", return_value={"GPU-a4500"}):
            self.assertFalse(self.filler.other_gpu_work("GPU-5090"))

    def test_comfy_job_on_this_card_stops_the_filler(self):
        with mock.patch.object(self.filler, "listener_cards", return_value={"GPU-a4500"}):
            self.assertTrue(self.filler.other_gpu_work("GPU-a4500"))

    def test_unpinned_comfy_stops_every_filler(self):
        with mock.patch.object(self.filler, "listener_cards", return_value=None):
            self.assertTrue(self.filler.other_gpu_work("GPU-5090"))

    def test_legacy_pci_filler_stays_conservative(self):
        with mock.patch.object(self.filler, "listener_cards", return_value={"GPU-a4500"}):
            self.assertTrue(self.filler.other_gpu_work("05:00.0"))

    def test_listener_cards_reads_uuid_pin_from_the_listening_process(self):
        ss = mock.Mock(stdout='LISTEN 0 128 127.0.0.1:8188 0.0.0.0:* users:(("python3",pid=233,fd=7))\n')
        environ = b"PATH=/usr/bin\0CUDA_VISIBLE_DEVICES=GPU-a4500\0"
        with mock.patch.object(self.filler.subprocess, "run", return_value=ss), \
                mock.patch("builtins.open", mock.mock_open(read_data=environ)):
            self.assertEqual(self.filler.listener_cards(8188), {"GPU-a4500"})
        environ = b"CUDA_VISIBLE_DEVICES=0\0"
        with mock.patch.object(self.filler.subprocess, "run", return_value=ss), \
                mock.patch("builtins.open", mock.mock_open(read_data=environ)):
            self.assertIsNone(self.filler.listener_cards(8188))


if __name__ == "__main__":
    unittest.main()
