"""VRAM gate of the speech server: a card held by another runtime must give a
retryable 503 ("out of memory" in the message, as the LB's speech adapter
retries), never a worker load that dies with a 500. Run: py -m pytest"""

import os
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
if "numpy" not in sys.modules:
    try:
        import numpy  # noqa: F401
    except ImportError:  # the gate does not need it
        sys.modules["numpy"] = types.ModuleType("numpy")

import pytest

import vg_speech_server as speech


class FakeProc:
    def poll(self):
        return None


class FakeWorker:
    def __init__(self, loaded=False, error=None):
        self.proc = FakeProc() if loaded else None
        self.error, self.calls, self.stopped = error, 0, 0

    def call(self, request, timeout=1800, on_progress=None):
        self.calls += 1
        if self.error:
            raise RuntimeError(self.error)
        return {"text": "ok", "segments": [], "words": None}

    def stop(self):
        self.stopped += 1
        self.proc = None


@pytest.fixture
def card(monkeypatch):
    """A fake card: free MiB from a list (one per poll), no real waiting."""
    state = {"free": [100], "polls": 0}

    def free(cuda):
        state["polls"] += 1
        values = state["free"]
        return values[min(state["polls"] - 1, len(values) - 1)]

    monkeypatch.setattr(speech, "free_vram_mib", free)
    monkeypatch.setattr(speech, "vram_holders", lambda cuda: "llama-server pid 36113 23568 MiB")
    monkeypatch.setattr(speech, "VRAM_WAIT_S", 3)
    clock = {"t": 1000.0}
    monkeypatch.setattr(speech.time, "time", lambda: clock["t"])
    monkeypatch.setattr(speech.time, "sleep", lambda s: clock.__setitem__("t", clock["t"] + s))
    monkeypatch.setattr(speech, "set_miners", lambda cuda, mining: None)
    monkeypatch.delenv("VG_SPEECH_MAX_MIB", raising=False)
    speech.state["workers"].clear()
    speech.gpu_waiting.clear()
    yield state
    speech.state["workers"].clear()


def test_full_card_is_busy_not_loaded(card):
    held = FakeWorker()
    speech.state["workers"]["cohere-cuda1"] = held
    with pytest.raises(speech.GpuBusy) as raised:
        speech.cuda_call("cohere", 1, {"samples": "x"})
    assert held.calls == 0  # the model never tried to load on the full card
    message = str(raised.value)
    assert "out of memory" in message and "llama-server" in message


def test_waits_for_vram_to_free(card):
    card["free"] = [100, 200, 9000]  # a miner exiting
    held = FakeWorker()
    speech.state["workers"]["whisper-cuda1"] = held
    assert speech.cuda_call("whisper", 1, {"samples": "x"})["text"] == "ok"
    assert held.calls == 1 and card["polls"] == 3


def test_loaded_worker_is_not_gated(card):
    held = FakeWorker(loaded=True)
    speech.state["workers"]["whisper-cuda1"] = held
    assert speech.cuda_call("whisper", 1, {"samples": "x"})["text"] == "ok"
    assert card["polls"] == 0


def test_need_is_capped_by_the_torch_cap(card, monkeypatch):
    monkeypatch.setenv("VG_SPEECH_MAX_MIB", "2000")
    assert speech.vram_need("cohere") == 2000
    assert speech.vram_need("parakeet") == speech.NEED_MIB["parakeet"]


@pytest.mark.parametrize("error", [
    "OutOfMemoryError: CUDA out of memory. Tried to allocate 20.00 MiB.",
    "RuntimeException: [ONNXRuntimeError] : 6 : RUNTIME_EXCEPTION : bfc_arena.cc:359 Failed to allocate memory for requested buffer of size 16777216",
    "RuntimeError: whisper: out of GPU memory even at batch 1",
])
def test_oom_in_worker_stops_it_and_is_retryable(card, error):
    card["free"] = [9000]
    held = FakeWorker(error=error)
    speech.state["workers"]["parakeet-cuda1"] = held
    with pytest.raises(speech.GpuBusy) as raised:
        speech.cuda_call("parakeet", 1, {"audio": "x"})
    assert held.stopped >= 1  # its partial model left the card
    assert "out of memory" in str(raised.value).lower()


def test_other_errors_pass_through(card):
    card["free"] = [9000]
    held = FakeWorker(error="ValueError: bad audio")
    speech.state["workers"]["whisper-cuda1"] = held
    with pytest.raises(RuntimeError) as raised:
        speech.cuda_call("whisper", 1, {"samples": "x"})
    assert not isinstance(raised.value, speech.GpuBusy)


def test_batched_whisper_reports_busy(card):
    held = FakeWorker()
    speech.state["workers"]["whisper-cuda1"] = held
    with pytest.raises(speech.GpuBusy):
        speech.batched_whisper_call(1, {"samples": "x", "task": "transcribe"})
    assert held.calls == 0
