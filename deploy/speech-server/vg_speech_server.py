"""Speech-to-text and OCR server for one rig (OpenAI-style HTTP).

The LB schedules it like any GPU runtime: it holds a lease on one GPU while a
job runs. CUDA models run in child workers that exit when no jobs remain for
the card, so the card is free for llama.cpp and ComfyUI otherwise.

  GET  /health
  GET  /v1/models                  -> {"data": [{"id", "loaded": "disk"|"worker"}]}
  POST /v1/audio/transcriptions    multipart: file, model, language, prompt, response_format
                                   (json, verbose_json, text, srt, vtt)
  POST /v1/audio/translations      same, translated to English (Whisper)
  POST /v1/ocr                     multipart: file (image) -> {"text", "lines"}
  POST /unload                     stop every worker
  GET  /progress/<job>             {"stage", "audio_seconds", "done_seconds", "estimated"}
                                   for a request sent with X-VG-Job: <job>

Every transcript has timestamps: segments (sentences) always, and words
where the model can time them (Whisper, Parakeet). Cohere Transcribe has no
timestamp output, so its audio is split at pauses and each piece is
transcribed on its own: segment times, no word times.

Whisper and Cohere workers use this server's Python (torch, transformers >= 5.4).
Parakeet (onnx-asr) and PP-OCRv5 (PaddleOCR) use their own venvs. CPU
workers persist; CUDA workers live only while jobs remain for their card.
"""

import argparse
import gc
import io
import json
import os
import subprocess
import sys
import threading
import time
import traceback
from email.parser import BytesParser
from email.policy import HTTP
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import numpy as np

RATE = 16000
HERE = os.path.dirname(os.path.abspath(__file__))
MODELS_DIR = os.environ.get("VG_ASR_MODELS", "/models/asr")
OCR_DIR = os.environ.get("VG_OCR_MODELS", "/models/ocr")
ASR_PYTHON = os.environ.get("VG_ASR_PYTHON", "/opt/vg-asr-venv/bin/python")
# whisper.cpp built with Vulkan runs Whisper on GPUs without CUDA (the 6900 XT):
# requests under /gpuN/ use Vulkan device N's index in VG_VULKAN_DEVICES.
WHISPER_CPP = os.environ.get("VG_WHISPER_CPP", "/root/whisper.cpp/build/bin/whisper-cli")
WHISPER_GGML = os.environ.get("VG_WHISPER_GGML", "/models/asr/whisper-ggml/ggml-large-v3.bin")
VULKAN_DEVICES = dict(item.split("=") for item in os.environ.get("VG_VULKAN_DEVICES", "").split(",") if "=" in item)
# CUDA workers exit after the last job for a card to release its context.
# Unprefixed Whisper and Cohere requests use CUDA index 0.
CUDA_DEVICES = dict(item.split("=") for item in os.environ.get("VG_CUDA_DEVICES", "").split(",") if "=" in item)
OCR_PYTHON = os.environ.get("VG_OCR_PYTHON", "/opt/vg-ocr-venv/bin/python")

# Public model ids -> engine. OpenAI names map to Whisper.
ALIASES = {"whisper-1": "whisper-large-v3", "gpt-4o-transcribe": "whisper-large-v3", "gpt-4o-mini-transcribe": "whisper-large-v3"}
MODELS = {
    "whisper-large-v3": {"engine": "whisper", "dir": "whisper-large-v3", "translate": True},
    "cohere-transcribe": {"engine": "cohere", "dir": "cohere-transcribe-03-2026"},
    "parakeet-tdt-0.6b-v3": {"engine": "parakeet", "dir": "parakeet-tdt-0.6b-v3-onnx"},
    "pp-ocrv5": {"engine": "ocr"},
}

vulkan_locks = {}
# Jobs waiting for each CUDA card here: the LB sends the next job while one
# runs (its upload and decode overlap the GPU work), and the GPU worker stays
# loaded for it, stopping only when no job is left for that card.
cuda_locks = {}
gpu_waiting = {}
gpu_waiting_lock = threading.Lock()

# Progress of running jobs, by the X-VG-Job header the LB sends. Parakeet,
# Cohere and whisper.cpp report real progress; the Whisper pipeline does
# not, so its progress is estimated from the route's last measured speed.
progress = {}
progress_lock = threading.Lock()
realtime = {}  # (model, route) -> seconds of audio per second, last job
state = {"whisper": None, "cohere": None, "workers": {}, "last_used": {}}


def report(job, **fields):
    if not job:
        return
    with progress_lock:
        progress.setdefault(job, {"stage": "decoding", "audio_seconds": 0.0, "done_seconds": 0.0, "estimated": False}).update(fields)


def progress_of(job):
    with progress_lock:
        entry = dict(progress.get(job) or {})
    if not entry:
        return None
    speed, since = entry.pop("speed", 0), entry.pop("since", 0)
    if entry.get("estimated") and speed and since:
        entry["done_seconds"] = round(min(entry["audio_seconds"] * 0.99, (time.time() - since) * speed), 2)
    return entry


def log(*args):
    print(time.strftime("%H:%M:%S"), *args, flush=True)


def decode_audio(data):
    """Any audio or video container -> mono float32 at 16 kHz (PyAV)."""
    import av
    from av.audio.resampler import AudioResampler
    container = av.open(io.BytesIO(data))
    stream = next((s for s in container.streams if s.type == "audio"), None)
    if stream is None:
        raise ValueError("the file has no audio track")
    resampler = AudioResampler(format="flt", layout="mono", rate=RATE)
    chunks = []
    for frame in container.decode(stream):
        for out in resampler.resample(frame):
            chunks.append(out.to_ndarray().reshape(-1))
    for out in resampler.resample(None):
        chunks.append(out.to_ndarray().reshape(-1))
    container.close()
    if not chunks:
        raise ValueError("the audio track is empty")
    return np.concatenate(chunks).astype(np.float32)


def device():
    return "cuda"  # only called inside CUDA workers


def load_whisper():
    import torch
    if state["whisper"] is None:
        from transformers import pipeline
        log("loading whisper-large-v3 into RAM")
        pipe = pipeline("automatic-speech-recognition", model=os.path.join(MODELS_DIR, "whisper-large-v3"), dtype=torch.float16, device="cpu")
        state["whisper"] = {"pipe": pipe, "model": pipe.model}
    return state["whisper"]["pipe"]


def load_cohere():
    import torch
    if state["cohere"] is None:
        from transformers import AutoProcessor, CohereAsrForConditionalGeneration
        path = os.path.join(MODELS_DIR, "cohere-transcribe-03-2026")
        log("loading cohere-transcribe into RAM")
        state["cohere"] = {"processor": AutoProcessor.from_pretrained(path), "model": CohereAsrForConditionalGeneration.from_pretrained(path, dtype=torch.bfloat16).eval()}
    return state["cohere"]


def words_to_segments(words, duration):
    """Sentence-like segments from timed words ({"word" with its leading
    space, "start", "end"}): a new segment at a sentence end, after a pause,
    or before one grows past 15 s."""
    segments, current = [], []

    def close():
        if current:
            segments.append({"start": current[0]["start"], "end": current[-1]["end"], "text": "".join(w["word"] for w in current).strip()})

    for word in words:
        if current:
            span = current[-1]["end"] - current[0]["start"]
            ended = current[-1]["word"].rstrip()[-1:] in ".?!"
            if ended or word["start"] - current[-1]["end"] > 0.8 or span > 15:
                close()
                current = []
        current.append(word)
    close()
    for segment in segments:
        segment["end"] = round(min(segment["end"], duration), 2)
    return segments


def public_words(words):
    return [{"word": w["word"].strip(), "start": round(w["start"], 2), "end": round(w["end"], 2)} for w in words if w["word"].strip()]


def whisper(samples, language, prompt, task, words_wanted=False):
    import torch
    pipe = load_whisper()
    dev = device()
    pipe.model.to(dev)
    pipe.device = torch.device(dev)
    generate = {"task": task}
    if language:
        generate["language"] = language.lower()
    if prompt:
        generate["prompt_ids"] = pipe.tokenizer.get_prompt_ids(prompt, return_tensors="pt").to(dev)
    duration = len(samples) / RATE
    # Word timing keeps the attention weights (eager attention) for the whole
    # input, so memory grows with the audio's length: a 6.4 min file needed
    # 9.1 GB on a 2080 Ti even at batch 1 and anything else on the card made
    # it fail. Long audio is therefore transcribed in windows of at most
    # WINDOW_S seconds cut at pauses, one at a time; memory stays at one
    # window whatever the length.
    windows = whisper_windows(samples)
    texts, words = [], []
    fitted = state.setdefault("whisper_batch", {})
    for w_start, w_end in windows:
        piece = samples[int(w_start * RATE):int(w_end * RATE)]
        batch = fitted.get(dev, 8)
        while True:
            oom = False
            try:
                with torch.inference_mode():
                    # Word timing forces eager attention and keeps every attention
                    # weight: ~7 GB per job. Sentence-level timestamps are the
                    # default; words only when the request asks (2026-11-16).
                    result = pipe(piece.copy(), chunk_length_s=30, batch_size=batch, return_timestamps="word" if words_wanted else True, generate_kwargs=generate)
                break
            except torch.OutOfMemoryError:
                oom = True
            except RuntimeError as error:
                if "out of memory" not in str(error).lower():
                    raise
                oom = True
            # Free only after leaving the except block: the exception's
            # traceback keeps the failed batch's tensors alive, so collecting
            # inside it freed nothing and every halved retry failed too.
            if oom:
                gc.collect()
                torch.cuda.empty_cache()
                if batch == 1:
                    raise RuntimeError("whisper: out of GPU memory even at batch 1")
                batch //= 2
                fitted[dev] = batch
                log(f"whisper: out of GPU memory on {dev}, retrying with batch {batch}")
        texts.append(result["text"].strip())
        piece_duration = len(piece) / RATE
        for chunk in result.get("chunks", []):
            start, end = chunk["timestamp"]
            start = (start if start is not None else ((words[-1]["end"] - w_start) if words else 0.0)) + w_start
            end = (end if end is not None else min(piece_duration, (start - w_start) + 1.0)) + w_start
            text = chunk["text"]
            words.append({"word": text if text.startswith(" ") or not words else " " + text, "start": start, "end": end})
        # give the activations back before the next window and to other
        # runtimes on the card
        torch.cuda.empty_cache()
    if not words_wanted:
        # chunks are already sentence-like segments when timing is not per word
        segments = [{"start": round(w["start"], 2), "end": round(min(w["end"], duration), 2), "text": w["word"].strip()} for w in words if w["word"].strip()]
        return " ".join(t for t in texts if t), segments, []
    return " ".join(t for t in texts if t), words_to_segments(words, duration), public_words(words)


WINDOW_S = 28.0


def whisper_windows(samples):
    """Consecutive (start, end) seconds covering the audio, each at most
    WINDOW_S long and cut at pauses where possible."""
    duration = len(samples) / RATE
    if duration <= WINDOW_S + 2:
        return [(0.0, duration)]
    windows, w_start, w_end = [], 0.0, 0.0
    for p_start, p_end in speech_pieces(samples, longest=WINDOW_S - 1):
        if p_end - w_start > WINDOW_S and w_end > w_start:
            windows.append((w_start, w_end))
            w_start = w_end
        w_end = p_end
    windows.append((w_start, duration))
    return windows


def speech_pieces(samples, longest=25.0):
    """(start, end) seconds of the speech between pauses: a piece ends in a
    pause of at least 0.3 s once it is 1 s long, and before it passes longest
    (in its longest pause then, a hard cut only without one). A pause is a run
    of 30 ms frames under a tenth of the loud level."""
    frame = int(0.03 * RATE)
    count = len(samples) // frame
    duration = len(samples) / RATE
    if count == 0:
        return [(0.0, round(duration, 2))]
    rms = np.sqrt(np.mean(samples[:count * frame].reshape(count, frame) ** 2, axis=1))
    quiet = rms < 0.1 * max(float(np.percentile(rms, 95)), 1e-6)
    limit, shortest, pause = int(longest / 0.03), int(1 / 0.03), 10
    cuts, start, run, best, best_len = [], 0, 0, None, 0
    for i in range(count):
        run = run + 1 if quiet[i] else 0
        if run > best_len:
            best, best_len = i - run // 2, run
        if run == pause and i - start >= shortest:
            cuts.append(i - pause // 2)
            start, best, best_len = cuts[-1], None, 0
        elif i - start >= limit:
            cuts.append(best if best is not None and best > start else i)
            start, best, best_len = cuts[-1], None, 0
    bounds = [0] + cuts + [count]
    out = []
    for a, b in zip(bounds, bounds[1:]):
        if b > a and not quiet[a:b].all():  # silence alone is not a piece
            out.append((round(a * 0.03, 2), round(min(b * 0.03, duration), 2)))
    return out or [(0.0, round(duration, 2))]


def cohere(samples, language, on_progress=None):
    import torch
    held = load_cohere()
    processor, model = held["processor"], held["model"].to(device())
    language = (language or "en").lower()
    segments = []
    for start, end in speech_pieces(samples):
        piece = samples[int(start * RATE):int(end * RATE)]
        inputs = processor(audio=piece, sampling_rate=RATE, return_tensors="pt", language=language)
        chunk_index = inputs.get("audio_chunk_index")
        inputs.to(model.device, dtype=model.dtype)
        with torch.inference_mode():
            ids = model.generate(**inputs, max_new_tokens=256)
        text = processor.decode(ids, skip_special_tokens=True, audio_chunk_index=chunk_index, language=language)
        text = (text[0] if isinstance(text, list) else text).strip()
        if text:
            segments.append({"start": start, "end": end, "text": text})
        if on_progress:
            on_progress(end)
    return " ".join(seg["text"] for seg in segments), segments, None


class Worker:
    """A persistent helper process speaking JSON lines (worker.py serve)."""

    def __init__(self, name, python, args, env=None):
        self.name, self.python, self.args, self.env = name, python, args, env
        self.proc = None
        self.lock = threading.Lock()

    def call(self, request, timeout=1800, on_progress=None):
        with self.lock:
            if self.proc is None or self.proc.poll() is not None:
                log("starting worker", self.name)
                self.proc = subprocess.Popen([self.python, os.path.join(HERE, "speech_worker.py")] + self.args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=sys.stderr, text=True, bufsize=1,
                                             env=dict(os.environ, **self.env) if self.env else None)
            self.proc.stdin.write(json.dumps(request) + "\n")
            self.proc.stdin.flush()
            while True:
                line = self.proc.stdout.readline()
                if not line:
                    self.proc.wait()
                    self.proc = None
                    raise RuntimeError(f"{self.name} worker exited")
                reply = json.loads(line)
                if set(reply) == {"progress"}:  # seconds of audio done
                    if on_progress:
                        on_progress(reply["progress"])
                    continue
                break
            if reply.get("error"):
                raise RuntimeError(reply["error"])
            return reply

    def stop(self):
        with self.lock:
            if self.proc is not None and self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=30)  # its VRAM is free only once it has exited
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait()
            self.proc = None


def worker(name, cuda=None):
    key = name if cuda is None else f"{name}-cuda{cuda}"
    if key not in state["workers"]:
        if name == "parakeet":
            args = ["parakeet", os.path.join(MODELS_DIR, "parakeet-tdt-0.6b-v3-onnx")] + (["cuda"] if cuda is not None else [])
            # VG_CUDA_LIBS: where onnxruntime finds cuDNN (ComfyUI's venv has it)
            env = {"CUDA_VISIBLE_DEVICES": str(cuda), "LD_LIBRARY_PATH": ":".join(filter(None, [os.environ.get("VG_CUDA_LIBS", ""), os.environ.get("LD_LIBRARY_PATH", "")]))}
            state["workers"][key] = Worker(key, ASR_PYTHON, args, env if cuda is not None else None)
        elif name in ("whisper", "cohere"):
            state["workers"][key] = Worker(key, sys.executable, [name], {"CUDA_VISIBLE_DEVICES": str(cuda), "PYTORCH_CUDA_ALLOC_CONF": "expandable_segments:True"})
        else:
            state["workers"][key] = Worker(key, OCR_PYTHON, ["ocr", os.path.join(OCR_DIR, "PP-OCRv5_server_det"), os.path.join(OCR_DIR, "PP-OCRv5_server_rec")])
    return state["workers"][key]


# systemd units that mine on a card while it has no speech work, by stable id:
# VG_MINER_UNITS=gpu12=gpu-miner@3080_10gb.service,... (CMP 3080s, 2026-11-16).
# Stopped when the card's first job arrives, started when its last one ends.
MINER_UNITS = dict(item.split("=", 1) for item in os.environ.get("VG_MINER_UNITS", "").split(",") if "=" in item)
miner_lock = threading.Lock()
mining_tuning = {}
miners_stopped = set()  # cuda indexes whose miners this server stopped
# The LB sends a card one job at a time, so releasing the card the moment its
# queue empties reloaded the model and restarted the miner every ~20 s job
# (2026-11-18). Mining cards keep the model and stay unmined this long after
# their last job; shared cards (Comfy, LLMs) still release at once.
LINGER_S = float(os.environ.get("VG_SPEECH_LINGER_S", "60"))
card_generation = {}  # cuda -> count of jobs started, to tell a stale release


def card_tuning(cuda, mining):
    """No mining power cap or memory lock during speech (owner, 2026-11-16):
    the mining limits are read before the card goes to stock and set again
    before the miner restarts. Index = nvidia-smi order = CUDA PCI_BUS_ID order."""
    index = str(cuda)
    smi = lambda *args: subprocess.run(["nvidia-smi", "-i", index, *args], capture_output=True, text=True, timeout=30)
    if not mining:
        out = smi("--query-gpu=power.limit,power.default_limit,clocks.mem,clocks.max.mem", "--format=csv,noheader,nounits").stdout
        try:
            limit, default, mem, max_mem = (float(x) for x in out.split(","))
        except ValueError:
            log(f"cuda{index}: cannot read power/clocks ({out.strip()[:80]}); tuning left as is")
            return
        mining_tuning[index] = (limit, int(mem) if mem < max_mem * 0.9 else None)
        smi("-pl", f"{default:.0f}")
        smi("-rmc")
        smi("-rgc")
        log(f"cuda{index}: stock power {default:.0f} W and clocks for speech (mining: {limit:.0f} W, mem lock {mining_tuning[index][1]})")
        return
    saved = mining_tuning.pop(index, None)
    if saved:
        limit, mem = saved
        smi("-pl", f"{limit:.0f}")
        if mem:
            smi("-lmc", f"{mem},{mem}")
        log(f"cuda{index}: mining power {limit:.0f} W, mem lock {mem} restored")


def set_miners(cuda, mining):
    units = [unit for gpu, unit in MINER_UNITS.items() if CUDA_DEVICES.get(gpu) == str(cuda)]
    if not units:
        return
    with miner_lock:
        with gpu_waiting_lock:
            busy = gpu_waiting.get(str(cuda), 0) > 0
        if busy == mining:
            return  # the card changed state again meanwhile; that call decides
        if mining == (str(cuda) not in miners_stopped):
            return  # already in that state (a job arrived while the card lingered)
        if mining:
            card_tuning(cuda, True)
        for unit in units:
            result = subprocess.run(["systemctl", "start" if mining else "stop", unit], capture_output=True, text=True, timeout=90)
            log(f"{'started' if mining else 'stopped'} {unit} for cuda{cuda}" + (f" (failed: {result.stderr.strip()[:120]})" if result.returncode else ""))
        if not mining:
            card_tuning(cuda, False)
        (miners_stopped.discard if mining else miners_stopped.add)(str(cuda))


def release_card(cuda, generation):
    """Free the card's VRAM and resume its miner, unless a job started since."""
    with cuda_locks[cuda]:
        with gpu_waiting_lock:
            if gpu_waiting.get(cuda, 0) or card_generation.get(cuda) != generation:
                return
        for key, other in list(state["workers"].items()):
            if key.endswith(f"-cuda{cuda}"):
                other.stop()  # exit before the LB hands the card on
    set_miners(cuda, True)


class GpuBusy(RuntimeError):
    """The card has not the VRAM a speech worker needs: another runtime holds
    it. Answered as 503 with "out of memory" in the message, which the LB
    retries elsewhere (speech_adapter.go) instead of failing the job."""


# MiB a CUDA speech worker needs on its card to load and run a job (weights,
# CUDA context, activations), checked before a worker starts there. Every
# speech OOM on worker .181 (2026-11-16..22, ~420 jobs) was the model failing
# to load at all because llama-server held 23 GB of the 24 GB card: the job
# died in model.to("cuda"), where no batch halving can help.
# VG_SPEECH_NEED_MIB=whisper=4500,cohere=5000,parakeet=3000 overrides.
NEED_MIB = {"whisper": 4500, "cohere": 5000, "parakeet": 3000}
NEED_MIB.update({k.strip(): int(v) for k, v in (item.split("=", 1) for item in os.environ.get("VG_SPEECH_NEED_MIB", "").split(",") if "=" in item)})
# How long a job waits for the VRAM (a miner or a previous worker exiting)
# before the card is reported busy.
VRAM_WAIT_S = float(os.environ.get("VG_SPEECH_VRAM_WAIT_S", "20"))
OOM_MARKERS = ("out of memory", "out of gpu memory", "failed to allocate memory", "bfc_arena", "cudaerrormemoryallocation", "cuda_error_out_of_memory")


def is_oom(message):
    message = str(message).lower()
    return any(marker in message for marker in OOM_MARKERS)


def smi(*args):
    return subprocess.run(["nvidia-smi", *args], capture_output=True, text=True, timeout=15)


def free_vram_mib(cuda):
    """Free MiB on the card (index = nvidia-smi order = CUDA PCI_BUS_ID
    order), or None when nvidia-smi cannot tell (then nothing is gated)."""
    try:
        out = smi("-i", str(cuda), "--query-gpu=memory.free", "--format=csv,noheader,nounits").stdout
        return int(float(out.strip().splitlines()[0]))
    except Exception:  # noqa: BLE001
        return None


def vram_holders(cuda):
    """'name pid N MiB' of the processes on the card, for the busy message."""
    try:
        uuid = smi("-i", str(cuda), "--query-gpu=uuid", "--format=csv,noheader").stdout.strip()
        out = smi("--query-compute-apps=pid,process_name,used_memory,gpu_uuid", "--format=csv,noheader,nounits").stdout
    except Exception:  # noqa: BLE001
        return ""
    holders = []
    for line in out.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) == 4 and parts[3] == uuid:
            holders.append(f"{os.path.basename(parts[1])} pid {parts[0]} {parts[2]} MiB")
    return ", ".join(holders)


def vram_need(engine):
    need = NEED_MIB.get(engine, 0)
    cap = int(os.environ.get("VG_SPEECH_MAX_MIB", "0") or 0)
    if cap > 0 and engine in ("whisper", "cohere"):  # torch workers are capped there
        need = min(need, cap)
    return need


def ensure_vram(engine, cuda, held):
    """Before a worker loads on the card: wait up to VRAM_WAIT_S for the
    memory it needs, else raise GpuBusy so the LB places the job elsewhere."""
    if held.proc is not None and held.proc.poll() is None:
        return  # already loaded: its memory is on the card
    need = vram_need(engine)
    if need <= 0:
        return
    deadline = time.time() + VRAM_WAIT_S
    while True:
        free = free_vram_mib(cuda)
        if free is None or free >= need:
            return
        if time.time() >= deadline:
            break
        time.sleep(1)
    holders = vram_holders(cuda)
    log(f"cuda{cuda}: {free} MiB free, {engine} needs {need} MiB; card busy" + (f" ({holders})" if holders else ""))
    raise GpuBusy(f"out of memory: GPU busy, cuda{cuda} has {free} MiB free and {engine} needs {need} MiB" + (f"; held by {holders}" if holders else ""))


def call_on_card(held, request, on_progress=None):
    """held.call, with a GPU OOM turned into GpuBusy after stopping the
    worker: a worker whose model failed to load keeps the part that did
    load (and its CUDA context) on the card otherwise."""
    try:
        return held.call(request, on_progress=on_progress)
    except RuntimeError as error:
        if isinstance(error, GpuBusy) or not is_oom(error):
            raise
        held.stop()
        message = str(error)
        raise GpuBusy(message if "out of memory" in message.lower() else f"out of memory: {message}") from error


def cuda_call(engine, cuda, request, on_progress=None):
    # Count by card so aliases and the default route share a worker lifetime.
    cuda = str(cuda)
    with gpu_waiting_lock:
        gpu_waiting[cuda] = gpu_waiting.get(cuda, 0) + 1
        first = gpu_waiting[cuda] == 1
        card_generation[cuda] = card_generation.get(cuda, 0) + 1
        lock = cuda_locks.setdefault(cuda, threading.Lock())
    if first:
        set_miners(cuda, False)
    with lock:
        held = None
        try:
            held = worker(engine, cuda)
            # Different engines must not keep weights on the same card.
            for key, other in list(state["workers"].items()):
                if key.endswith(f"-cuda{cuda}") and other is not held:
                    other.stop()
            ensure_vram(engine, cuda, held)
            return call_on_card(held, request, on_progress)
        finally:
            with gpu_waiting_lock:
                gpu_waiting[cuda] -= 1
                last = gpu_waiting[cuda] == 0
                generation = card_generation[cuda]
            if last:
                mining_card = any(CUDA_DEVICES.get(gpu) == cuda for gpu in MINER_UNITS)
                if mining_card and LINGER_S > 0:
                    timer = threading.Timer(LINGER_S, release_card, (cuda, generation))
                    timer.daemon = True
                    timer.start()
                else:
                    if held is not None:
                        held.stop()  # exit before the LB hands the card on
                    set_miners(cuda, True)


def whisper_cpp(samples, language, prompt, task, vulkan_index, on_progress=None):
    """One whisper.cpp run on a Vulkan GPU; the weights load per job (about
    2 s from page cache) so the card holds no VRAM between jobs."""
    import tempfile
    import soundfile as sf
    with tempfile.TemporaryDirectory() as tmp:
        wav, out = os.path.join(tmp, "in.wav"), os.path.join(tmp, "out")
        sf.write(wav, samples, RATE, subtype="PCM_16")
        # -ojf: tokens with times; -dtw: token times aligned on the audio
        cmd = [WHISPER_CPP, "-m", WHISPER_GGML, "-f", wav, "-l", (language or "auto").lower(), "-ojf", "-dtw", "large.v3", "-nfa", "-of", out, "-pp", "-t", "6"]
        if task == "translate":
            cmd.append("-tr")
        if prompt:
            cmd += ["--prompt", prompt]
        env = dict(os.environ, GGML_VK_VISIBLE_DEVICES=str(vulkan_index))
        import re
        duration = len(samples) / RATE
        proc = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        tail = []
        for line in proc.stderr:  # -pp prints "progress = N%"
            tail = (tail + [line])[-20:]
            match = re.search(r"progress\s*=\s*(\d+)%", line)
            if match and on_progress:
                on_progress(duration * int(match.group(1)) / 100)
        if proc.wait(timeout=3600) != 0:
            raise RuntimeError(("".join(tail) or "whisper.cpp failed").strip()[-800:])
        with open(out + ".json", encoding="utf-8") as handle:
            result = json.load(handle)
    duration = len(samples) / RATE
    words = []
    for segment in result.get("transcription", []):
        for token in segment.get("tokens", []):
            text = token.get("text", "")
            if not text or text.startswith("[_") or text.startswith("<|"):
                continue  # timestamp and control tokens
            offsets = token.get("offsets", {})
            start = token["t_dtw"] / 100 if token.get("t_dtw", -1) >= 0 else offsets.get("from", 0) / 1000
            end = offsets.get("to", 0) / 1000
            if words and not text.startswith(" "):
                words[-1]["word"] += text  # the rest of a word
                words[-1]["end"] = max(words[-1]["end"], end)
                continue
            if words:
                words[-1]["end"] = max(words[-1]["start"], min(words[-1]["end"], start))
            words.append({"word": text, "start": start, "end": max(start, end)})
    text = " ".join(c["text"].strip() for c in result.get("transcription", [])).strip()
    return text, words_to_segments(words, duration), public_words(words)


def transcribe(model_id, data, language, prompt, task, gpu="", job="", words_wanted=False):
    model_id = ALIASES.get(model_id or "whisper-1", model_id)
    spec = MODELS.get(model_id)
    if spec is None or spec["engine"] == "ocr":
        raise KeyError(f"unknown speech model {model_id!r}; GET /v1/models lists them")
    if task == "translate" and not spec.get("translate"):
        raise KeyError(f"{model_id} cannot translate; use whisper-1")
    report(job, stage="decoding")
    samples = decode_audio(data)
    started = time.time()
    audio = len(samples) / RATE
    route = gpu or "cpu"
    report(job, stage="transcribing", audio_seconds=round(audio, 2))
    advance = lambda done: report(job, done_seconds=round(min(done, audio), 2))
    cuda = CUDA_DEVICES.get(gpu) if gpu else "0"
    if spec["engine"] == "whisper" and cuda is not None:
        # no progress from the pipeline: estimated from the last job's speed
        report(job, estimated=True, speed=realtime.get((model_id, route), 0), since=time.time())
    if spec["engine"] == "parakeet":
        import tempfile
        import soundfile as sf
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as handle:
            path = handle.name
        cuda = CUDA_DEVICES.get(gpu) if gpu else None
        if gpu and cuda is None:
            raise KeyError(f"{model_id} does not run on {gpu}")
        try:
            sf.write(path, samples, RATE, subtype="PCM_16")
            if cuda is None:
                reply = worker("parakeet").call({"audio": path}, on_progress=advance)
            else:
                reply = cuda_call("parakeet", cuda, {"audio": path}, advance)
        finally:
            os.unlink(path)
        text, segments, words = reply["text"], reply["segments"], reply.get("words")
    elif cuda is not None:
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "samples.npy")
            np.save(path, samples)
            request = {"samples": path, "language": language, "prompt": prompt, "task": task, "words": words_wanted}
            if spec["engine"] == "whisper" and not words_wanted and not prompt and audio <= WINDOW_S:
                reply = batched_whisper_call(cuda, request)
            else:
                reply = cuda_call(spec["engine"], cuda, request, advance)
        text, segments, words = reply["text"], reply["segments"], reply.get("words")
    else:
        if spec["engine"] != "whisper" or gpu not in VULKAN_DEVICES:
            raise KeyError(f"{model_id} does not run on {gpu}")
        with vulkan_locks.setdefault(gpu, threading.Lock()):
            text, segments, words = whisper_cpp(samples, language, prompt, task, VULKAN_DEVICES[gpu], advance)
    seconds = len(samples) / RATE
    state["last_used"][model_id] = time.time()
    took = time.time() - started
    if took > 0:
        realtime[(model_id, route)] = seconds / took
    if job:
        with progress_lock:
            progress.pop(job, None)
    log(f"{model_id} {task}{' on ' + gpu if gpu else ''}: {seconds:.1f} s audio in {took:.1f} s")
    for index, segment in enumerate(segments):
        segment["id"] = index
    out = {"text": text, "segments": segments, "duration": round(seconds, 2), "model": model_id, "processing_seconds": round(took, 2)}
    if words:
        out["words"] = words
    return out


def subtitle_time(seconds, separator):
    ms = int(round(seconds * 1000))
    return f"{ms // 3600000:02d}:{ms // 60000 % 60:02d}:{ms // 1000 % 60:02d}{separator}{ms % 1000:03d}"


def subtitles(segments, kind):
    """SRT or WebVTT from segments."""
    lines = ["WEBVTT", ""] if kind == "vtt" else []
    separator = "." if kind == "vtt" else ","
    for index, segment in enumerate(segments, 1):
        if kind == "srt":
            lines.append(str(index))
        lines.append(f"{subtitle_time(segment['start'], separator)} --> {subtitle_time(segment['end'], separator)}")
        lines += [segment["text"], ""]
    return "\n".join(lines)


def ocr(data):
    import tempfile
    from PIL import Image
    # PaddleOCR picks its loader from the file extension, so hand it a PNG
    # whatever was uploaded (JPEG, WebP, a screenshot...).
    try:
        image = Image.open(io.BytesIO(data)).convert("RGB")
    except Exception as error:  # noqa: BLE001
        raise ValueError(f"file is not an image: {error}") from error
    with tempfile.NamedTemporaryFile(suffix=".png", delete=False) as handle:
        path = handle.name
    image.save(path)
    try:
        started = time.time()
        reply = worker("ocr").call({"image": path})
    finally:
        os.unlink(path)
    lines = reply["lines"]
    state["last_used"]["pp-ocrv5"] = time.time()
    log(f"pp-ocrv5: {len(lines)} lines in {time.time() - started:.1f} s")
    return {"text": "\n".join(line["text"] for line in lines), "lines": lines, "model": "pp-ocrv5"}


def model_list():
    rows = []
    for model_id, spec in MODELS.items():
        engine = spec["engine"]
        loaded = "worker" if any((key == engine or key.startswith(engine + "-cuda")) and w.proc is not None and w.proc.poll() is None
                                 for key, w in list(state["workers"].items())) else "disk"
        present = engine == "ocr" and os.path.isdir(OCR_DIR) or engine != "ocr" and os.path.isdir(os.path.join(MODELS_DIR, spec["dir"]))
        if present:
            rows.append({"id": model_id, "object": "model", "owned_by": "vram-governor-speech", "loaded": loaded})
    return {"object": "list", "data": rows}


def parse_multipart(handler):
    length = int(handler.headers.get("Content-Length") or 0)
    if length <= 0 or length > 512 << 20:
        raise ValueError("expected a multipart body of at most 512 MB")
    body = handler.rfile.read(length)
    message = BytesParser(policy=HTTP).parsebytes(b"Content-Type: " + handler.headers.get("Content-Type", "").encode() + b"\r\n\r\n" + body)
    fields, file_data = {}, None
    for part in message.iter_parts():
        name = part.get_param("name", header="content-disposition")
        payload = part.get_payload(decode=True) or b""
        if part.get_filename() is not None or name == "file":
            file_data = payload
        elif name:
            fields[name] = payload.decode("utf-8", "replace").strip()
    if not file_data:
        raise ValueError("file is required")
    return fields, file_data


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def reply(self, status, body, content_type="application/json"):
        data = body if isinstance(body, bytes) else (json.dumps(body) if not isinstance(body, str) else body).encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def error(self, status, message, kind="invalid_request_error"):
        self.reply(status, {"error": {"message": message, "type": kind}})

    def do_GET(self):
        if self.path.startswith("/gpu"):
            self.path = "/" + self.path[1:].partition("/")[2]
        if self.path.startswith("/progress/"):
            entry = progress_of(self.path[len("/progress/"):])
            return self.reply(200, entry) if entry else self.error(404, "no such job running")
        if self.path == "/health":
            return self.reply(200, {"status": "ok"})
        if self.path.startswith("/v1/models"):
            return self.reply(200, model_list())
        self.error(404, "not found")

    def do_POST(self):
        # The LB has a route per GPU, selected through CUDA_DEVICES or VULKAN_DEVICES.
        gpu = ""
        if self.path.startswith("/gpu"):
            gpu, _, rest = self.path[1:].partition("/")
            self.path = "/" + rest
        try:
            if self.path.startswith("/unload"):
                for w in list(state["workers"].values()):
                    w.stop()
                return self.reply(200, {"status": "unloaded"})
            if self.path.startswith("/v1/audio/transcriptions") or self.path.startswith("/v1/audio/translations"):
                fields, data = parse_multipart(self)
                task = "translate" if "translations" in self.path else "transcribe"
                job = self.headers.get("X-VG-Job", "")
                try:
                    granularity = " ".join(str(fields.get(k, "")) for k in ("timestamp_granularities[]", "timestamp_granularities"))
                    out = transcribe(fields.get("model"), data, fields.get("language", ""), fields.get("prompt", ""), task, gpu, job, words_wanted="word" in granularity)
                finally:
                    if job:
                        with progress_lock:
                            progress.pop(job, None)
                kind = fields.get("response_format") or "json"
                if kind == "text":
                    return self.reply(200, out["text"], "text/plain; charset=utf-8")
                if kind in ("srt", "vtt"):
                    return self.reply(200, subtitles(out["segments"], kind), "text/vtt; charset=utf-8" if kind == "vtt" else "application/x-subrip; charset=utf-8")
                out["task"] = task
                if kind == "verbose_json":
                    return self.reply(200, out)
                # json: OpenAI's {"text"}, with the timestamps beside it
                return self.reply(200, {key: out[key] for key in ("text", "segments", "words", "duration") if key in out})
            if self.path.startswith("/v1/ocr"):
                fields, data = parse_multipart(self)
                return self.reply(200, ocr(data))
            self.error(404, "not found")
        except KeyError as error:
            self.error(404, str(error.args[0]))
        except ValueError as error:
            self.error(400, str(error))
        except GpuBusy as error:  # retryable on another card (LB: 5xx + "out of memory")
            self.error(503, f"GpuBusy: {error}", "server_error")
        except Exception as error:  # noqa: BLE001 - reported to the caller
            traceback.print_exc()
            self.error(500, f"{type(error).__name__}: {error}", "server_error")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8091)
    parser.add_argument("--warm", default="whisper-large-v3", help="comma-separated CPU models to warm at start (Parakeet, OCR)")
    args = parser.parse_args()
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    log(f"speech server on {args.host}:{args.port}")

    def warm():
        # CUDA workers start only while the LB holds a lease for a job.
        for model_id in filter(None, args.warm.split(",")):
            try:
                if model_id == "parakeet-tdt-0.6b-v3":
                    worker("parakeet").call({"ping": True})
                elif model_id == "pp-ocrv5":
                    worker("ocr").call({"ping": True})
            except Exception as error:  # noqa: BLE001
                log("warm-up failed for", model_id, error)
    threading.Thread(target=warm, daemon=True).start()
    server.serve_forever()


WHISPER_BATCH_MAX = int(os.environ.get("VG_WHISPER_BATCH", "8"))
whisper_queues = {}


def batched_whisper_call(cuda, request):
    """Short whisper clips waiting for the same card share one batched
    generation (up to VG_WHISPER_BATCH, same task and language): one clip at a
    time left the GPU mostly idle on short audio (2026-11-16). The first waiter
    that gets the card's lock runs a batch of everything compatible queued so
    far; the others wait for their reply or lead the next batch."""
    cuda = str(cuda)
    entry = {"request": request, "done": threading.Event(), "reply": None, "error": None}
    key = (request.get("task"), (request.get("language") or "").lower())
    with gpu_waiting_lock:
        gpu_waiting[cuda] = gpu_waiting.get(cuda, 0) + 1
        first = gpu_waiting[cuda] == 1
        lock = cuda_locks.setdefault(cuda, threading.Lock())
        whisper_queues.setdefault(cuda, []).append(entry)
    if first:
        set_miners(cuda, False)
    try:
        while not entry["done"].is_set():
            with lock:
                if entry["done"].is_set():
                    break
                with gpu_waiting_lock:
                    queue = whisper_queues[cuda]
                    batch = [e for e in queue if (e["request"].get("task"), (e["request"].get("language") or "").lower()) == key][:WHISPER_BATCH_MAX]
                    for e in batch:
                        queue.remove(e)
                held = worker("whisper", cuda)
                # Different engines must not keep weights on the same card.
                for name, other in list(state["workers"].items()):
                    if name.endswith(f"-cuda{cuda}") and other is not held:
                        other.stop()
                try:
                    ensure_vram("whisper", cuda, held)
                    reply = call_on_card(held, {"batch": [e["request"] for e in batch]})
                    for e, result in zip(batch, reply["results"]):
                        e["reply"] = result
                    if len(batch) > 1:
                        log(f"whisper batch of {len(batch)} on cuda{cuda}")
                except Exception as error:  # noqa: BLE001
                    for e in batch:
                        e["error"] = error
                for e in batch:
                    e["done"].set()
    finally:
        with gpu_waiting_lock:
            gpu_waiting[cuda] -= 1
            last = gpu_waiting[cuda] == 0
        if last:
            worker("whisper", cuda).stop()  # exit before the LB hands the card on
            set_miners(cuda, True)
    if entry["error"] is not None:
        raise entry["error"]
    return entry["reply"]


def whisper_batch(items):
    """[(samples, language, task)] of short clips (one window each) in one
    batched generation; on any failure each clip runs alone (whisper())."""
    import torch
    pipe = load_whisper()
    dev = device()
    pipe.model.to(dev)
    pipe.device = torch.device(dev)
    _, language, task = items[0]
    generate = {"task": task}
    if language:
        generate["language"] = language.lower()
    failed = None
    try:
        with torch.inference_mode():
            results = pipe([samples.copy() for samples, _, _ in items], chunk_length_s=30, batch_size=len(items), return_timestamps=True, generate_kwargs=generate)
    except Exception as error:  # noqa: BLE001
        failed = str(error)[:120]
    if failed is not None:
        # outside the except block: the traceback no longer pins the batch's
        # tensors, so the cache can actually be released before the retry
        gc.collect()
        torch.cuda.empty_cache()
        if len(items) == 1:
            samples, language, task = items[0]
            return [whisper(samples, language, "", task)]
        half = len(items) // 2
        log(f"whisper batch of {len(items)} failed ({failed}); retrying as {half} + {len(items) - half}")
        return whisper_batch(items[:half]) + whisper_batch(items[half:])
    torch.cuda.empty_cache()
    out = []
    for (samples, _, _), result in zip(items, results):
        duration = len(samples) / RATE
        segments = []
        for chunk in result.get("chunks", []):
            start, end = chunk["timestamp"]
            start = start or 0.0
            end = end if end is not None else duration
            if chunk["text"].strip():
                segments.append({"start": round(start, 2), "end": round(min(end, duration), 2), "text": chunk["text"].strip()})
        out.append((result["text"].strip(), segments, []))
    return out


if __name__ == "__main__":
    main()
