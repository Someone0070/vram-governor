"""Speech-to-text and OCR server for one rig (OpenAI-style HTTP).

The LB schedules it like any GPU runtime: it holds a lease on one GPU while a
job runs. Models stay loaded in host RAM between jobs and sit on the GPU only
while they work, so the card is free for llama.cpp and ComfyUI otherwise.

  GET  /health
  GET  /v1/models                  -> {"data": [{"id", "loaded": "gpu"|"ram"|"disk"|"worker"}]}
  POST /v1/audio/transcriptions    multipart: file, model, language, prompt, response_format
                                   (json, verbose_json, text, srt, vtt)
  POST /v1/audio/translations      same, translated to English (Whisper)
  POST /v1/ocr                     multipart: file (image) -> {"text", "lines"}
  POST /unload                     drop every model from the GPU (and RAM with ?ram=1)
  GET  /progress/<job>             {"stage", "audio_seconds", "done_seconds", "estimated"}
                                   for a request sent with X-VG-Job: <job>

Every transcript has timestamps: segments (sentences) always, and words
where the model can time them (Whisper, Parakeet). Cohere Transcribe has no
timestamp output, so its audio is split at pauses and each piece is
transcribed on its own: segment times, no word times.

Whisper and Cohere Transcribe run in this process (torch, transformers >= 5.4).
Parakeet (onnx-asr) and PP-OCRv5 (PaddleOCR) need their own Python packages,
so each runs in a persistent worker process in its own venv, on the CPU.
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
VULKAN_DEVICES = dict(item.split("=") for item in os.environ.get("VG_VULKAN_DEVICES", "gpu1=1").split(",") if "=" in item)
# CUDA GPUs by route: Parakeet runs there in a worker started for the job and
# stopped after it, so the card holds no VRAM between jobs. CUDA index 0 is
# also where Whisper and Cohere run in this process.
CUDA_DEVICES = dict(item.split("=") for item in os.environ.get("VG_CUDA_DEVICES", "gpu0=0").split(",") if "=" in item)
OCR_PYTHON = os.environ.get("VG_OCR_PYTHON", "/opt/vg-ocr-venv/bin/python")

# Public model ids -> engine. OpenAI names map to Whisper.
ALIASES = {"whisper-1": "whisper-large-v3", "gpt-4o-transcribe": "whisper-large-v3", "gpt-4o-mini-transcribe": "whisper-large-v3"}
MODELS = {
    "whisper-large-v3": {"engine": "whisper", "dir": "whisper-large-v3", "translate": True},
    "cohere-transcribe": {"engine": "cohere", "dir": "cohere-transcribe-03-2026"},
    "parakeet-tdt-0.6b-v3": {"engine": "parakeet", "dir": "parakeet-tdt-0.6b-v3-onnx"},
    "pp-ocrv5": {"engine": "ocr"},
}

gpu_lock = threading.Lock()  # one CUDA job at a time; the LB gives this target one slot
vulkan_locks = {}
# Jobs waiting for each GPU route here: the LB sends the next job while one
# runs (its upload and decode overlap the GPU work), and the GPU worker stays
# loaded for it, stopping only when no job is left for that card.
gpu_waiting = {}
gpu_waiting_lock = threading.Lock()

# Progress of running jobs, by the X-VG-Job header the LB sends. Parakeet,
# Cohere and whisper.cpp report real progress; Whisper in this process does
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
    import torch
    return "cuda" if torch.cuda.is_available() else "cpu"


def release_gpu():
    import torch
    for key in ("whisper", "cohere"):
        held = state[key]
        if held is not None:
            held["model"].to("cpu")
    gc.collect()
    if torch.cuda.is_available():
        torch.cuda.empty_cache()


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


def whisper(samples, language, prompt, task):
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
    # Word timing keeps the attention weights (eager attention), so a batch of
    # 30 s chunks can outgrow the card: 8 took 10.8 GB on the 4070. On a CUDA
    # out-of-memory error the batch halves and the job runs again.
    batch = 8
    while True:
        try:
            with torch.inference_mode():
                result = pipe(samples.copy(), chunk_length_s=30, batch_size=batch, return_timestamps="word", generate_kwargs=generate)
            break
        except torch.OutOfMemoryError:
            gc.collect()
            torch.cuda.empty_cache()
            if batch == 1:
                raise
            batch //= 2
            log(f"whisper: out of GPU memory, retrying with batch {batch}")
    words = []
    for chunk in result.get("chunks", []):
        start, end = chunk["timestamp"]
        start = start if start is not None else (words[-1]["end"] if words else 0.0)
        end = end if end is not None else min(duration, start + 1.0)
        text = chunk["text"]
        words.append({"word": text if text.startswith(" ") or not words else " " + text, "start": start, "end": end})
    return result["text"].strip(), words_to_segments(words, duration), public_words(words)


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
            self.proc = None


def worker(name, cuda=None):
    key = name if cuda is None else f"{name}-cuda{cuda}"
    if key not in state["workers"]:
        if name == "parakeet":
            args = ["parakeet", os.path.join(MODELS_DIR, "parakeet-tdt-0.6b-v3-onnx")] + (["cuda"] if cuda is not None else [])
            # VG_CUDA_LIBS: where onnxruntime finds cuDNN (ComfyUI's venv has it)
            env = {"CUDA_VISIBLE_DEVICES": str(cuda), "LD_LIBRARY_PATH": ":".join(filter(None, [os.environ.get("VG_CUDA_LIBS", ""), os.environ.get("LD_LIBRARY_PATH", "")]))}
            state["workers"][key] = Worker(key, ASR_PYTHON, args, env if cuda is not None else None)
        else:
            state["workers"][key] = Worker(key, OCR_PYTHON, ["ocr", os.path.join(OCR_DIR, "PP-OCRv5_server_det"), os.path.join(OCR_DIR, "PP-OCRv5_server_rec")])
    return state["workers"][key]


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


def transcribe(model_id, data, language, prompt, task, gpu="", job=""):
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
    if spec["engine"] == "whisper" and (not gpu or CUDA_DEVICES.get(gpu) == "0"):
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
                # on the GPU only while jobs are here: the LB hands the card on
                with gpu_waiting_lock:
                    gpu_waiting[gpu] = gpu_waiting.get(gpu, 0) + 1
                held = None
                try:
                    with vulkan_locks.setdefault(gpu, threading.Lock()):
                        held = worker("parakeet", cuda)
                        reply = held.call({"audio": path}, on_progress=advance)
                finally:
                    with gpu_waiting_lock:
                        gpu_waiting[gpu] -= 1
                        last = gpu_waiting[gpu] == 0
                    if last and held is not None:
                        held.stop()  # no job left for this card: free its VRAM
        finally:
            os.unlink(path)
        text, segments, words = reply["text"], reply["segments"], reply.get("words")
    elif gpu and CUDA_DEVICES.get(gpu) == "0":
        # the in-process CUDA device: as without a prefix
        with gpu_lock:
            try:
                text, segments, words = whisper(samples, language, prompt, task) if spec["engine"] == "whisper" else cohere(samples, language, advance)
            finally:
                release_gpu()
    elif gpu:
        if spec["engine"] != "whisper" or gpu not in VULKAN_DEVICES:
            raise KeyError(f"{model_id} does not run on {gpu}")
        with vulkan_locks.setdefault(gpu, threading.Lock()):
            text, segments, words = whisper_cpp(samples, language, prompt, task, VULKAN_DEVICES[gpu], advance)
    else:
        with gpu_lock:
            try:
                text, segments, words = whisper(samples, language, prompt, task) if spec["engine"] == "whisper" else cohere(samples, language, advance)
            finally:
                release_gpu()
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
        if engine in ("whisper", "cohere"):
            held = state[engine]
            loaded = "disk" if held is None else ("gpu" if next(held["model"].parameters()).is_cuda else "ram")
        else:
            w = state["workers"].get("parakeet" if engine == "parakeet" else "ocr")
            loaded = "worker" if w and w.proc and w.proc.poll() is None else "disk"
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
        # /gpuN/v1/... runs on that Vulkan GPU (the LB has a route per GPU).
        gpu = ""
        if self.path.startswith("/gpu"):
            gpu, _, rest = self.path[1:].partition("/")
            self.path = "/" + rest
        try:
            if self.path.startswith("/unload"):
                with gpu_lock:
                    release_gpu()
                    if "ram=1" in self.path:
                        state["whisper"] = state["cohere"] = None
                        for w in state["workers"].values():
                            w.stop()
                        gc.collect()
                return self.reply(200, {"status": "unloaded"})
            if self.path.startswith("/v1/audio/transcriptions") or self.path.startswith("/v1/audio/translations"):
                fields, data = parse_multipart(self)
                task = "translate" if "translations" in self.path else "transcribe"
                job = self.headers.get("X-VG-Job", "")
                try:
                    out = transcribe(fields.get("model"), data, fields.get("language", ""), fields.get("prompt", ""), task, gpu, job)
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
        except Exception as error:  # noqa: BLE001 - reported to the caller
            traceback.print_exc()
            self.error(500, f"{type(error).__name__}: {error}", "server_error")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8091)
    parser.add_argument("--warm", default="whisper-large-v3", help="comma-separated models to load into RAM at start")
    args = parser.parse_args()
    server = ThreadingHTTPServer((args.host, args.port), Handler)
    log(f"speech server on {args.host}:{args.port}")

    def warm():
        # Into host RAM and CPU workers only: the GPU is used only while the
        # LB holds a lease for a job.
        for model_id in filter(None, args.warm.split(",")):
            try:
                if model_id == "whisper-large-v3":
                    load_whisper()
                elif model_id == "cohere-transcribe":
                    load_cohere()
                elif model_id == "parakeet-tdt-0.6b-v3":
                    worker("parakeet").call({"ping": True})
                elif model_id == "pp-ocrv5":
                    worker("ocr").call({"ping": True})
            except Exception as error:  # noqa: BLE001
                log("warm-up failed for", model_id, error)
    threading.Thread(target=warm, daemon=True).start()
    server.serve_forever()


if __name__ == "__main__":
    main()
