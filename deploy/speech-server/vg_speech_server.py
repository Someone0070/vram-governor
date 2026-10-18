"""Speech-to-text and OCR server for one rig (OpenAI-style HTTP).

The LB schedules it like any GPU runtime: it holds a lease on one GPU while a
job runs. Models stay loaded in host RAM between jobs and sit on the GPU only
while they work, so the card is free for llama.cpp and ComfyUI otherwise.

  GET  /health
  GET  /v1/models                  -> {"data": [{"id", "loaded": "gpu"|"ram"|"disk"|"worker"}]}
  POST /v1/audio/transcriptions    multipart: file, model, language, prompt, response_format
  POST /v1/audio/translations      same, translated to English (Whisper)
  POST /v1/ocr                     multipart: file (image) -> {"text", "lines"}
  POST /unload                     drop every model from the GPU (and RAM with ?ram=1)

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
state = {"whisper": None, "cohere": None, "workers": {}, "last_used": {}}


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
    with torch.inference_mode():
        result = pipe(samples.copy(), chunk_length_s=30, batch_size=8, return_timestamps=True, generate_kwargs=generate)
    segments = [{"start": c["timestamp"][0], "end": c["timestamp"][1], "text": c["text"].strip()} for c in result.get("chunks", [])]
    return result["text"].strip(), segments


def cohere(samples, language):
    import torch
    held = load_cohere()
    processor, model = held["processor"], held["model"].to(device())
    language = (language or "en").lower()
    inputs = processor(audio=samples, sampling_rate=RATE, return_tensors="pt", language=language)
    chunk_index = inputs.get("audio_chunk_index")
    inputs.to(model.device, dtype=model.dtype)
    with torch.inference_mode():
        ids = model.generate(**inputs, max_new_tokens=256)
    text = processor.decode(ids, skip_special_tokens=True, audio_chunk_index=chunk_index, language=language)
    text = (text[0] if isinstance(text, list) else text).strip()
    return text, [{"start": 0.0, "end": round(len(samples) / RATE, 2), "text": text}]


class Worker:
    """A persistent helper process speaking JSON lines (worker.py serve)."""

    def __init__(self, name, python, args):
        self.name, self.python, self.args = name, python, args
        self.proc = None
        self.lock = threading.Lock()

    def call(self, request, timeout=1800):
        with self.lock:
            if self.proc is None or self.proc.poll() is not None:
                log("starting worker", self.name)
                self.proc = subprocess.Popen([self.python, os.path.join(HERE, "speech_worker.py")] + self.args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=sys.stderr, text=True, bufsize=1)
            self.proc.stdin.write(json.dumps(request) + "\n")
            self.proc.stdin.flush()
            line = self.proc.stdout.readline()
            if not line:
                self.proc = None
                raise RuntimeError(f"{self.name} worker exited")
            reply = json.loads(line)
            if reply.get("error"):
                raise RuntimeError(reply["error"])
            return reply

    def stop(self):
        with self.lock:
            if self.proc is not None and self.proc.poll() is None:
                self.proc.terminate()
            self.proc = None


def worker(name):
    if name not in state["workers"]:
        if name == "parakeet":
            state["workers"][name] = Worker(name, ASR_PYTHON, ["parakeet", os.path.join(MODELS_DIR, "parakeet-tdt-0.6b-v3-onnx")])
        else:
            state["workers"][name] = Worker(name, OCR_PYTHON, ["ocr", os.path.join(OCR_DIR, "PP-OCRv5_server_det"), os.path.join(OCR_DIR, "PP-OCRv5_server_rec")])
    return state["workers"][name]


def whisper_cpp(samples, language, prompt, task, vulkan_index):
    """One whisper.cpp run on a Vulkan GPU; the weights load per job (about
    2 s from page cache) so the card holds no VRAM between jobs."""
    import tempfile
    import soundfile as sf
    with tempfile.TemporaryDirectory() as tmp:
        wav, out = os.path.join(tmp, "in.wav"), os.path.join(tmp, "out")
        sf.write(wav, samples, RATE, subtype="PCM_16")
        cmd = [WHISPER_CPP, "-m", WHISPER_GGML, "-f", wav, "-l", (language or "auto").lower(), "-oj", "-of", out, "-np", "-t", "6"]
        if task == "translate":
            cmd.append("-tr")
        if prompt:
            cmd += ["--prompt", prompt]
        env = dict(os.environ, GGML_VK_VISIBLE_DEVICES=str(vulkan_index))
        done = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=3600)
        if done.returncode != 0:
            raise RuntimeError((done.stderr or "whisper.cpp failed").strip()[-800:])
        with open(out + ".json", encoding="utf-8") as handle:
            result = json.load(handle)
    segments = [{"start": round(c["offsets"]["from"] / 1000, 2), "end": round(c["offsets"]["to"] / 1000, 2), "text": c["text"].strip()} for c in result.get("transcription", [])]
    return " ".join(seg["text"] for seg in segments).strip(), segments


def transcribe(model_id, data, language, prompt, task, gpu=""):
    model_id = ALIASES.get(model_id or "whisper-1", model_id)
    spec = MODELS.get(model_id)
    if spec is None or spec["engine"] == "ocr":
        raise KeyError(f"unknown speech model {model_id!r}; GET /v1/models lists them")
    if task == "translate" and not spec.get("translate"):
        raise KeyError(f"{model_id} cannot translate; use whisper-1")
    samples = decode_audio(data)
    started = time.time()
    if spec["engine"] == "parakeet":
        import tempfile
        import soundfile as sf
        with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as handle:
            path = handle.name
        try:
            sf.write(path, samples, RATE, subtype="PCM_16")
            reply = worker("parakeet").call({"audio": path})
        finally:
            os.unlink(path)
        text, segments = reply["text"], reply["segments"]
    elif gpu:
        if spec["engine"] != "whisper" or gpu not in VULKAN_DEVICES:
            raise KeyError(f"{model_id} does not run on {gpu}")
        with vulkan_locks.setdefault(gpu, threading.Lock()):
            text, segments = whisper_cpp(samples, language, prompt, task, VULKAN_DEVICES[gpu])
    else:
        with gpu_lock:
            try:
                text, segments = whisper(samples, language, prompt, task) if spec["engine"] == "whisper" else cohere(samples, language)
            finally:
                release_gpu()
    seconds = len(samples) / RATE
    state["last_used"][model_id] = time.time()
    took = time.time() - started
    log(f"{model_id} {task}{' on ' + gpu if gpu else ''}: {seconds:.1f} s audio in {took:.1f} s")
    return {"text": text, "segments": segments, "duration": round(seconds, 2), "model": model_id, "processing_seconds": round(took, 2)}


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
                out = transcribe(fields.get("model"), data, fields.get("language", ""), fields.get("prompt", ""), task, gpu)
                if fields.get("response_format") == "text":
                    return self.reply(200, out["text"], "text/plain; charset=utf-8")
                if fields.get("response_format") == "verbose_json":
                    out["task"] = task
                    return self.reply(200, out)
                return self.reply(200, {"text": out["text"]})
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
