"""Speech-to-text and OCR nodes for ComfyUI (local weights).

Whisper large-v3 runs in ComfyUI's own Python (transformers). Parakeet TDT
(onnx-asr + onnxruntime) and PP-OCRv5 (PaddleOCR) run in their own virtual
environments through the worker script next to this file, so their pinned
numpy/OpenCV/CUDA libraries cannot break ComfyUI's.

Every node returns the plain text plus a JSON string with segments (start,
end, text) or OCR lines (text, score, box). ComfyUI's models are unloaded
first and the GPU is freed after each node, like the other speech nodes.
"""

import gc
import json
import os
import subprocess
import tempfile
import threading

import numpy as np
import torch

import comfy.model_management as mm

HERE = os.path.dirname(os.path.abspath(__file__))
WORKER = os.path.join(HERE, "worker.py")
WHISPER_DIR = os.environ.get("VG_WHISPER_DIR", "/models/asr/whisper-large-v3")
COHERE_DIR = os.environ.get("VG_COHERE_DIR", "/models/asr/cohere-transcribe-03-2026")
PARAKEET_DIR = os.environ.get("VG_PARAKEET_DIR", "/models/asr/parakeet-tdt-0.6b-v3-onnx")
ASR_PYTHON = os.environ.get("VG_ASR_PYTHON", "/opt/vg-asr-venv/bin/python")
OCR_PYTHON = os.environ.get("VG_OCR_PYTHON", "/opt/vg-ocr-venv/bin/python")
OCR_DET_DIR = os.environ.get("VG_OCR_DET_DIR", "/models/ocr/PP-OCRv5_server_det")
OCR_REC_DIR = os.environ.get("VG_OCR_REC_DIR", "/models/ocr/PP-OCRv5_server_rec")
RATE = 16000

_lock = threading.Lock()
_whisper = {"pipe": None}
_cohere = {"model": None, "processor": None}


def _mono16k(audio):
    import torchaudio.functional as AF
    waveform = audio["waveform"][0].float().mean(dim=0)
    if audio["sample_rate"] != RATE:
        waveform = AF.resample(waveform, audio["sample_rate"], RATE)
    return waveform.cpu().numpy().astype(np.float32)


def _free_gpu():
    mm.unload_all_models()
    mm.soft_empty_cache()


def _run_worker(python, args, timeout=3600):
    """Run worker.py in another environment; return its JSON result."""
    done = subprocess.run([python, WORKER] + args, capture_output=True, text=True, timeout=timeout)
    if done.returncode != 0:
        raise RuntimeError((done.stderr or done.stdout or "worker failed").strip()[-2000:])
    return json.loads(done.stdout.strip().splitlines()[-1])


def _write_wav(samples):
    import soundfile as sf
    handle = tempfile.NamedTemporaryFile(suffix=".wav", delete=False)
    handle.close()
    sf.write(handle.name, samples, RATE, subtype="PCM_16")
    return handle.name


class VGWhisperTranscribe:
    @classmethod
    def INPUT_TYPES(cls):
        return {"required": {"audio": ("AUDIO",)},
                "optional": {"language": ("STRING", {"default": ""}),
                             "task": (["transcribe", "translate"], {"default": "transcribe"}),
                             "context": ("STRING", {"default": "", "multiline": True})}}

    RETURN_TYPES = ("STRING", "STRING")
    RETURN_NAMES = ("text", "segments_json")
    FUNCTION = "run"
    CATEGORY = "vram-governor/asr"

    def run(self, audio, language="", task="transcribe", context=""):
        samples = _mono16k(audio)
        failure = None
        with _lock:
            try:
                _free_gpu()
                device = mm.get_torch_device()
                if _whisper["pipe"] is None:
                    from transformers import pipeline
                    _whisper["pipe"] = pipeline("automatic-speech-recognition", model=WHISPER_DIR, dtype=torch.float16, device="cpu")
                pipe = _whisper["pipe"]
                pipe.model.to(device)
                pipe.device = torch.device(device)
                generate = {"task": task}
                if language.strip():
                    generate["language"] = language.strip().lower()
                if context.strip():
                    generate["prompt_ids"] = pipe.tokenizer.get_prompt_ids(context.strip(), return_tensors="pt").to(device)
                with torch.inference_mode():
                    result = pipe(samples.copy(), chunk_length_s=30, batch_size=8, return_timestamps=True, generate_kwargs=generate)
                segments = [{"start": c["timestamp"][0], "end": c["timestamp"][1], "text": c["text"].strip()} for c in result.get("chunks", [])]
                text = result["text"].strip()
            except Exception as error:  # noqa: BLE001 - re-raised after cleanup
                failure = (type(error) if isinstance(error, torch.OutOfMemoryError) else RuntimeError, str(error))
            finally:
                if _whisper["pipe"] is not None:
                    _whisper["pipe"].model.to("cpu")
                gc.collect()
                mm.soft_empty_cache()
        if failure:
            raise failure[0](failure[1])
        return (text, json.dumps(segments))


class VGParakeetTranscribe:
    @classmethod
    def INPUT_TYPES(cls):
        return {"required": {"audio": ("AUDIO",)}}

    RETURN_TYPES = ("STRING", "STRING")
    RETURN_NAMES = ("text", "segments_json")
    FUNCTION = "run"
    CATEGORY = "vram-governor/asr"

    def run(self, audio):
        path = _write_wav(_mono16k(audio))
        try:
            with _lock:
                _free_gpu()
                result = _run_worker(ASR_PYTHON, ["parakeet", PARAKEET_DIR, path])
        finally:
            os.unlink(path)
        return (result["text"], json.dumps(result["segments"]))


class VGCohereTranscribe:
    @classmethod
    def INPUT_TYPES(cls):
        return {"required": {"audio": ("AUDIO",)},
                "optional": {"language": ("STRING", {"default": "en"})}}

    RETURN_TYPES = ("STRING", "STRING")
    RETURN_NAMES = ("text", "segments_json")
    FUNCTION = "run"
    CATEGORY = "vram-governor/asr"

    def run(self, audio, language="en"):
        samples = _mono16k(audio)
        if not os.path.isdir(COHERE_DIR):
            raise RuntimeError("Cohere Transcribe weights are not installed at " + COHERE_DIR)
        language = (language or "en").strip().lower()
        failure = None
        with _lock:
            try:
                _free_gpu()
                # Native in transformers >= 5.4 (the repo's remote code is older).
                from transformers import AutoProcessor, CohereAsrForConditionalGeneration
                device = mm.get_torch_device()
                if _cohere["model"] is None:
                    _cohere["processor"] = AutoProcessor.from_pretrained(COHERE_DIR)
                    _cohere["model"] = CohereAsrForConditionalGeneration.from_pretrained(COHERE_DIR, dtype=torch.bfloat16).eval()
                processor, model = _cohere["processor"], _cohere["model"].to(device)
                # The processor splits long audio itself and decode() joins the chunks.
                inputs = processor(audio=samples, sampling_rate=RATE, return_tensors="pt", language=language)
                chunk_index = inputs.get("audio_chunk_index")
                inputs.to(device, dtype=model.dtype)
                with torch.inference_mode():
                    ids = model.generate(**inputs, max_new_tokens=256)
                text = processor.decode(ids, skip_special_tokens=True, audio_chunk_index=chunk_index, language=language)
                text = (text[0] if isinstance(text, list) else text).strip()
                segments = [{"start": 0.0, "end": round(len(samples) / RATE, 2), "text": text}]
            except Exception as error:  # noqa: BLE001 - re-raised after cleanup
                failure = (type(error) if isinstance(error, torch.OutOfMemoryError) else RuntimeError, str(error))
            finally:
                if _cohere["model"] is not None:
                    _cohere["model"].to("cpu")
                gc.collect()
                mm.soft_empty_cache()
        if failure:
            raise failure[0](failure[1])
        return (text, json.dumps(segments))


class VGPaddleOCR:
    @classmethod
    def INPUT_TYPES(cls):
        return {"required": {"image": ("IMAGE",)}}

    RETURN_TYPES = ("STRING", "STRING")
    RETURN_NAMES = ("text", "lines_json")
    FUNCTION = "run"
    CATEGORY = "vram-governor/ocr"

    def run(self, image):
        from PIL import Image
        frame = (image[0].cpu().numpy().clip(0, 1) * 255).astype(np.uint8)
        handle = tempfile.NamedTemporaryFile(suffix=".png", delete=False)
        handle.close()
        Image.fromarray(frame).save(handle.name)
        try:
            # CPU only: the GPU stays free for the models around it.
            result = _run_worker(OCR_PYTHON, ["ppocr", OCR_DET_DIR, OCR_REC_DIR, handle.name])
        finally:
            os.unlink(handle.name)
        return ("\n".join(line["text"] for line in result["lines"]), json.dumps(result["lines"]))


NODE_CLASS_MAPPINGS = {
    "VGWhisperTranscribe": VGWhisperTranscribe,
    "VGParakeetTranscribe": VGParakeetTranscribe,
    "VGCohereTranscribe": VGCohereTranscribe,
    "VGPaddleOCR": VGPaddleOCR,
}
NODE_DISPLAY_NAME_MAPPINGS = {
    "VGWhisperTranscribe": "Transcribe speech (Whisper large-v3)",
    "VGParakeetTranscribe": "Transcribe speech (Parakeet TDT v3)",
    "VGCohereTranscribe": "Transcribe speech (Cohere Transcribe)",
    "VGPaddleOCR": "Read text (PP-OCRv5)",
}
