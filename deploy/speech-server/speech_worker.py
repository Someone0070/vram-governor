"""Speech and OCR worker for the speech server; one JSON request per line.

  speech_worker.py parakeet MODEL_DIR [cuda] {"audio": path} -> {"text", "segments", "words"}
  speech_worker.py whisper|cohere         {"samples": npy_path, "language", "prompt", "task"}
  speech_worker.py ocr DET_DIR REC_DIR      {"image": path} -> {"lines": [...]}

{"ping": true} loads the model and answers {"ok": true}. The model loads once
and stays in memory until the server stops the worker to release its VRAM.
"""

from contextlib import redirect_stdout
import json
import os
import sys
import traceback


def parakeet_engine(model_dir, cuda=False):
    import numpy as np
    import onnx_asr
    import soundfile as sf
    providers = ["CUDAExecutionProvider", "CPUExecutionProvider"] if cuda else ["CPUExecutionProvider"]
    model = onnx_asr.load_model("nemo-parakeet-tdt-0.6b-v3", model_dir, providers=providers).with_timestamps()
    if cuda:
        # onnxruntime falls back to the CPU when CUDA cannot start (missing
        # CUDA/cuDNN libraries); a GPU route must fail instead, so the LB
        # runs the job elsewhere rather than on a slow hidden CPU path.
        import onnxruntime
        if "CUDAExecutionProvider" not in onnxruntime.get_available_providers() or not _uses_cuda(model):
            raise RuntimeError("CUDA is unavailable to onnxruntime (CUDA/cuDNN libraries missing?)")

    def run(request):
        samples, rate = sf.read(request["audio"], dtype="float32")
        window = 60 * rate  # one pass over hours of audio would not fit memory
        texts, words = [], []
        for start in range(0, max(len(samples), 1), window):
            chunk = samples[start:start + window]
            if len(chunk) < rate // 4:
                continue
            result = model.recognize(np.ascontiguousarray(chunk), sample_rate=rate)
            text = (result.text or "").strip()
            if not text:
                continue
            texts.append(text)
            offset, end_of_chunk = start / rate, (start + len(chunk)) / rate
            sys.stdout.write(json.dumps({"progress": round(end_of_chunk, 2)}) + "\n")  # seconds of audio done
            sys.stdout.flush()
            tokens = list(getattr(result, "tokens", None) or [])
            times = list(getattr(result, "timestamps", None) or [])
            first = len(words)
            for token, at in zip(tokens, times):
                at = offset + float(at)
                if words and len(words) > first and not token.startswith(" "):
                    words[-1]["word"] += token  # the rest of a word
                    continue
                if len(words) > first:
                    words[-1]["end"] = at
                words.append({"word": token if token.startswith(" ") else " " + token, "start": at, "end": at})
            if len(words) > first:
                last = words[-1]
                last["end"] = min(end_of_chunk, last["start"] + 0.6)
        segments = sentences(words, len(samples) / rate)
        return {"text": " ".join(texts), "segments": segments,
                "words": [{"word": w["word"].strip(), "start": round(w["start"], 2), "end": round(w["end"], 2)} for w in words if w["word"].strip()]}
    return run


def sentences(words, duration):
    """Sentence-like segments from timed words (as the speech server's
    words_to_segments)."""
    segments, current = [], []

    def close():
        if current:
            segments.append({"start": round(current[0]["start"], 2), "end": round(min(current[-1]["end"], duration), 2),
                             "text": "".join(w["word"] for w in current).strip()})

    for word in words:
        if current:
            span = current[-1]["end"] - current[0]["start"]
            ended = current[-1]["word"].rstrip()[-1:] in ".?!"
            if ended or word["start"] - current[-1]["end"] > 0.8 or span > 15:
                close()
                current = []
        current.append(word)
    close()
    return segments


def _uses_cuda(model):
    """Whether any onnxruntime session inside the onnx-asr model runs on CUDA."""
    seen, stack = set(), [model]
    while stack:
        obj = stack.pop()
        if id(obj) in seen:
            continue
        seen.add(id(obj))
        providers = getattr(obj, "get_providers", None)
        if callable(providers):
            try:
                if "CUDAExecutionProvider" in providers():
                    return True
            except Exception:  # noqa: BLE001
                pass
            continue
        for value in getattr(obj, "__dict__", {}).values():
            if hasattr(value, "__dict__") or callable(getattr(value, "get_providers", None)):
                stack.append(value)
    return False


def ocr_engine(det_dir, rec_dir):
    os.environ.setdefault("PADDLE_PDX_DISABLE_MODEL_SOURCE_CHECK", "True")
    from paddleocr import PaddleOCR
    ocr = PaddleOCR(text_detection_model_name="PP-OCRv5_server_det", text_detection_model_dir=det_dir,
                    text_recognition_model_name="PP-OCRv5_server_rec", text_recognition_model_dir=rec_dir,
                    use_doc_orientation_classify=False, use_doc_unwarping=False, use_textline_orientation=False,
                    # PaddlePaddle 3.3's OneDNN path fails on these models
                    # (ConvertPirAttribute2RuntimeAttribute not supported).
                    device="cpu", enable_mkldnn=False)

    def run(request):
        lines = []
        for page in ocr.predict(request["image"]):
            data = page.json.get("res", page.json) if hasattr(page, "json") else dict(page)
            texts, scores = data.get("rec_texts", []), data.get("rec_scores", [])
            boxes = data.get("rec_polys")
            if boxes is None:
                boxes = data.get("dt_polys", [])
            for index, text in enumerate(texts):
                box = boxes[index] if index < len(boxes) else []
                lines.append({"text": text, "score": round(float(scores[index]), 4) if index < len(scores) else None,
                              "box": [[int(x), int(y)] for x, y in box] if len(box) else []})
        return {"lines": lines}
    return run


def transformers_engine(kind):
    import numpy as np
    import torch
    if not torch.cuda.is_available():
        raise RuntimeError("CUDA is unavailable to torch")
    # Hard VRAM cap: the card is shared with llama.cpp routes calibrated around a
    # fixed reserve; without a cap the caching allocator took 12-16 GB and starved
    # them (2026-11-16). Over the cap the job's batch halves (OOM retry path).
    cap_mib = int(os.environ.get("VG_SPEECH_MAX_MIB", "0") or 0)
    if cap_mib > 0:
        total_mib = torch.cuda.get_device_properties(0).total_memory >> 20
        torch.cuda.set_per_process_memory_fraction(min(1.0, cap_mib / total_mib), 0)
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import vg_speech_server as speech
    output = sys.stdout

    def advance(done):
        output.write(json.dumps({"progress": done}) + "\n")
        output.flush()

    # Model loading and inference logs must not enter the JSON protocol.
    with redirect_stdout(sys.stderr):
        if kind == "whisper":
            speech.load_whisper()
        else:
            speech.load_cohere()

    def run(request):
        if "batch" in request:
            items = [(np.load(r["samples"], allow_pickle=False), r.get("language", ""), r.get("task", "transcribe")) for r in request["batch"]]
            with redirect_stdout(sys.stderr):
                results = speech.whisper_batch(items)
            return {"results": [{"text": t, "segments": s, "words": w} for t, s, w in results]}
        samples = np.load(request["samples"], allow_pickle=False)
        with redirect_stdout(sys.stderr):
            if kind == "whisper":
                text, segments, words = speech.whisper(samples, request.get("language", ""), request.get("prompt", ""), request.get("task", "transcribe"), bool(request.get("words")))
            else:
                text, segments, words = speech.cohere(samples, request.get("language", ""), advance)
        return {"text": text, "segments": segments, "words": words}
    return run


def main():
    kind = sys.argv[1]
    try:
        if kind in ("whisper", "cohere"):
            run = transformers_engine(kind)
        elif kind == "parakeet":
            run = parakeet_engine(sys.argv[2], "cuda" in sys.argv[3:])
        else:
            run = ocr_engine(sys.argv[2], sys.argv[3])
    except Exception as error:  # noqa: BLE001
        # Answer the waiting request with the reason (an onnxruntime arena
        # OOM on a full card, 2026-11-22) instead of a bare "worker exited",
        # then exit: the server starts a fresh worker for the next job.
        traceback.print_exc(file=sys.stderr)
        sys.stdin.readline()
        sys.stdout.write(json.dumps({"error": f"{type(error).__name__}: {error}"}) + "\n")
        sys.stdout.flush()
        sys.exit(1)
    for line in sys.stdin:
        try:
            request = json.loads(line)
            reply = {"ok": True} if request.get("ping") else run(request)
        except Exception as error:  # noqa: BLE001 - reported to the server
            traceback.print_exc(file=sys.stderr)
            reply = {"error": f"{type(error).__name__}: {error}"}
        sys.stdout.write(json.dumps(reply) + "\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
