"""Persistent CPU worker for the speech server; one JSON request per line.

  speech_worker.py parakeet MODEL_DIR       {"audio": path} -> {"text", "segments"}
  speech_worker.py ocr DET_DIR REC_DIR      {"image": path} -> {"lines": [...]}

{"ping": true} loads the model and answers {"ok": true}. The model loads once
and stays in memory; both run on the CPU so they never compete for VRAM.
"""

import json
import os
import sys
import traceback


def parakeet_engine(model_dir):
    import numpy as np
    import onnx_asr
    import soundfile as sf
    model = onnx_asr.load_model("nemo-parakeet-tdt-0.6b-v3", model_dir, providers=["CPUExecutionProvider"]).with_timestamps()

    def run(request):
        samples, rate = sf.read(request["audio"], dtype="float32")
        window = 60 * rate  # one pass over hours of audio would not fit memory
        texts, segments = [], []
        for start in range(0, max(len(samples), 1), window):
            chunk = samples[start:start + window]
            if len(chunk) < rate // 4:
                continue
            result = model.recognize(np.ascontiguousarray(chunk), sample_rate=rate)
            text = (result.text or "").strip()
            if text:
                texts.append(text)
                offset = start / rate
                times = list(getattr(result, "timestamps", None) or [])
                segments.append({"start": round(offset + (times[0] if times else 0.0), 2),
                                 "end": round(offset + (times[-1] if times else len(chunk) / rate), 2), "text": text})
        return {"text": " ".join(texts), "segments": segments}
    return run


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


def main():
    kind = sys.argv[1]
    run = parakeet_engine(sys.argv[2]) if kind == "parakeet" else ocr_engine(sys.argv[2], sys.argv[3])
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
