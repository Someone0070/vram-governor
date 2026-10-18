"""Runs one ASR or OCR job in its own Python environment; prints one JSON line.

  worker.py parakeet MODEL_DIR AUDIO.wav       -> {"text", "segments"}
  worker.py ppocr DET_DIR REC_DIR IMAGE.png    -> {"lines": [{"text", "score", "box"}]}
"""

import json
import sys


def parakeet(model_dir, audio_path):
    import numpy as np
    import onnx_asr
    import soundfile as sf
    try:
        import onnxruntime
        onnxruntime.preload_dlls()  # CUDA/cuDNN from the pip wheels, if present
    except Exception:
        pass
    samples, rate = sf.read(audio_path, dtype="float32")
    model = onnx_asr.load_model("nemo-parakeet-tdt-0.6b-v3", model_dir,
                                providers=["CUDAExecutionProvider", "CPUExecutionProvider"]).with_timestamps()
    # Long recordings in 60 s windows (one pass over hours of audio would not
    # fit memory); Parakeet keeps punctuation and casing within each window.
    window = 60 * rate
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


def ppocr(det_dir, rec_dir, image_path):
    import os
    os.environ.setdefault("PADDLE_PDX_DISABLE_MODEL_SOURCE_CHECK", "True")
    from paddleocr import PaddleOCR
    ocr = PaddleOCR(text_detection_model_name="PP-OCRv5_server_det", text_detection_model_dir=det_dir,
                    text_recognition_model_name="PP-OCRv5_server_rec", text_recognition_model_dir=rec_dir,
                    use_doc_orientation_classify=False, use_doc_unwarping=False, use_textline_orientation=False,
                    # PaddlePaddle 3.3's OneDNN path fails on these models
                    # (ConvertPirAttribute2RuntimeAttribute not supported).
                    device="cpu", enable_mkldnn=False)
    lines = []
    for page in ocr.predict(image_path):
        data = page.json.get("res", page.json) if hasattr(page, "json") else page
        texts, scores, boxes = data.get("rec_texts", []), data.get("rec_scores", []), data.get("rec_polys", data.get("dt_polys", []))
        for index, text in enumerate(texts):
            box = boxes[index] if index < len(boxes) else []
            lines.append({"text": text, "score": round(float(scores[index]), 4) if index < len(scores) else None,
                          "box": [[int(x), int(y)] for x, y in box] if len(box) else []})
    return {"lines": lines}


if __name__ == "__main__":
    kind = sys.argv[1]
    if kind == "parakeet":
        out = parakeet(sys.argv[2], sys.argv[3])
    elif kind == "ppocr":
        out = ppocr(sys.argv[2], sys.argv[3], sys.argv[4])
    else:
        raise SystemExit("unknown job " + kind)
    print(json.dumps(out))
