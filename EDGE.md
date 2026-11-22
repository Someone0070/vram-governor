# Stable edge routing

Clients must use the edge listener's public base URL for controller API calls. The edge holds synchronous requests while the controller restarts, generates `X-VRAM-Edge-Request` itself (caller values are stripped), and retries with the same identity. Do not point clients directly at the controller socket/listener if restart survival is required.

## Restart-held request paths

The edge uses the durable inference attach protocol for:

- `POST /v1/chat/completions`
- `POST /v1/completions`
- `POST /v1/responses`
- `POST /v1/embeddings`
- `POST /v1/audio/speech`
- `POST /v1/audio/transcriptions`
- `POST /v1/audio/translations`
- `POST /v1/ocr`

Audio and OCR uploads are buffered up to 256 MiB; bodies larger than 4 MiB spill to a temporary file while being replayed. Larger uploads receive HTTP 413. The controller retains the workload's edge identity, so retrying after a lost response attaches to that workload instead of submitting it again. Authentication and other request headers pass through unchanged.

Other paths pass through the edge as ordinary reverse proxy traffic. In particular, asynchronous workload submission endpoints do not get a held client response; clients should use their workload IDs and the workload status API for those operations.

`/v1/ocr` and the speech adapter paths share `runSpeech`, which cancels on disconnect only for direct (non-edge) clients.

`POST /v1/images/generations` remains ordinary pass-through. It can create multiple workloads for `n > 1`, and the current controller route does not assign a distinct durable edge identity to each item; replaying the same identity would collapse those workloads.
