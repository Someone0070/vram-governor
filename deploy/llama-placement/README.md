# Multi-GPU placement for the llama.cpp router

## Per-GPU tuning presets

Install `vram-gpu-presets` as `/usr/local/sbin/vram-gpu-presets`, its service
file in `/etc/systemd/system/`, the `.pth` hook and
`vram_gpu_preset_hook.py` in Python's system `dist-packages`, and
`nvidia-smi-preset-shim` as `/usr/local/bin/nvidia-smi` (ahead of
`/usr/bin`). Install the two scripts with mode `0755`. Enable
`vram-gpu-presets.service`. The service stores presets by
GPU UUID in `/etc/vram-governor/gpu-presets.json` (`VG_GPU_PRESETS`); its
append-only history, recorder events, and restore state are
`/var/lib/vram-governor/gpu-presets-history.jsonl`,
`/var/lib/vram-governor/gpu-preset-events.jsonl` (`VG_GPU_PRESET_EVENTS`), and
`/var/lib/vram-governor/gpu-presets-state.json`.

Use `vram-gpu-presets show`, `save <uuid|all>`, `apply <uuid|all>`,
`forget <uuid>`, and `history <uuid>` to inspect and manage presets. A preset
starts empty. Set tuning with any tool: the NVML hook and nvidia-smi shim record
successful setters immediately, and stable readable changes are saved after
30 seconds. `forget <uuid>` removes that card's saved preset while retaining a
history record. The daemon restores known cards at boot and when they return.
For the LB-shared card selected by `FILLER_GPU` (or legacy `FILLER_PCI`), only
the power limit is managed; LB jobs switch its clock profile independently.

`vram-llama-placement` decides, before every llama-server start, whether each
router model runs on the primary GPU or is split across all GPUs on the node.
It reads the cards from llama.cpp itself (`llama-server --list-devices`), the
context size from the active runtime profile (`LLAMA_CTX_SIZE`), and each
model's size and KV-cache shape from its GGUF metadata:

| Need (weights + KV + margin) | Placement |
|---|---|
| fits the primary GPU | `device = CUDA0` (other cards stay free) |
| fits all GPUs together | `device = CUDA0,Vulkan1`, `tensor-split` by VRAM, `n-gpu-layers = 99`, `fit = off` |
| fits nowhere | `device = CUDA0`, llama.cpp's auto-fit spills the rest to the CPU |

`fit = off` matters for split models: llama.cpp's auto-fit misjudged the
RX 6900 XT on this X99 board (no Resizable BAR, 256 MiB CPU-visible VRAM) and
put its share in system RAM (0.5 tok/s instead of 20).

## Context pools

Cards reserved for other work can be listed in `/etc/vram-governor/gpu-reserved.json`:
`[{"id":"GPU-<nvidia-smi UUID>","use":"mining"}]` (PCI addresses such as
`0000:04:00.0` are also accepted for AMD or UUID-less cards). Set
`VG_GPU_RESERVED_FILE` to use another path. Reserved cards keep their stable
number but are omitted from LB capacity, routes and calibration; an invalid
file disables GPU advertisement until it is corrected.

Each model also gets one shared context pool (llama.cpp's unified KV cache)
instead of fixed slots: `ctx-size` is the pool, `parallel` the number of
concurrent requests, `kv-unified = 1`. Requests draw tokens from the pool, so
many short chats run side by side while one long-context job can use most of
it. The pools are written to `/etc/vram-governor/llama-model-pools.json`; the
node agent advertises them (`model_pools_file`) and the controller admits a
request if its context (`governor.context_tokens`, at least ~4 bytes of
payload per token, plus `max_tokens` or 2048) fits the model's per-request
maximum and the pool's unreserved tokens. A request beyond the per-request
maximum gets HTTP 400 `context_length_exceeded`; a full pool makes it wait.

Single-GPU pools come from `llama-fit-params` (llama.cpp's own projection,
cached in `/var/lib/vram-governor/llama-fit-cache.json`): the largest context
that keeps every layer on the GPU with 1 GiB free. An estimate that missed the
per-slot state (4B, 210k tokens, 8 slots) made llama.cpp move layers to the
CPU: 104 -> 38 tok/s. Split models use the tool's estimate with auto-fit off
(llama.cpp's fit refuses a fixed tensor split), so a wrong pool fails the load
instead of slowing it down. The router command line must not set
`--ctx-size`/`--parallel`: they override every model's preset.

## MTP speculative decoding

Models with multi-token-prediction layers (`nextn_predict_layers` in the
GGUF: the Qwen3.8 4B and 27B here) run with `spec-type = draft-mtp`. Through
the LB, single request (CT200, 2026-10-17):

| Model | Without MTP | With MTP | Pool without / with |
|---|---|---|---|
| qwen3.8_4b (4070 SUPER) | 103 tok/s | 130-138 tok/s | 186k / 87.5k tokens |
| qwen3.8-27b Q5 (split) | 20.0 | 31.0 | 30.2k / 27.1k |
| qwen3.8-27b Q6 (split) | 18.8 | 28-30 | 35.6k / 32k |

Eight concurrent 4B chats finish faster with MTP (8.9 s vs 12.4 s); four
concurrent 27B requests take about the same (52 vs 49 s).

The draft context needs VRAM that neither this tool's estimate nor
llama-fit-params accounts for, and part of it is only allocated on the first
generation. Too little and llama.cpp moves layers to the CPU (4B at a 131k
pool: 38 tok/s) or, with `fit = off`, aborts with CUDA out of memory. So
`--calibrate` starts a real llama-server per MTP model, binary-searches the
largest pool that loads with every layer on the GPUs and completes a short
generation, then keeps 90% of it after two more clean runs (the 27B Q6 at its
full pool passed once and then failed in the router). A model without a
calibrated MTP pool runs without MTP; `mtp = off` in the base file disables
it. Run `--calibrate` with llama-server stopped.

Hand-written settings (embedding mode, KV-cache types, `placement = single`
to keep a model on the primary GPU, ...) go in
`/etc/vram-governor/llama-presets.base.ini` and always win; the router reads
the generated `/etc/vram-governor/llama-presets.ini`. Run with `--dry-run` to
see the decisions and the estimates behind them.

## Quick calibration (minutes, automatic)

`vram-llama-quickcal` measures each model on every card it fits alone and on
the smallest greedy card set that fits models too large for one card. Cards
are ranked by that model's recorded single-card speed (VRAM breaks ties and
fills in when there is no record). A measured concurrency curve can permit
one larger set when the smallest set reaches its stream-memory limit. Each
set starts with a capacity-weighted split, then uses measured per-card
buffers to derive an N-way split and tests at most one perturbation toward
the fastest member. The run ceiling is `N + 3 * (MAX_SET_CARDS + 2)` (smallest set, one set without each of its cards, one larger): N single-card runs plus
three split ratios for each of at most two sets. The candidate picker never
enumerates subsets. Runs on disjoint cards start continuously, so singles and
small sets keep the available cards busy. A dry-run summary reports per-model
runs and the estimated timeline; `--simulate-timeline` prints estimates for
synthetic 4- and 8-card mixed-GPU nodes using the configured model files,
without querying GPUs.

Each run loads from RAM, warms up, tests concurrent jobs, and records the
per-device buffer sizes llama.cpp logs. A per-model fit predicts every ratio:

| Quantity | Model (share s on the primary GPU) |
|---|---|
| time per generated token | s·a + (1−s)·b + c when split |
| time per prompt token | s·a' + (1−s)·b' |
| pool hint | min over GPUs of (free bytes − fixed KV) ÷ growing KV bytes per token |

On InternVL3.5-8B (4070 SUPER + 6900 XT) the fit is within 1.3% for
generation, 6% for prompt and 5% for the pool. Some ratios collapse at layer
boundaries no formula predicts (Gemma 4 26B: prompt 2180 tok/s at 56:44,
134 at 52:48): a split far below the best measured one is excluded from the
fit and its neighbourhood skipped. KV is sampled at two contexts to separate
fixed sliding-window (SWA/iSWA) buffers from per-token growth. These estimates
only rank candidates and seed the search: each selected eligible single-card
or split placement gets a pool measured by real server loads, with MTP and its projector
(including an image request) when present. The search doubles upward to the
trained context or a failed load, then bisects to 256 tokens; load count grows
logarithmically with context. It retains the router reserve, 1 GiB working room,
and 10% pool headroom below the trained cap, and verifies the final setting.
`--calibrate` and `--sweep` use the same search. Only the measured pool is checked against the
minimum useful context: a linear KV estimate can understate Gemma's pool by
several times, and compute buffers can grow non-linearly. Old skip records
without a measured pool are re-judged on the next `--missing` run; measured
records are retained.

Results per role go to the calibration cache: `gpuN` (each GPU alone) and
stable `gpusA-B-C` roles for accepted multi-card sets. `vram-llama-autocal` (path unit on the models
directory and base presets, an hourly timer, at boot) calibrates whatever
has no result for the current files, GPUs and llama.cpp build. Calibration,
slot-cost measurement and automatic router resizing require a full timer
period without LB work: **60 minutes** with the shipped hourly timer.
Autocal derives this interval from the installed timer's `OnCalendar`
(`minutely`, `hourly`, `daily`); for other schedules set
`CALIBRATION_IDLE_SECONDS` to the timer period in seconds. The controller
checks recently served work, active reservations and queued work that the
node can serve. Autocal also checks router request journals and every
loaded model's slots. Busy or unknown state exits 0 and tries again on the
next timer; it does not wait for a brief gap between requests.

Before touching routers, autocal writes a unique token and the idle interval
to `/run/vram-llama-maintenance`. The updated node agent reports it on its
next heartbeat. The controller fences new local dispatch to the node and,
only when idle, acknowledges that token; the agent writes
`/run/vram-llama-maintenance.ack`. Autocal requires that exact acknowledgement
(default `MAINTENANCE_ACK_SECONDS=15`), then rechecks slots before stopping
anything. Deploy the controller and node-agent changes together: an older
agent/controller cannot acknowledge the marker, so autocal safely skips.
If a custom `VRAM_LLAMA_MAINTENANCE_FILE` is used, set it identically for
autocal and the node agent.

New requests wait with clients attached during an acknowledged hold.
TERM, INT and EXIT restore the units autocal stopped, then remove the marker
and acknowledgement. The next heartbeat clears the hold and signals
admission immediately; successful runtime discovery/probes restore failed
routes. An acknowledged marker survives an agent/controller reconnect.
If router restoration fails, the marker remains to keep admission fenced.
After an untrappable kill or a failed restoration, restore the stopped
routers and remove both marker files manually before resuming calibration.

## Cached prompt-prefix reuse

Router startup and `--dry-run` only read prefix results from
`VG_LLAMA_CALIBRATION` (default
`/var/lib/vram-governor/llama-placement-calibration.json`). They never start a
probe server or send inference requests. Missing or stale results add no prefix
flags. The existing `prefix-reuse|v1|` key is unchanged: model ID, file size and
nanosecond mtime, placement/context dictionary, llama.cpp version output, probe
length and warm generation length must all match. Operator overrides still win.

Autocal checks `--prefix-check` with each router's systemd environment, even
when quick calibration has no missing placements. Only after the existing
sustained-idle checks, exact controller acknowledgement, final slot recheck and
router stops does it run `--calibrate-prefix`, sequentially per active router.
This mode only writes the calibration cache; it does not write presets or pools.
An exit status of 10 requests regeneration when the chosen flags differ from the
router's generated preset, including removal of old flags after a failed probe.
Autocal accepts that request only for a router it stopped under its acknowledged
fence. Its existing cleanup restores stopped routers through cache-only
ExecStartPre, then releases admission. Unchanged results cause no extra restart.
Do not run `--calibrate-prefix` against live routers outside this hold.

The first sample measures load time L and prefill time P for the derived probe
length. All C candidate settings share one deadline, measured from the beginning:
`C * (L + 2 * P)` seconds (one load and two prompts per candidate). Time already
spent, including warm generation, counts against it. Before those timings exist,
the bootstrap ceiling uses the existing 300-second load/request ceilings combined.
A watchdog kills the temporary server at the deadline, including blocked requests.
Any error, incomplete rewind, unsafe GPU load, missing timing or timeout records a
plain result. Slow warm generation can therefore intentionally reject a probe.
The log includes candidate timings, cached tokens, budget, and the winner or
fallback. Results use a unique temporary file, flush/fsync, and atomic replace;
failed results are retried only after their identity changes or that exact prefix
entry is removed during maintenance. Preserve unrelated placement records.

### Updating CT200 after the 2026-10-21 rollback

Stage these files inside CT200 in a separate directory. Keep the current
`.before-c1` and `.c1-slow` copies. Stop the autocal timer and path first, and
let any active autocal invocation finish (check `systemctl status
vram-llama-autocal.service`); do not replace scripts during calibration. This
update does not require an immediate router restart.

From the staged `deploy/llama-placement` directory in CT200:

```sh
systemctl stop vram-llama-autocal.timer vram-llama-autocal.path
# Verify autocal.service is inactive before continuing.
backup=$(mktemp -d /root/llama-placement-backup.XXXXXX)
cp -a /usr/local/sbin/vram-llama-placement /usr/local/sbin/vram-llama-autocal "$backup/"
cp -a /etc/systemd/system/vram-llama-autocal.* "$backup/"
# Normalize staging line endings only; preserve UTF-8 and all other characters.
python3 - <<'PY'
from pathlib import Path
for name in ('vram-llama-placement', 'vram-llama-autocal',
             'vram-llama-autocal.service', 'vram-llama-autocal.path',
             'vram-llama-autocal.timer'):
    p = Path(name)
    p.write_bytes(p.read_bytes().replace(b'\r\n', b'\n'))
PY
python3 -m unittest discover -s . -p 'test_*.py' -v
python3 -m py_compile vram-llama-placement vram-llama-quickcal test_prefix_reuse.py
bash -n vram-llama-autocal
install -m 0755 vram-llama-placement /usr/local/sbin/vram-llama-placement.new
install -m 0755 vram-llama-autocal /usr/local/sbin/vram-llama-autocal.new
mv /usr/local/sbin/vram-llama-placement.new /usr/local/sbin/vram-llama-placement
mv /usr/local/sbin/vram-llama-autocal.new /usr/local/sbin/vram-llama-autocal
install -m 0644 vram-llama-autocal.service vram-llama-autocal.path vram-llama-autocal.timer /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now vram-llama-autocal.timer vram-llama-autocal.path
systemctl start --no-block vram-llama-autocal.service
journalctl -u vram-llama-autocal.service -f
```

The service skips busy or unacknowledged nodes. Let it perform the next eligible
idle calibration and restoration; verify the candidate/winner logs, router health,
and generated presets before checking cache-hit improvements in traffic. Unit
contents need no timeout increase. To roll back, stop timer/path, let autocal
finish, restore the two backed-up scripts and units, run `daemon-reload`, and
re-enable timer/path. Apply router changes only at a subsequent fenced idle
restoration; do not restart a busy router or remove a live maintenance marker.

## Per-GPU routers

One router per GPU plus one for split models, so the controller can run a
copy of a model on each card and split only when needed:

| Unit | Port (LB tunnel) | GPU(s) | Role |
|---|---|---|---|
| `llama-server` + `zz-placement-gpu0.conf` | 8080 (9445) | 4070 SUPER | `gpu0` |
| `llama-gpu1.service` | 8085 (9447) | 6900 XT | `gpu1` |
| `llama-split.service` | 8086 (9448) | both | `split` |

Each router gets its own models directory of links, presets and pools
(`VG_LLAMA_ROLE`). The node agent advertises the split router with
`companion_accelerator_indexes: [1]`; the controller holds both GPUs' leases
while it runs, evicts the per-card routers' models before it loads, and
prefers whichever copy finishes a request sooner (pools carry measured
decode and prompt speeds). Vision projectors are pinned to the model's GPU
(`mmproj-device`); the 6900 XT router runs without CUDA visible.

## Mixed NVIDIA + AMD build

Splitting across vendors needs llama.cpp built with both backends; the same
commit as the CUDA-only build, plus Vulkan (RADV for the AMD card, the
NVIDIA driver's Vulkan ICD for the other):

```sh
apt-get install mesa-vulkan-drivers vulkan-tools libvulkan-dev glslc spirv-headers
rsync -a --exclude build /root/llama.cpp/ /root/llama.cpp-mixed/
cd /root/llama.cpp-mixed
cmake -B build -DCMAKE_BUILD_TYPE=Release -DGGML_CUDA=ON -DGGML_CUDA_FA=ON -DGGML_VULKAN=ON \
  -DCMAKE_CUDA_ARCHITECTURES="86;89" -DGGML_NATIVE=ON -DLLAMA_CURL=OFF
cmake --build build -j8 --target llama-server llama-bench llama-fit-params
```

The AMD card must be visible in the container (`/dev/dri`, `/dev/kfd`, cgroup
majors 226 and kfd's dynamic one; see `fix-lxc-nvidia-uvm.sh` on the host).

## Install (CT200)

```sh
install -m 0755 vram-llama-placement /usr/local/sbin/
install -m 0755 vram-gpu-onboard /usr/local/sbin/
install -m 0644 vram-gpu-onboard-recheck.service vram-gpu-onboard-recheck.timer /etc/systemd/system/
mv /etc/vram-governor/llama-presets.ini /etc/vram-governor/llama-presets.base.ini
install -m 0644 zz-placement.conf /etc/systemd/system/llama-server.service.d/
systemctl daemon-reload
systemctl enable --now vram-gpu-onboard-recheck.timer
systemctl restart llama-server
```

The five minute recheck only changes availability for configured routes. It
does nothing when GPU discovery or the stable PCI index table is incomplete;
onboarding reports an error in that case, and placement keeps its last preset.

Without a second card the tool pins every model to the primary GPU, so the
mixed build and the placement step are safe to leave in place after the card
is removed.

## Measured (CT200, 2026-10-17)

qwen3.8-27b at four sizes (dense; Q3/Q4/Q8 re-quantized from Q6_K for the
test), llama-server, ~720-token prompt, 200 generated tokens. RTX 4070 SUPER
12 GB (CUDA) + RX 6900 XT 16 GB (Vulkan/RADV), X99 board, PCIe 3.0.

| Model | 4070 SUPER alone (CPU spill) | 6900 XT alone | Both cards |
|---|---|---|---|
| 13.5 GB (Q3_K_M) | 6.2 tok/s | 27.2 tok/s | 26.3 tok/s (72:28) |
| 16.8 GB (Q4_K_M) | 4.6 tok/s | does not fit | 24.5 tok/s (60:40) |
| 20.8 GB (Q5_K_M) | 3.2 tok/s | does not fit | 20.0 tok/s (50:50) |
| 29.0 GB (Q8_0) | 2.2 tok/s | does not fit | 6.8 tok/s (57/65 layers on GPUs, rest CPU) |

Generation is bound by memory bandwidth: every token reads all weights once,
VRAM at ~500-900 GB/s, the X99's DDR4 at ~40-50 GB/s. A few GB left on the
CPU dominate, which is why the tool fills every GPU before the CPU.

Split ratios matter: some run at half speed or less (13.5 GB at 42:58:
15.7 tok/s; 16.8 GB at 54:46: 12.0; 27B Q6 at 50:50: 10.1 vs 18.7-19.0 at
46:54, 42:58 and 37:63), different per model. `--calibrate` (llama-bench)
picks the ratio; with the pool settings in the presets, llama-server matches
the benchmark (27B Q6 at 46:54: 18.7 tok/s on repeated loads and after
swapping from other models through the LB). An earlier 9.7 tok/s came from
the router's global `--ctx-size`/`--parallel` overriding the presets.

The amdgpu memory counters do not tell a good load from a bad one on this
board: with the 6900 XT's share running at full speed, both
`mem_info_vram_used` and the process's `drm-memory-vram` read 0 and the
share shows up as GTT. Check tokens per second instead.
