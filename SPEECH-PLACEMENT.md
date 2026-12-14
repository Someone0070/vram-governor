# Speech placement

The placement policy is intended to make the speech server available on every
usable card. `vram-gpu-onboard` builds one runtime target per discovered card
that is not listed in `gpu-reserved.json`. Cards in `gpu-no-llm.json` still get
speech targets. Stable `gpuN` identities are mapped to the current CUDA and
Vulkan PCI-order indexes, so routes do not silently execute on a different
card.

The controller-side `Manager.SpeechPlacementTargets` helper orders targets
using fresh node inventory free MiB. It requires enough free VRAM for the
model, prefers a card reporting the model resident, then prefers the greatest
remaining capacity after accounting for current active requests. Model memory
uses a learned bound when supplied; otherwise the current defaults are 6 GiB
for `large`, 3 GiB for `medium`/Parakeet, 2 GiB for `small`/`base`/`tiny`, and
4 GiB for other engines. `reserved_for: mining` and `reserved_for: comfy` block
speech. `reserved_for: llm` is LLM-only and also blocks speech; an unreserved
card can serve any workload.

A speech backend 503 containing `GPU busy` or `out of memory` is retryable and
puts that route on a five-second retry cooldown, so the next candidate can be
tried. A speech queue with no card capacity can request one simple-scheduler
LLM route to drain after its oldest item waits 60 seconds. Existing LLM work is
allowed to finish. The scheduler's `reservedFor` field carries the temporary
drain marker; this is deliberately in-memory, so a controller restart clears
it. The caller must release the marker only after the speech queue has stayed
empty for at least two minutes.

Admission decisions should identify the chosen target and accelerator. A
reservation blocker names the card and its owner (for example, `card gpu2 is
reserved for LLM`); insufficient capacity is reported as a speech placement
capacity blocker. The helper's sorted candidate order is warm-model first,
then descending live free VRAM. Queue fan-out is limited by each target's
available slots and the live card-capacity check. The helper is exposed for
admission but is not currently invoked by the generic admission sorter: that
call site is in `internal/workloads/manager.go`, outside this task's allowed
write list. Likewise, the drain request and release methods need a queue
reconciliation caller to enforce their wait and hysteresis bounds.

## Onboarding

After adding, removing, or reserving a card, run this on that node to refresh
the node-agent speech runtime targets, the speech server device map, and the
load-balancer advertisements:

```sh
sudo vram-gpu-onboard apply
```

Preview the changes first with `sudo vram-gpu-onboard --dry-run`. Onboarding is
idempotent; its generated `zz-gpu-devices.conf` replaces stale device mappings
that it owns and restarts the speech service only when the mapping changes.
