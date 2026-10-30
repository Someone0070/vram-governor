#!/bin/bash
# Boot-time ceiling per GPU: min(CAP, the card's maximum). This is a safety
# ceiling, not a preset: vram-gpu-presets (CT200) applies each card's saved
# preset after boot and never above what this set. History: written for a
# 500 W PSU; on 2026-10-29 three cards mined at ~940 W at the wall, so the
# PSU has been upgraded (rating unconfirmed). Each card gets
# min(CAP, its own maximum) - one shared limit failed
# for every card whenever any card's maximum was lower (RTX 4070 SUPER: 220 W),
# which left all GPUs uncapped (2026-10-23 11:55 boot, host reset 18:43).
# 2026-10-27: RTX 5090 alone; owner set a 475 W hard cap (it reboots above); lowered to 400 W after it fell off the bus at ~410 W mining.
# 320 W is below the 5090 minimum, so the old value would leave it uncapped.
CAP=400
nvidia-smi -pm 1 >/dev/null 2>&1
ok=0; fail=0
while IFS=, read -r idx max min; do
  idx=${idx// /}; max=${max// /}; max=${max%%.*}; min=${min// /}; min=${min%%.*}
  [[ "$idx" =~ ^[0-9]+$ ]] || continue
  lim=$CAP; [[ "$max" =~ ^[0-9]+$ ]] && [ "$max" -lt "$lim" ] && lim=$max
  # a cap below the card's minimum would fail and leave it uncapped (320 W on an RTX 5090, min 400 W)
  [[ "$min" =~ ^[0-9]+$ ]] && [ "$min" -gt "$lim" ] && lim=$min
  if nvidia-smi -i "$idx" -pl "$lim" >/dev/null 2>&1; then ok=$((ok+1)); logger -t gpu-powercap "GPU $idx power limit set to ${lim}W"
  else fail=$((fail+1)); logger -t gpu-powercap "GPU $idx: setting power limit to ${lim}W FAILED"; fi
done < <(nvidia-smi --query-gpu=index,power.max_limit,power.min_limit --format=csv,noheader,nounits 2>/dev/null)
[ $((ok+fail)) -gt 0 ] || logger -t gpu-powercap "no NVIDIA GPU visible; nothing capped"
[ "$fail" -eq 0 ]
