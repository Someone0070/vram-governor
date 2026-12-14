#!/bin/bash
# Reset GPU clock locks when a card serving LB work is busy but its memory
# clock is pinned low.
# 2026-10-27: the RTX 5090 ran LB jobs at 100% load with memory at 405 MHz
# (P8, no throttle reason) -> 1.5 tok/s per job until nvidia-smi -rmc/-rgc.
# Only cards with a llama-server process count: a mining preset locks memory
# low on purpose, and this guard reset the RTX 3080 Ti's 810 MHz memory lock
# five times (2026-10-28/29). Cards are addressed by UUID, not index.
declare -A strikes
while true; do
  llama=$(nvidia-smi --query-compute-apps=gpu_uuid,process_name --format=csv,noheader 2>/dev/null | awk -F', *' '$2 ~ /llama-server/ {print $1}' | sort -u)
  while IFS=, read -r uuid util mem memmax; do
    uuid=${uuid// /}; util=${util// /}; mem=${mem// /}; memmax=${memmax// /}
    [[ "$util" =~ ^[0-9]+$ && "$mem" =~ ^[0-9]+$ && "$memmax" =~ ^[0-9]+$ ]] || continue
    if grep -qx -- "$uuid" <<<"$llama" && [ "$util" -gt 50 ] && [ $((mem * 2)) -lt "$memmax" ]; then
      strikes[$uuid]=$(( ${strikes[$uuid]:-0} + 1 ))
      if [ "${strikes[$uuid]}" -ge 2 ]; then
        nvidia-smi -i "$uuid" -rmc >/dev/null 2>&1; nvidia-smi -i "$uuid" -rgc >/dev/null 2>&1
        logger -t gpu-clock-guard "GPU $uuid (llama-server) busy ${util}% with memory clock ${mem}/${memmax} MHz; reset clock locks"
        strikes[$uuid]=0
      fi
    else
      strikes[$uuid]=0
    fi
  done < <(nvidia-smi --query-gpu=uuid,utilization.gpu,clocks.mem,clocks.max.mem --format=csv,noheader,nounits 2>/dev/null)
  sleep 10
done
