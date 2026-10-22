#!/bin/bash
# Unattended node agent deploy on CT200: ct200-agent-deploy.sh <bundle dir>
# Bundle: vgna.new. Waits until no llama router is loading or has a busy slot
# (seen twice, 30 s apart), swaps the binary, rolls back if the agent does not
# stay up.
set -u
D=${1:?bundle dir}
log() { echo "$(date -u +%FT%TZ) $*" >> "$D/deploy.log"; }
PORTS="8080 8085 8102 8086 8205 8206 8207"
busy() {
  for p in $PORTS; do
    curl -s -m3 127.0.0.1:$p/models | grep -q '"value":"loading"' && return 0
    for m in $(curl -s -m3 127.0.0.1:$p/models | python3 -c 'import json,sys
try:
    [print(x["id"]) for x in json.load(sys.stdin)["data"] if x["status"]["value"] == "loaded"]
except Exception: pass'); do
      curl -s -m3 "127.0.0.1:$p/slots?model=$m" | grep -q '"is_processing":true' && return 0
    done
  done
  return 1
}
n=0
while [ $n -lt 2 ]; do
  if busy; then n=0; else n=$((n+1)); fi
  sleep 30
done
b=/usr/local/bin/vram-governor-node-agent
if cmp -s "$D/vgna.new" $b; then log "agent already current"; exit 0; fi
stamp=$(date -u +%Y%m%d%H%M%S)
cp -p $b $b.before-$stamp
install -m 755 "$D/vgna.new" $b
systemctl restart vram-governor-node-agent
sleep 15
if systemctl is-active --quiet vram-governor-node-agent; then
  log "node agent deployed and running"
  exit 0
fi
install -m 755 $b.before-$stamp $b
systemctl restart vram-governor-node-agent
sleep 5
log "agent failed to stay up; rolled back: $(systemctl is-active vram-governor-node-agent)"
exit 5
