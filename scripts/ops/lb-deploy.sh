#!/bin/bash
# Unattended controller deploy: lb-deploy.sh <bundle dir>
# Bundle: optional NNNN_*.sql migrations (applied in order), vgc.new
# (controller), optional vge.new (edge), optional node-assets/ (what the
# one-line node join installs; built by scripts/build-node-join-assets.sh)
# and optional pre.sh / post.sh hooks.
# Waits for an empty queue (seen twice, 30 s apart, rechecked right before the
# swap) unless the bundle has a file named no-queue-gate (only once the edge
# holds client connections across restarts). Rolls back the binaries if the
# controller is not healthy afterwards.
set -u
D=${1:?bundle dir}
log() { echo "$(date -u +%FT%TZ) $*" >> "$D/deploy.log"; }
cd /root/lb-i2v
if [ ! -e "$D/no-queue-gate" ]; then
  while true; do
    n=0
    while [ $n -lt 2 ]; do
      q=$(python3 wl.py 2>/dev/null | head -1)
      if [ "$q" = "Counter()" ]; then n=$((n+1)); else n=0; fi
      sleep 30
    done
    q=$(python3 wl.py 2>/dev/null | head -1)
    [ "$q" = "Counter()" ] && break
    log "queue refilled at the last check: $q"
  done
  log "queue empty"
fi
[ -x "$D/pre.sh" ] && { "$D/pre.sh" >> "$D/deploy.log" 2>&1 || { log "pre.sh failed; nothing deployed"; exit 3; }; }
for sql in $(ls "$D"/[0-9][0-9][0-9][0-9]_*.sql 2>/dev/null | sort); do
  { echo 'SET ROLE "vram-governor";'; cat "$sql"; } | sudo -u postgres psql -d vram_governor -v ON_ERROR_STOP=1 -q || { log "migration $(basename "$sql") failed; controller not deployed"; exit 4; }
  log "applied $(basename "$sql")"
done
stamp=$(date -u +%Y%m%d%H%M%S)
# keep the disk from filling: newest 5 binary backups, newest 3 bundles
for b in /usr/local/bin/vram-governor-controller /usr/local/bin/vram-governor-edge; do ls -t "$b".before-* 2>/dev/null | tail -n +6 | xargs -r rm -f; done
ls -td /root/deploy-* 2>/dev/null | grep -vx "$D" | tail -n +3 | xargs -r rm -rf
swap() { # new installed
  [ -f "$1" ] || return 0
  cmp -s "$1" "$2" && return 0
  [ -f "$2" ] && cp -p "$2" "$2.before-$stamp"
  install -m 755 -o root -g root "$1" "$2"
  echo "$2" >> "$D/swapped"
}
rm -f "$D/swapped"
swap "$D/vge.new" /usr/local/bin/vram-governor-edge
swap "$D/vgc.new" /usr/local/bin/vram-governor-controller
systemctl daemon-reload
systemctl restart vram-governor-controller
# The edge holds client connections across core restarts: restart it only
# when its own binary changed, start it when it is enabled but not running.
if grep -qx /usr/local/bin/vram-governor-edge "$D/swapped" 2>/dev/null; then
  systemctl restart vram-governor-edge
elif systemctl is-enabled --quiet vram-governor-edge 2>/dev/null; then
  systemctl is-active --quiet vram-governor-edge || systemctl start vram-governor-edge
fi
healthy=0
for i in $(seq 1 30); do
  sleep 2
  if systemctl is-active --quiet vram-governor-controller && curl -sk -o /dev/null -w '%{http_code}' https://127.0.0.1:8443/healthz | grep -q 200; then healthy=1; break; fi
done
if [ $healthy = 1 ] && [ -x "$D/post.sh" ]; then
  "$D/post.sh" >> "$D/deploy.log" 2>&1 || healthy=0
fi
if [ $healthy = 1 ] && [ -d "$D/node-assets" ]; then
  # New nodes must install the agent that matches this controller. Swap the
  # whole directory; regenerate the manifest here (Linux sha256sum format).
  A=/var/lib/vram-governor/node-assets
  rm -rf "$A.new" && cp -r "$D/node-assets" "$A.new" && rm -f "$A.new/SHA256SUMS" &&
    (cd "$A.new" && chmod 755 node-agent vram-governor-pack-helper node-join.sh && find . -type f ! -name SHA256SUMS -printf '%P\0' | sort -z | xargs -0 sha256sum > SHA256SUMS) &&
    chown -R vram-governor: "$A.new" && rm -rf "$A.old" && { [ ! -d "$A" ] || mv "$A" "$A.old"; } && mv "$A.new" "$A" &&
    log "node assets updated ($(sha256sum "$A/node-agent" | cut -c1-12))" || log "node assets update FAILED; previous assets kept"
fi
if [ $healthy = 1 ]; then
  log "deployed and healthy ($(cat "$D/swapped" 2>/dev/null | xargs))"
  exit 0
fi
log "unhealthy after deploy; rolling back binaries"
[ -x "$D/rollback.sh" ] && "$D/rollback.sh" >> "$D/deploy.log" 2>&1
for b in $(cat "$D/swapped" 2>/dev/null); do
  [ -f "$b.before-$stamp" ] && install -m 755 -o root -g root "$b.before-$stamp" "$b"
done
systemctl daemon-reload
systemctl restart vram-governor-controller
systemctl is-enabled --quiet vram-governor-edge 2>/dev/null && systemctl restart vram-governor-edge
sleep 10
log "rolled back: controller $(systemctl is-active vram-governor-controller)"
exit 5
