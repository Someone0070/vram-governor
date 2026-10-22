#!/bin/bash
# Idle-gated node agent swap on the 780m; rolls back if the agent does not stay up.
set -u
L=/root/agent-swap.log
log() { echo "$(date -u +%FT%TZ) $*" >> $L; }
busy() { curl -s -m3 127.0.0.1:8095/slots | grep -q '"is_processing":true'; }
n=0
while [ $n -lt 2 ]; do if busy; then n=0; else n=$((n+1)); fi; sleep 30; done
b=/usr/local/bin/vram-governor-node-agent
cmp -s /root/vgna.new $b && { log "already current"; exit 0; }
cp -p $b $b.before-$(date -u +%Y%m%d%H%M%S)
install -m 755 /root/vgna.new $b
systemctl restart vram-governor-node-agent
sleep 30
if systemctl is-active -q vram-governor-node-agent && journalctl -u vram-governor-node-agent --since -30s | grep -q "connected to controller"; then
  log "node agent deployed and connected"
else
  log "agent unhealthy; rolling back"
  cp -p $(ls -t $b.before-* | head -1) $b
  systemctl restart vram-governor-node-agent
fi
