#!/usr/bin/env bash
set -euo pipefail
BASE='@@CONTROLLER_BASE_URL@@'
CODE=${1:-}
PIN=${2:-}
[[ -n "$CODE" ]] || { echo 'join code required' >&2; exit 2; }
[[ "$PIN" =~ ^sha256//[A-Za-z0-9+/]{43}=$ ]] || { echo 'valid controller public-key pin required' >&2; exit 2; }
CODE=${CODE^^}; CODE=${CODE//-/}
[[ "$CODE" =~ ^([A-HJ-NP-Z2-9]{5}|[A-HJ-NP-Z2-9]{13})[A-F0-9]{5}$ ]] || { echo 'invalid join code format' >&2; exit 2; }
[[ $EUID -eq 0 ]] || { echo 'run this command as root' >&2; exit 1; }
command -v curl >/dev/null && command -v jq >/dev/null || { echo 'curl and jq are required' >&2; exit 1; }
[[ -r /etc/os-release ]] || { echo 'cannot identify operating system' >&2; exit 1; }
. /etc/os-release
case "${ID:-}:${VERSION_ID:-}" in ubuntu:*|debian:*) ;; *) echo 'Ubuntu or Debian is required' >&2; exit 1;; esac
if ! command -v curl >/dev/null || ! command -v jq >/dev/null || ! command -v ssh-keygen >/dev/null || ! command -v python3 >/dev/null; then
  command -v apt-get >/dev/null || { echo 'apt-get is required to install curl, jq, and OpenSSH client' >&2; exit 1; }
  apt-get update
  DEBIAN_FRONTEND=noninteractive apt-get install -y curl jq openssh-client python3
fi
wait_for_link() {
  for _ in $(seq 1 60); do
    if curl -fsS --cacert /etc/vram-governor/controller-ca.pem -H "Authorization: Bearer $TOKEN" "$BASE/api/v1/nodes/join/status" | jq -e '.connected == true' >/dev/null 2>&1; then
      printf 'linked as %s\n' "$NODE_NAME"
      return 0
    fi
    sleep 2
  done
  echo 'node agent did not register with the controller within 120 seconds' >&2
  return 1
}
install -d -m 0755 /etc/vram-governor /var/lib/vram-governor /usr/local/bin /usr/local/libexec /etc/systemd/system
if ! getent group vram-governor >/dev/null; then groupadd --system vram-governor; fi
if ! id -u vram-governor >/dev/null 2>&1; then useradd --system --home-dir /var/lib/vram-governor --shell /usr/sbin/nologin --gid vram-governor vram-governor; fi
if [[ -x /usr/local/bin/vram-governor-node-agent && -s /etc/vram-governor/node-agent.yaml && -s /etc/vram-governor/node-agent.env ]]; then
  existing=$(sed -n 's/^node_name: *"\(.*\)"/\1/p' /etc/vram-governor/node-agent.yaml | head -n1)
  if [[ -n "$existing" ]] && systemctl is-enabled --quiet vram-governor-node-agent.service 2>/dev/null; then
    NODE_NAME=$existing
    TOKEN=$(sed -n 's/^VRAM_NODE_TOKEN=//p' /etc/vram-governor/node-agent.env)
    systemctl enable --now vram-governor-node-agent.service vram-governor-pack-helper.socket vram-governor-runtime-tunnel.service >/dev/null
    wait_for_link
    exit 0
  fi
fi
command -v ssh-keygen >/dev/null || { echo 'openssh-client is required' >&2; exit 1; }
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
CERT="$TMP/controller.crt"
# -k skips CA-chain validation for self-signed controller certificates. The
# pinned public key still must match before curl accepts any response bytes.
curl -fsSk --pinnedpubkey "$PIN" "$BASE/api/v1/nodes/join/cert" -o "$CERT"
ACTUAL=$(sha256sum "$CERT" | cut -c1-5 | tr '[:lower:]' '[:upper:]')
EXPECTED=${CODE: -5}
[[ "$ACTUAL" == "$EXPECTED" ]] || { echo 'controller certificate does not match join code' >&2; exit 1; }
NODE=$(hostname -s)
KEY=/etc/vram-governor/runtime-tunnel-ed25519
if [[ ! -s "$KEY" ]]; then ssh-keygen -q -t ed25519 -N '' -C vram-node-join -f "$KEY"; fi
chmod 0600 "$KEY"; chmod 0644 "$KEY.pub"
GPU_SUMMARY=none
if command -v nvidia-smi >/dev/null && nvidia-smi -L >/dev/null 2>&1; then
  GPU_SUMMARY=$(nvidia-smi --query-gpu=name --format=csv,noheader | paste -sd ', ' -)
elif compgen -G '/sys/class/drm/card*/device/mem_info_vram_total' >/dev/null; then
  GPU_SUMMARY=$(for f in /sys/class/drm/card*/device/mem_info_vram_total; do awk -v f="$f" '{printf "%s%s MiB", (f==""?"":" "), int($1/1048576)}' "$f"; done)
fi
jq -n --arg code "$CODE" --arg node_name "$NODE" --arg gpu_summary "$GPU_SUMMARY" --rawfile public_key "$KEY.pub" '{code:$code,node_name:$node_name,hardware:{gpu_summary:$gpu_summary},runtime_tunnel_public_key:($public_key|rtrimstr("\n"))}' > "$TMP/request.json"
curl --fail --silent --show-error --cacert "$CERT" -H 'Content-Type: application/json' --data-binary "@$TMP/request.json" "$BASE/api/v1/nodes/join" -o "$TMP/join.json"
NODE_ID=$(jq -er '.node_id' "$TMP/join.json")
NODE_NAME=$(jq -er '.node_name' "$TMP/join.json")
TOKEN=$(jq -er '.node_token' "$TMP/join.json")
COMMAND_SECRET=$(jq -er '.node_command_secret' "$TMP/join.json")
WS_URL=$(jq -er '.controller_url' "$TMP/join.json")
PORT_START=$(jq -er '.runtime_tunnel.port_range_start' "$TMP/join.json")
PORT_END=$(jq -er '.runtime_tunnel.port_range_end' "$TMP/join.json")
SSH_USER=$(jq -er '.runtime_tunnel.ssh_user' "$TMP/join.json")
SSH_PORT=$(jq -er '.runtime_tunnel.ssh_port' "$TMP/join.json")
SSH_HOST_KEY=$(jq -er '.runtime_tunnel.ssh_host_key' "$TMP/join.json")
SSH_HOST=$(jq -er '.runtime_tunnel.ssh_host' "$TMP/join.json")
ASSET="$BASE/api/v1/nodes/join/assets"
curl --fail --silent --show-error --cacert "$CERT" -H "Authorization: Bearer $TOKEN" "$ASSET/SHA256SUMS" -o "$TMP/SHA256SUMS"
while IFS= read -r entry; do
  file=${entry#*  }
  [[ "$file" != /* && "$file" != *..* ]] || { echo 'unsafe asset path in manifest' >&2; exit 1; }
  mkdir -p "$TMP/$(dirname "$file")"
  curl --fail --silent --show-error --cacert "$CERT" -H "Authorization: Bearer $TOKEN" "$ASSET/$file" -o "$TMP/$file"
done < "$TMP/SHA256SUMS"
(cd "$TMP" && sha256sum -c SHA256SUMS)
install -m 0755 "$TMP/node-agent" /usr/local/bin/vram-governor-node-agent
install -m 0644 "$TMP/vram-governor-node-agent.service" /etc/systemd/system/
install -m 0755 "$TMP/vram-governor-pack-helper" /usr/local/libexec/vram-governor-pack-helper
install -m 0644 "$TMP/vram-governor-pack-helper.socket" "$TMP/vram-governor-pack-helper@.service" /etc/systemd/system/
KNOWN_HOST=$SSH_HOST
if ((SSH_PORT != 22)); then KNOWN_HOST="[$SSH_HOST]:$SSH_PORT"; fi
printf '%s %s %s\n' "$KNOWN_HOST" "$(awk '{print $1}' <<< "$SSH_HOST_KEY")" "$(awk '{print $2}' <<< "$SSH_HOST_KEY")" > /etc/vram-governor/lb-known-hosts
chown root:vram-governor /etc/vram-governor/lb-known-hosts; chmod 0640 /etc/vram-governor/lb-known-hosts
chown vram-governor:vram-governor "$KEY"; chmod 0600 "$KEY"
cat > /etc/systemd/system/vram-governor-runtime-tunnel.service <<UNIT
[Unit]
Description=VRAM Governor runtime tunnel
After=network-online.target
Wants=network-online.target
[Service]
Type=simple
User=vram-governor
Group=vram-governor
ExecStart=/usr/bin/ssh -NT -i /etc/vram-governor/runtime-tunnel-ed25519 -p $SSH_PORT -o BatchMode=yes -o ExitOnForwardFailure=yes -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes -o UserKnownHostsFile=/etc/vram-governor/lb-known-hosts -o ServerAliveInterval=15 -o ServerAliveCountMax=3 $SSH_USER@$SSH_HOST
Restart=always
RestartSec=3
NoNewPrivileges=true
PrivateTmp=true
ProtectHome=true
ProtectSystem=strict
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectKernelLogs=true
ProtectControlGroups=true
RestrictSUIDSGID=true
LockPersonality=true
CapabilityBoundingSet=
[Install]
WantedBy=multi-user.target
UNIT
chown vram-governor:vram-governor /var/lib/vram-governor
chmod 0750 /var/lib/vram-governor
printf 'controller_url: %s\ncontroller_ca_file: /etc/vram-governor/controller-ca.pem\ntoken_env: VRAM_NODE_TOKEN\ncommand_signing_secret_env: VRAM_NODE_COMMAND_SECRET\nnode_id: %s\nnode_name: %s\nruntime_tunnel:\n  unit: /etc/systemd/system/vram-governor-runtime-tunnel.service\n  port_range_start: %s\n  port_range_end: %s\n' "$WS_URL" "$NODE_ID" "$NODE_NAME" "$PORT_START" "$PORT_END" > /etc/vram-governor/node-agent.yaml
install -o root -g root -m 0644 "$CERT" /etc/vram-governor/controller-ca.pem
printf 'VRAM_NODE_TOKEN=%s\nVRAM_NODE_COMMAND_SECRET=%s\n' "$TOKEN" "$COMMAND_SECRET" > /etc/vram-governor/node-agent.env
chown root:vram-governor /etc/vram-governor/node-agent.env
chmod 0640 /etc/vram-governor/node-agent.env
unset TOKEN COMMAND_SECRET
systemctl daemon-reload
systemctl enable --now vram-governor-pack-helper.socket vram-governor-runtime-tunnel.service vram-governor-node-agent.service
printf 'GPU summary: %s\n' "$GPU_SUMMARY"
wait_for_link
