#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
VERSION=${1:-$(git -C "$ROOT" describe --tags --always --dirty)}
OUT=${2:-"$ROOT/dist/node-assets/$VERSION"}
mkdir -p "$OUT"
(cd "$ROOT" && GOOS=linux GOARCH=${GOARCH:-amd64} CGO_ENABLED=0 go build -o "$OUT/node-agent" ./cmd/node-agent)
install -m 0755 "$ROOT/deploy/packs/vram-governor-pack-helper" "$OUT/vram-governor-pack-helper"
install -m 0644 "$ROOT/deploy/vram-governor-node-agent.service" "$OUT/vram-governor-node-agent.service"
install -m 0644 "$ROOT/deploy/packs/systemd/vram-governor-pack-helper.socket" "$OUT/vram-governor-pack-helper.socket"
install -m 0644 "$ROOT/deploy/packs/systemd/vram-governor-pack-helper@.service" "$OUT/vram-governor-pack-helper@.service"
install -m 0644 "$ROOT/scripts/node-join.sh" "$OUT/node-join.sh"
(cd "$OUT" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS)
if [[ $# -lt 2 ]]; then
  ln -sfn "$VERSION" "$ROOT/dist/node-assets/current"
fi
echo "Built verified node join assets: $OUT"
