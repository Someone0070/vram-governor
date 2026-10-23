#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
VERSION=${1:-$(git -C "$ROOT" describe --tags --always --dirty)}
OUT=${2:-"$ROOT/dist"}
SERVER="$ROOT/deploy/speech-server"
mkdir -p "$OUT"
[[ -d "$SERVER" ]] || { echo "missing deploy/speech-server" >&2; exit 1; }
[[ "$VERSION" =~ ^[A-Za-z0-9._+-]+$ ]] || { echo "invalid bundle version" >&2; exit 1; }
STAGE=$(mktemp -d)
trap 'rm -rf "$STAGE"' EXIT
mkdir -p "$STAGE/packs"
cp -a "$ROOT/deploy/packs/." "$STAGE/packs/"
mkdir -p "$STAGE/packs/speech/server"
cp -a "$SERVER/." "$STAGE/packs/speech/server/"
ARCHIVE="$OUT/vram-governor-packs-$VERSION.tar.gz"
tar -C "$STAGE" -czf "$ARCHIVE" packs
(cd "$OUT" && sha256sum "$(basename "$ARCHIVE")" > "$(basename "$ARCHIVE").sha256")
echo "built $ARCHIVE"
