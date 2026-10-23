# Runtime packs

Pack installers are invoked only by the node agent's fixed privileged helper.
The helper is installed by the node-agent package and accepts a strict pack
allowlist. The agent itself runs unprivileged. Pack state and command progress
are durable in the controller's signed node-command ledger.

The speech pack definition lists no model identifiers: the controller sends
the requested model set after synchronizing missing model files with the
existing `disk_sync` protocol. The host-specific installer must derive device
maps from the agent's accelerator inventory; it must not contain node names,
addresses, or model names.

## Node prerequisites

The node agent runs hardened (NoNewPrivileges, no capabilities, PrivateTmp),
so it cannot and does not escalate. Privileged work is done by a root-owned
helper that systemd starts once per connection on a Unix socket only the
agent's group can open:

- `/usr/local/libexec/vram-governor-pack-helper` (root, 0755)
- `systemd/vram-governor-pack-helper.socket` and
  `systemd/vram-governor-pack-helper@.service` from this directory, installed
  in `/etc/systemd/system`; then `systemctl enable --now
  vram-governor-pack-helper.socket`. The socket is
  `/run/vram-governor/pack-helper.sock`, root:vram-governor 0660.

No sudo rule is needed. Bundles are staged under the agent's state directory
(`/var/lib/vram-governor/pack-staging`), which the root helper can read.

The helper reads one JSON request from the socket (until EOF) and writes log lines and one final JSON result line back. Pack installers run as root and
must be shipped with root ownership and no group or world write permission.
Build a versioned archive and matching `.sha256` manifest with
`scripts/build-pack-bundle.sh`; the agent verifies the archive before asking
the helper to stage it.
