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

Install the root-owned helper at `/usr/local/libexec/vram-governor-pack-helper`
and the pack tree at `/usr/local/lib/vram-governor/packs`. The node agent must
be able to run only that helper without a password. Install this exact sudoers
rule in `/etc/sudoers.d/vram-governor-packs` and validate it with `visudo -cf`:

```sudoers
vram-governor ALL=(root) NOPASSWD: /usr/local/libexec/vram-governor-pack-helper
```

The helper accepts one JSON request on stdin. Pack installers run as root and
must be shipped with root ownership and no group or world write permission.
Build a versioned archive and matching `.sha256` manifest with
`scripts/build-pack-bundle.sh`; the agent verifies the archive before asking
the helper to stage it.
