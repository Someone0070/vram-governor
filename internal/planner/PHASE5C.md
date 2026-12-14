# Phase 5c: node-local model disk tier

The disk planner uses telemetry, capability load tiers, and queue predictions. It contains no fleet names, NAS addresses, GPU counts, or model allowlists. A copy requires a strict makespan gain over the best plan without fetching, and an improved completion prediction for that model. Transfer time is charged before load time. Copies on one node serialize and running work can remain on the original placement.

Controller configuration:

```yaml
workloads:
  planner:
    mode: shadow
    disk_mode: shadow # off | shadow | live; omitted means shadow
```

The admin planner POST accepts disk_mode independently. It is persisted in the existing planner_runtime JSON body; no migration is needed. The overall planner's off mode also stops disk work. Shadow computes proposals and sends an empty desired copy list. Live disk mode authorizes copying; existing planner live-model and instance controls still govern runtime starts.

Node configuration (example paths, not defaults):

```yaml
model_directories:
  - /srv/models-local
model_sources:
  - /mnt/nas-models
  # Alternatively:
  # - path: smb://storage/models
  #   credentials_file: /etc/vram-governor/models.credentials
disk_reserve_bytes: 10737418240
model_files:
  public-model-alias: weights.gguf
disk_pinned_models: []
```

Managed directories must already exist and be disjoint from source paths. Only explicit model_directories are writable model storage. Runtime/warm roots and explicit server model paths are inventoried without becoming managed storage. No checkpoint, probe, or scratch path is inferred as model storage. Aliases come from model_files, then server model_paths, then the GGUF filename stem. Source objects accept path and credentials_file. Credentials belong only in that file, never in a URL. Linux uses a read-only CIFS mount (mount.cifs must be installed); Windows uses a temporary deviceless WNetAddConnection2W connection. Credentials never enter command arguments, logs, or telemetry.

The optional disk_inventory WebSocket message is refreshed in the background. It reports source reachability, file size/mtime/first-and-last-MiB SHA256, free space, transfer throughput, progress, and gateway availability. The seed is a timed read of at most 4 MiB; completed copies update throughput. Capability load_time_by_tier measurements supply disk and RAM load costs.

Transfers use a signed disk_sync desired-state lease. A changed plan cancels superseded work; loss of renewal stops copies after at most 30 seconds. Placing .fluid-disk-abort in a managed directory requests a node-local stop until removed. Partial bytes and the private .fluid-disk.json journal survive restart. Resume compares the entire existing prefix with the source, checks remaining space, verifies final identity, and atomically renames a same-directory partial file. Partial symlinks and hardlinks are rejected. A changed source or destination with a different identity fails closed.

Evictions occur only when a faster copy needs space, oldest cold file first. Queued demand and files with at least one predicted arrival within the measured horizon are protected. Arrival rate and horizon come from the RAM demand model's bounded history. Nodes repeat the managed-path, loaded/warm-pin, configured pin, identity, and last-advertised-copy checks immediately before deletion under the lifecycle mutex. NAS masters are read-only and never eviction candidates.

Once telemetry confirms a copy, Phase 2 instance resolution can find it in the managed directories. Before completion, the normal planner executor does not displace serving instances. Nodes without a gateway can receive beneficial copies, with their predicted placement marked unavailable for live instance control.

GET /v1/admin/disk requires admin authorization. It shows each node's inventory, stale status, copy progress, proposed fetches/evictions with reasons, and missing gateway status. Reports older than 30 seconds are excluded from disk planning.

See PHASE5C_VALIDATION.md for validation and exact baseline failure names. The full suite cannot pass under this restricted Windows environment; the same failures are demonstrated on an unmodified HEAD archive.
