# Host memory guard for vram-warm-keeper

Run this exporter on the **Proxmox host**, outside LXC/lxcfs. Python 3 and
systemd are the only requirements. It reads host /proc/meminfo and, when
present, /proc/spl/kstat/zfs/arcstats every two seconds. Sizes are bytes;
updated is a UTC RFC3339 timestamp. Missing ZFS statistics produce zero ARC
terms; malformed/unreadable statistics stop the exporter and systemd retries.
Each update uses a same-directory temporary file, fsync, and atomic rename.

## Install on the host

From the repository root on the Proxmox host, as root:

```sh
install -d -m 0755 /usr/local/libexec
install -m 0755 deploy/host-meminfo/warm-keeper-host-meminfo.py /usr/local/libexec/warm-keeper-host-meminfo.py
install -m 0644 deploy/host-meminfo/warm-keeper-host-meminfo.service /etc/systemd/system/warm-keeper-host-meminfo.service
systemctl daemon-reload
systemctl enable --now warm-keeper-host-meminfo.service
cat /run/host-meminfo/meminfo.json
```

The unit starts before pve-guests.service at boot. RuntimeDirectoryPreserve=yes
keeps the directory inode stable during exporter restarts. Do not delete or
replace /run/host-meminfo while a container has it mounted.

## Mount into CT200

Mount the **directory**, not meminfo.json: atomic rename replaces the file inode.
First inspect the existing mount slots:

```sh
pct config 200
```

With mp9 unused, configure the read-only mount on the host:

```sh
pct set 200 -mp9 /run/host-meminfo,mp=/run/host-meminfo,ro=1
```

This writes the following exact line to /etc/pve/lxc/200.conf:

```ini
mp9: /run/host-meminfo,mp=/run/host-meminfo,ro=1
```

For plain LXC, the equivalent configuration line is:

```ini
lxc.mount.entry = /run/host-meminfo run/host-meminfo none bind,ro,create=dir 0 0
```

For a raw LXC entry in Proxmox's 200.conf, use the colon syntax instead:

```ini
lxc.mount.entry: /run/host-meminfo run/host-meminfo none bind,ro,create=dir 0 0
```

Use one mount method. If mp9 is occupied, choose an unused slot. Apply the
mount by restarting CT200 during an appropriate maintenance window:

```sh
pct shutdown 200
pct start 200
pct exec 200 -- cat /run/host-meminfo/meminfo.json
```

## Keeper installation and configuration

Build the updated binary for the container's Linux architecture (amd64 here):

```sh
GOOS=linux GOARCH=amd64 go build -o /tmp/vram-warm-keeper ./cmd/vram-warm-keeper/
pct push 200 /tmp/vram-warm-keeper /usr/local/bin/vram-warm-keeper --perms 0755
pct exec 200 -- systemctl restart vram-warm-keeper.service
pct exec 200 -- cat /run/vram-warm-keeper/status.json
```

The default input is /run/host-meminfo/meminfo.json. Optional keeper settings:

- -host-meminfo or WARM_KEEPER_HOST_MEMINFO: exporter JSON path.
- -host-reserve or WARM_KEEPER_HOST_RESERVE: positive fallback reserve,
  default 32GiB. Flags override environment values.
- Existing -min-available and -pin-headroom retain their container meanings.

The keeper reads these two new environment variables directly, so the existing
unit's EnvironmentFile also supports them. For a systemd drop-in inside CT200:

```ini
# /etc/systemd/system/vram-warm-keeper.service.d/host-memory.conf
[Service]
Environment=WARM_KEEPER_HOST_MEMINFO=/run/host-meminfo/meminfo.json
Environment=WARM_KEEPER_HOST_RESERVE=32GiB
```

After changing a drop-in, run systemctl daemon-reload and restart the keeper.
Retain the operational WARM_KEEPER_MIN_AVAILABLE=48GiB drop-in during rollout;
host accounting works in addition to that guard.

## Budget and release behavior

The container budget retains its existing measured formula. The host budget is:

```text
host_floor = max(8 GiB, ceil(0.06 * host MemTotal))
arc_reclaimable = max(0, ARC size - c_min)
host_budget = max(0,
    host MemAvailable + arc_reclaimable
    + currently pinned bytes - host_floor - parked KV)
effective_budget = min(container_budget, host_budget)
```

ARC above c_min is added to available memory. Pinned bytes are added back
because those mlocked pages are already counted as used on the host.

Both the file mtime and updated timestamp must be at most 10 seconds old.
Invalid, missing, unreadable, or stale data uses
max(0, container_budget - host_reserve), with one warning per keeper process.
The status fallback reason remains visible on every affected tick.

A shrinking host ceiling releases lowest-value pins using the existing shared
file release path, until the target is met in the same tick. Existing Always
pins are protected unless fresh host MemAvailable is below the host floor.
Below that floor, the keeper also targets enough release to cover the raw
availability deficit, even if ARC could cover it. Always pins are released last.
A new Always pin must fit the host ceiling. Container-only pressure retains the
existing Always protection. Source freshness and the host ceiling are checked
again before pinning and during chunked mlock.

Status JSON and /v1/admin/ram and /v1/admin/fleet expose
budget_parts.container_budget_bytes and budget_parts.host, including freshness,
path, sample timestamp, total, available, sampled pinned bytes, ARC size/minimum,
reclaimable ARC, host floor, parked KV, host budget, and fallback reserve/reason.
The sampled pinned count can be higher than the live pinned_bytes after a
same-tick release.

## Verification

```sh
python3 -B deploy/host-meminfo/test_exporter.py
gofmt -l internal/warmkeeper/*.go cmd/vram-warm-keeper/*.go internal/nodeagent/*.go internal/wsproto/*.go internal/api/ram*.go
go vet ./internal/... ./cmd/...
GOOS=linux go vet ./internal/warmkeeper/ ./cmd/vram-warm-keeper/
go test ./internal/... ./cmd/... -count=1
```
