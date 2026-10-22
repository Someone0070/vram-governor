#!/usr/bin/env python3
# Host-side GPU PID map for LXC containers: nvidia-smi inside a container reports
# host PIDs; this writes host_pid -> container ns_pid for each container's GPU
# processes into that container's rootfs (read by the node agent).
import json, os, subprocess, sys, time

CONTAINERS = {"200": "/NVMEs/subvol-200-disk-0/var/lib/host-meminfo/gpu-pids.json"}
INTERVAL = float(os.environ.get("GPU_PIDS_INTERVAL", "2"))

def container_of(pid):
    try:
        with open(f"/proc/{pid}/cgroup") as f:
            for line in f:
                path = line.strip().split(":", 2)[-1]
                parts = path.split("/")
                if len(parts) > 2 and parts[1] == "lxc":
                    return parts[2]
    except OSError:
        pass
    return None

def ns_pid(pid):
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("NSpid:"):
                    return int(line.split()[-1])
    except (OSError, ValueError):
        pass
    return None

while True:
    try:
        out = subprocess.run(["nvidia-smi", "--query-compute-apps=pid", "--format=csv,noheader"],
                             capture_output=True, text=True, timeout=10).stdout
        pids = {int(x) for x in out.split() if x.strip().isdigit()}
        rows = {cid: [] for cid in CONTAINERS}
        for pid in sorted(pids):
            cid = container_of(pid)
            if cid in rows:
                ns = ns_pid(pid)
                if ns:
                    rows[cid].append({"host_pid": pid, "ns_pid": ns})
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        for cid, path in CONTAINERS.items():
            tmp = path + ".tmp"
            with open(tmp, "w") as f:
                json.dump({"updated": now, "pids": rows[cid]}, f)
            os.chmod(tmp, 0o644)
            os.replace(tmp, path)
    except Exception as e:
        print("gpu pid export:", e, file=sys.stderr, flush=True)
    time.sleep(INTERVAL)
