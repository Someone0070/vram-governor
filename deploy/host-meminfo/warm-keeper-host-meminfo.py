#!/usr/bin/env python3
"""Publish host memory to a directory bind-mounted into warm-keeper containers."""
import argparse
import datetime
import json
import os
from pathlib import Path
import tempfile
import time


def snapshot(proc=Path("/proc")):
    mem = {}
    for line in (proc / "meminfo").read_text(encoding="ascii").splitlines():
        key, value = line.split(":", 1)
        if key in ("MemTotal", "MemAvailable"):
            mem[key] = int(value.split()[0]) * 1024
    arc = {}
    try:
        for line in (proc / "spl/kstat/zfs/arcstats").read_text(encoding="ascii").splitlines():
            fields = line.split()
            if len(fields) == 3 and fields[0] in ("size", "c_min"):
                arc[fields[0]] = int(fields[2])
        if "size" not in arc or "c_min" not in arc:
            raise ValueError("incomplete ARC statistics")
    except FileNotFoundError:
        pass
    return {
        "updated": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "mem_total_bytes": mem["MemTotal"],
        "mem_available_bytes": mem["MemAvailable"],
        "arc_size_bytes": arc.get("size", 0),
        "arc_c_min_bytes": arc.get("c_min", 0),
    }


def publish(output, sample):
    # Rename within the exported DIRECTORY: bind-mounting the file itself would
    # leave the container reading the old inode forever.
    fd, name = tempfile.mkstemp(prefix=".meminfo-", dir=output.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(sample, stream)
            stream.write("\n")
            stream.flush()
            os.chmod(name, 0o644)
            os.fsync(stream.fileno())
        os.replace(name, output)
    finally:
        if os.path.exists(name):
            os.unlink(name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("/run/host-meminfo/meminfo.json"))
    args = parser.parse_args()
    args.output.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
    while True:
        start = time.monotonic()
        # On read/write errors exit; systemd restarts us. Old data then ages out
        # in the keeper rather than being re-stamped with a new timestamp.
        publish(args.output, snapshot())
        time.sleep(max(0, 2 - (time.monotonic() - start)))


if __name__ == "__main__":
    main()
