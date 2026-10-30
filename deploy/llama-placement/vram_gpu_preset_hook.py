"""Low-overhead import hook that records successful pynvml tuning calls.

The 2026-10-29 reboot lost settings made outside the governor. This hook observes
setters only after pynvml is imported and never changes their result or errors.
"""
import importlib.abc
import importlib.machinery
import json
import os
import sys
from datetime import datetime, timezone


EVENTS = os.environ.get("VG_GPU_PRESET_EVENTS", "/var/lib/vram-governor/gpu-preset-events.jsonl")
_INSTALLED = False


def _event(uuid, field, value, source):
    try:
        if isinstance(uuid, bytes):
            uuid = uuid.decode()
        os.makedirs(os.path.dirname(EVENTS) or ".", exist_ok=True)
        row = {"utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
               "uuid": uuid, "field": field, "value": value, "source": source}
        with open(EVENTS, "a", encoding="utf-8") as stream:
            stream.write(json.dumps(row, separators=(",", ":")) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
    except Exception:
        pass


def _record(module, function, args, kwargs):
    try:
        if os.environ.get("VG_GPU_PRESETS_INTERNAL"):
            return
        if os.path.basename(sys.argv[0]).startswith("vram-gpu-presets"):
            return
        # NVML's public setters all take the device handle first.
        handle = args[0] if args else kwargs.get("device")
        uuid = module.nvmlDeviceGetUUID(handle)
        if isinstance(uuid, bytes):
            uuid = uuid.decode()
        def arg(index, *names):
            if len(args) > index:
                return args[index]
            for name in names:
                if name in kwargs:
                    return kwargs[name]
            return None
        alias = function in ("nvmlDeviceSetFanSpeed", "nvmlDeviceSetDefaultFanSpeed")
        if function == "nvmlDeviceSetPowerManagementLimit":
            field, value = "power_limit_w", float(arg(1, "limit")) / 1000.0
        elif function == "nvmlDeviceSetGpcClkVfOffset":
            field, value = "core_offset_mhz", arg(1, "offset")
        elif function == "nvmlDeviceSetMemClkVfOffset":
            field, value = "mem_offset_mhz", arg(1, "offset")
        elif function == "nvmlDeviceSetGpuLockedClocks":
            field, value = "graphics_lock_mhz", [arg(1, "minClock"), arg(2, "maxClock")]
        elif function == "nvmlDeviceResetGpuLockedClocks":
            field, value = "graphics_lock_mhz", None
        elif function == "nvmlDeviceSetMemoryLockedClocks":
            field, value = "memory_lock_mhz", [arg(1, "minClock"), arg(2, "maxClock")]
        elif function == "nvmlDeviceResetMemoryLockedClocks":
            field, value = "memory_lock_mhz", None
        elif function in ("nvmlDeviceSetFanSpeed_v2", "nvmlDeviceSetFanSpeed"):
            fan = 0 if alias else arg(1, "fan")
            speed = arg(1, "speed") if alias else arg(2, "speed")
            field, value = "fans.%s" % fan, speed
        elif function in ("nvmlDeviceSetDefaultFanSpeed_v2", "nvmlDeviceSetDefaultFanSpeed"):
            fan = 0 if alias else arg(1, "fan")
            field, value = "fans.%s" % fan, None
        else:
            return
        _event(uuid, field, value, os.path.basename(sys.argv[0]))
    except Exception:
        pass


def wrap_setters(module):
    """Idempotently wrap available NVML setters, including legacy aliases."""
    if getattr(module, "_vram_gpu_presets_wrapped", False):
        return module
    names = (
        "nvmlDeviceSetPowerManagementLimit", "nvmlDeviceSetGpcClkVfOffset",
        "nvmlDeviceSetMemClkVfOffset", "nvmlDeviceSetGpuLockedClocks",
        "nvmlDeviceResetGpuLockedClocks", "nvmlDeviceSetMemoryLockedClocks",
        "nvmlDeviceResetMemoryLockedClocks", "nvmlDeviceSetFanSpeed_v2",
        "nvmlDeviceSetDefaultFanSpeed_v2", "nvmlDeviceSetFanSpeed",
        "nvmlDeviceSetDefaultFanSpeed",
    )
    for name in names:
        real = getattr(module, name, None)
        if not callable(real):
            continue
        def make_wrapper(function, original):
            def wrapped(*args, **kwargs):
                result = original(*args, **kwargs)
                _record(module, function, args, kwargs)
                return result
            wrapped.__name__ = getattr(original, "__name__", function)
            wrapped.__doc__ = getattr(original, "__doc__", None)
            wrapped.__wrapped__ = original
            return wrapped
        setattr(module, name, make_wrapper(name, real))
    module._vram_gpu_presets_wrapped = True
    return module


class _Loader:
    def __init__(self, loader):
        self.loader = loader

    def create_module(self, spec):
        method = getattr(self.loader, "create_module", None)
        return method(spec) if method else None

    def exec_module(self, module):
        self.loader.exec_module(module)
        wrap_setters(module)


class _Finder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname != "pynvml":
            return None
        spec = importlib.machinery.PathFinder.find_spec(fullname, path)
        if spec and spec.loader:
            spec.loader = _Loader(spec.loader)
        return spec


def install():
    global _INSTALLED
    if not _INSTALLED:
        sys.meta_path.insert(0, _Finder())
        module = sys.modules.get("pynvml")
        if module is not None:
            wrap_setters(module)
        _INSTALLED = True


install()
