"""Verify CUDA device UUIDs and adapt versioned vLLM NVML lookups."""

import hashlib
import importlib.metadata
import os
import re
import subprocess
import sys
import tempfile
from pathlib import Path


def uuid_compatible_source(source):
    original = "        return int(physical_device_id)"
    if "def device_id_to_physical_device_id(device_id: int) -> int:" not in source or source.count(original) != 1:
        raise ValueError("vLLM NVML helper differs from the admitted 0.8.5 recipe")
    replacement = """        # Pilot image compatibility: preserve UUID isolation and query the
        # matching NVML device rather than guessing a physical index.
        if physical_device_id.startswith("GPU-"):
            pynvml.nvmlInit()
            try:
                handle = pynvml.nvmlDeviceGetHandleByUUID(physical_device_id)
                return pynvml.nvmlDeviceGetIndex(handle)
            finally:
                pynvml.nvmlShutdown()
        return int(physical_device_id)"""
    return source.replace(original, replacement)


INTERFACE_SHA256 = "8917d575104804259196faba58b6923826bc263791b1c8d5395afe5db4cf0b47"
CUDA_SHA256 = "39e92a141e78680c52fa250bfff2601e0baa3f1f6ba68f6924b4293cbe5d0d67"
UUID_LOOKUP = """            if cls.device_control_env_var == "CUDA_VISIBLE_DEVICES" and physical_device_id.startswith("GPU-"):
                from vllm.utils import import_pynvml
                nvml = import_pynvml()
                nvml.nvmlInit()
                try:
                    handle = nvml.nvmlDeviceGetHandleByUUID(physical_device_id)
                    return nvml.nvmlDeviceGetIndex(handle)
                finally:
                    nvml.nvmlShutdown()
            return int(physical_device_id)"""
CUDA_IDENTITY = """import ctypes,uuid
driver=ctypes.CDLL("libcuda.so.1")
if driver.cuInit(0):
    raise RuntimeError("Cannot initialize the CUDA driver for the reviewed UUID check")
def device_count():
    count=ctypes.c_int()
    if driver.cuDeviceGetCount(ctypes.byref(count)):
        raise RuntimeError("CUDA device count unavailable")
    return count.value
def device_uuid(index):
    device=ctypes.c_int()
    raw=(ctypes.c_ubyte*16)()
    resolve=getattr(driver,"cuDeviceGetUuid_v2",None) or driver.cuDeviceGetUuid
    if driver.cuDeviceGet(ctypes.byref(device),index) or resolve(ctypes.byref(raw),device):
        raise RuntimeError("CUDA physical UUID unavailable")
    return "GPU-"+str(uuid.UUID(bytes=bytes(raw)))
"""
CHECK_DEVICES = """import os
from pilot_cuda_identity import device_count,device_uuid
from vllm.platforms import current_platform
expected=os.environ["CUDA_VISIBLE_DEVICES"].split(",")
if device_count()!=len(expected):
    raise RuntimeError("CUDA device count differs from the reviewed UUID list")
for index,selected in enumerate(expected):
    if device_uuid(index).lower()!=selected.lower():
        raise RuntimeError("CUDA rank differs from its reviewed UUID")
    seen=current_platform.get_device_uuid(index)
    if isinstance(seen,bytes):
        seen=seen.decode("ascii")
    if not isinstance(seen,str) or seen.lower()!=selected.lower():
        raise RuntimeError("vLLM NVML rank differs from its reviewed UUID")
"""


def package_overlay(distribution, directory):
    if distribution.version != "0.10.2":
        return None
    package = Path(distribution.locate_file("vllm"))
    platforms = package / "platforms"
    source = (platforms / "interface.py").read_bytes()
    if (hashlib.sha256(source).hexdigest() != INTERFACE_SHA256
            or hashlib.sha256((platforms / "cuda.py").read_bytes()).hexdigest() != CUDA_SHA256):
        return None
    marker = "            return int(physical_device_id)"
    original = source.decode("utf-8")
    if original.count(marker) != 1:
        raise RuntimeError("Unrecognized vLLM CUDA device mapper")
    overlay = Path(tempfile.mkdtemp(prefix="pilot-vllm-", dir=directory))
    target = overlay / "vllm" / "platforms"
    target.mkdir(parents=True)
    for parent, dest, omit in ((package, target.parent, "platforms"), (platforms, target, "interface.py")):
        for entry in parent.iterdir():
            if entry.name not in (omit, "__pycache__"):
                (dest / entry.name).symlink_to(entry, target_is_directory=entry.is_dir())
    (target / "interface.py").write_text(original.replace(marker, UUID_LOOKUP), encoding="utf-8")
    return overlay


def launch(command):
    selected = os.environ.get("CUDA_VISIBLE_DEVICES", "").split(",")
    if (not command or not 1 <= len(selected) <= 8 or len(set(selected)) != len(selected)
            or not all(re.fullmatch(r"GPU-[a-fA-F0-9]{8}(?:-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}", value) for value in selected)):
        raise RuntimeError("CUDA vLLM requires the ordered, reviewed physical GPU UUIDs")
    env = dict(os.environ)
    overlay = package_overlay(importlib.metadata.distribution("vllm"), "/tmp")
    if not overlay:
        overlay = Path(tempfile.mkdtemp(prefix="pilot-vllm-", dir="/tmp"))
    (overlay / "pilot_cuda_identity.py").write_text(CUDA_IDENTITY, encoding="utf-8")
    env["PYTHONPATH"] = os.pathsep.join(part for part in (str(overlay), env.get("PYTHONPATH")) if part)
    subprocess.run([sys.executable, "-B", "-c", CHECK_DEVICES], env=env, check=True, timeout=90)
    os.execvpe(command[0], command, env)


if __name__ == "__main__":
    launch(sys.argv[1:])
