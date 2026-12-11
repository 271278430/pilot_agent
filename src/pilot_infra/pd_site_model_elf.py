import argparse
import hashlib
import json
import os
import re
import stat
import struct
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path

from .pd_site_runtime import runtime_watch, validate_watch

LIBRARY = b"engine.cpython-310-x86_64-linux-gnu.so"
MAX_ELF = 256 * 1024**2


def _mapping(proc):
    with (proc / "maps").open("rb") as stream:
        data = stream.read(4 * 1024**2 + 1)
    if not 0 < len(data) <= 4 * 1024**2:
        raise ValueError("Incomplete process maps")
    executable, identities = [], set()
    for line in data.splitlines():
        fields = line.split(None, 5)
        if len(fields) != 6 or fields[5].removesuffix(b" (deleted)").rsplit(b"/", 1)[-1] != LIBRARY:
            continue
        address, access, offset, device, inode, path = fields
        if (not path.startswith(b"/") or not path.endswith(b"/mooncake/" + LIBRARY)
                or not re.fullmatch(rb"[0-9a-f]+-[0-9a-f]+", address) or not re.fullmatch(rb"[0-9a-f]+", offset)
                or not re.fullmatch(rb"[0-9a-f]+:[0-9a-f]+", device) or not inode.isdigit() or int(inode) == 0
                or not re.fullmatch(rb"[r-][w-][x-][ps]", access) or b"wx" in access):
            raise ValueError("Ambiguous loaded Mooncake library")
        major, minor = (int(n, 16) for n in device.split(b":"))
        identities.add((path, major, minor, int(inode)))
        if b"x" in access:
            executable.append((address.decode("ascii"), int(offset, 16)))
    if not executable or len(identities) != 1:
        raise ValueError("No unique executable Mooncake mapping")
    return sorted(executable), identities.pop()


def _stamp(info):
    return info.st_dev, info.st_ino, info.st_size, info.st_ctime_ns, info.st_mtime_ns


def _code_segments(stream, size):
    header = stream.read(64)
    if len(header) != 64 or header[:7] != b"\x7fELF\x02\x01\x01" or header[16:20] != b"\x03\x00\x3e\x00":
        raise ValueError("Mapped library is not the expected Linux ELF")
    table = int.from_bytes(header[32:40], "little")
    width, count = struct.unpack_from("<HH", header, 54)
    if not 1 <= count <= 256 or width != 56 or not 64 <= table <= size - width * count:
        raise ValueError("Invalid ELF program headers")
    stream.seek(table)
    code = []
    headers = stream.read(width * count)
    if len(headers) != width * count:
        raise ValueError("Truncated ELF program headers")
    for entry in struct.iter_unpack("<IIQQQQQQ", headers):
        kind, flags, offset, address, _, length, memory, _ = entry
        if kind == 1 and flags & 1:
            if flags & 2 or not 0 < length <= memory or offset + length > size:
                raise ValueError("Invalid ELF executable segment")
            code.append((offset, address, length))
    if not code:
        raise ValueError("No ELF executable segments")
    return code


def _verify_code(mappings, segments):
    bases, loaded = set(), set()
    for vma, offset in mappings:
        start, end = (int(n, 16) for n in vma.split("-"))
        matches = [s for s in segments if offset <= s[0] and s[0] + s[2] <= offset + end - start]
        if not matches:
            raise ValueError("Executable mapping does not cover original ELF code")
        for position, address, length in matches:
            bases.add(start + position - offset - address)
            loaded.add((position, address, length))
    if len(bases) != 1 or loaded != set(segments):
        raise ValueError("Incomplete or ambiguous loaded ELF code")


@contextmanager
def _mapped_file(proc, address, identity):
    with ExitStack() as handles:
        try:
            fd = os.open(proc / "map_files" / address, os.O_PATH)
        except PermissionError:
            parts = identity[0].split(b"/")[1:]
            if not 2 <= len(parts) <= 64 or any(name in (b"", b".", b"..") for name in parts):
                raise ValueError("Untrusted mapped file path") from None
            flags = os.O_PATH | os.O_DIRECTORY
            directory = os.open(proc / "root", flags)
            handles.callback(os.close, directory)
            for name in parts[:-1]:
                directory = os.open(name, flags | os.O_NOFOLLOW, dir_fd=directory)
                handles.callback(os.close, directory)
            fd = os.open(parts[-1], os.O_PATH | os.O_NOFOLLOW, dir_fd=directory)
        handles.callback(os.close, fd)
        node = os.fstat(fd)
        if (not stat.S_ISREG(node.st_mode) or (os.major(node.st_dev), os.minor(node.st_dev), node.st_ino) != identity[1:]):
            raise ValueError("Mapped handle does not refer to the original regular inode")
        with Path(f"/proc/self/fd/{fd}").open("rb") as stream:
            if not os.path.samestat(node, os.fstat(stream.fileno())):
                raise ValueError("Readable handle differs from the pinned mapping")
            yield stream


def _loaded_digest(proc, cache, deadline):
    addresses, identity = _mapping(proc)
    with _mapped_file(proc, addresses[0][0], identity) as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or not 64 <= info.st_size <= MAX_ELF
                or (os.major(info.st_dev), os.minor(info.st_dev), info.st_ino) != identity[1:]):
            raise ValueError("Mapped file differs from the executable VMA")
        stamp = _stamp(info)
        if stamp not in cache:
            if sum(key[2] for key in cache) + info.st_size > MAX_ELF:
                raise ValueError("Mapped libraries exceed the per-observation limit")
            segments = _code_segments(stream, info.st_size)
            stream.seek(0)
            checksum = hashlib.sha256()
            remaining = info.st_size
            while remaining:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Process mapping inspection expired")
                block = stream.read(min(remaining, 1024**2))
                if not block:
                    raise ValueError("Truncated mapped ELF")
                checksum.update(block)
                remaining -= len(block)
            if stream.read(1):
                raise ValueError("Mapped ELF grew during inspection")
            cache[stamp] = checksum.hexdigest(), segments
        checksum, segments = cache[stamp]
        _verify_code(addresses, segments)
        if _stamp(os.fstat(stream.fileno())) != stamp or _mapping(proc) != (addresses, identity):
            raise ValueError("Loaded ELF changed during observation")
    return checksum


def observe_model_elf(binding):
    watch, pids, gpu_ids = binding["engine_watch"], binding["rank_pids"], binding["gpu_ids"]
    validate_watch(watch)
    expected = binding.get("native_elf_sha256")
    if (type(expected) is not str or not re.fullmatch("[0-9a-f]{64}", expected)
            or type(pids) is not list or type(gpu_ids) is not list or not 1 <= len(pids) == len(gpu_ids) <= 8
            or any(type(pid) is not int or pid < 1 for pid in pids) or len(set(pids)) != len(pids)
            or any(type(gpu) is not int or not 0 <= gpu < 128 for gpu in gpu_ids) or len(set(gpu_ids)) != len(gpu_ids)
            or type(binding["route_pid"]) is not int or binding["route_pid"] in pids
            or {binding["route_pid"], *pids} != set(watch["role_pids"])):
        raise ValueError("Original library pin and model rank enrollment are required")
    identity, ns = binding["engine_identity"], binding["engine_netns"]
    deadline = time.monotonic() + min(10, binding["lease_deadline"] - time.time())
    with runtime_watch(watch, ns) as current:
        if time.monotonic() >= deadline or current() != identity:
            raise ValueError("Original model generation is unavailable")
        cache = {}
        for pid in pids:
            if time.monotonic() >= deadline or _loaded_digest(Path("/proc") / str(pid), cache, deadline) != expected:
                raise ValueError("Loaded model library differs from its prelaunch pin")
        if current() != identity or time.monotonic() >= deadline or time.time() >= binding["lease_deadline"]:
            raise ValueError("Model generation changed during library inspection")
    return expected


def main(argv=None):
    from .pd_site_observer import PDSiteObserver

    parser = argparse.ArgumentParser(description="Read the loaded Mooncake ELF in every enrolled model rank. "
        "The independent observer must freeze native_elf_sha256 in the original prelaunch enrollment and "
        "retain the same field when registering the router. The observer needs read access to the model's maps "
        "and the mapped inode through map_files or the original process root.")
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    try:
        service = PDSiteObserver(args.state_dir, readonly=True)
        try:
            result = service.check_model_elf(args.task_id, args.run_id)
        finally:
            service.close()
    except (OSError, KeyError, ValueError, TypeError) as exc:
        print(json.dumps({"status": "unconfirmed", "reason": type(exc).__name__, "request_transport_verified": False}))
        raise SystemExit(1) from None
    print(json.dumps(result))
