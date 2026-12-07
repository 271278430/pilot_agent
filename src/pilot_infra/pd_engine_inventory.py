"""Read the engine package of an already admitted, read-only role container."""

import hashlib
import inspect
import json
import os
import re
import stat
import time
from pathlib import Path

from .fleet_worker import model_file_signature, model_tree_snapshot


def engine_inventory_bytes(rows):
    """Canonical node response used by both site adapters and the reviewing Owner."""
    return json.dumps(
        [{k: r[k] for k in ("path", "bytes", "sha256", "executable")} for r in rows],
        separators=(",", ":"), ensure_ascii=True,
    ).encode("ascii")


def _read_engine_file(path, signature, deadline):
    # fstat the opened descriptor before reading. A replaced path must not cause a read from
    # a device, link target or another inode, even if the directory entry is restored later.
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
    fd = os.open(path, flags)
    try:
        opened = os.fstat(fd)
        first = model_file_signature(opened)
        # On Windows path.stat() reports birth time in st_ctime_ns on some Python
        # versions, while fstat() on the very same inode reports change time there.
        identity = first[:5] == signature[:5] if os.name == "nt" else first == signature
        if not identity or opened.st_nlink != 1:
            raise ValueError("Engine package entry changed or has another hard link")
        hashed = hashlib.sha256()
        remaining = signature[3]
        while remaining:
            if time.monotonic() > deadline:
                raise TimeoutError("Engine inventory deadline exceeded")
            chunk = os.read(fd, min(remaining, 1024**2))
            if not chunk:
                raise ValueError("Engine package entry truncated during hashing")
            hashed.update(chunk)
            remaining -= len(chunk)
        finished = os.fstat(fd)
        if model_file_signature(finished) != first or finished.st_nlink != 1:
            raise ValueError("Engine package entry changed during hashing")
        return hashed.hexdigest()
    finally:
        os.close(fd)


def capture_engine_inventory(checked, *, role, container_id, recipe_sha256):
    """Capture a file manifest and a compact witness for attach-batch-material.

    The authorized node adapter supplies a no-argument check bound to the admitted role,
    container ID and recipe. Each call must verify the same live container, node boot,
    executor epoch, task-owned read-only code mount and frozen configuration. It returns
    (absolute package Path, container PID, started-at string, package inode).
    """
    if (role not in {"prefill", "decode"} or not callable(checked)
            or not all(isinstance(v, str) and re.fullmatch("[a-f0-9]{64}", v) for v in (container_id, recipe_sha256))):
        raise ValueError("Expected a checked, frozen role container")
    identity = checked()
    if not isinstance(identity, tuple) or len(identity) != 4:
        raise ValueError("Expected a live package and its container generation")
    root, pid, started, inode = identity
    if (not isinstance(root, Path) or not root.is_absolute() or root.resolve(strict=True) != root
            or root == root.parent or not root.is_dir() or type(pid) is not int or pid < 1
            or not isinstance(started, str) or not 1 <= len(started) <= 128
            or type(inode) is not int or inode <= 0 or root.stat().st_ino != inode):
        raise ValueError("Invalid checked engine root or container generation")
    start = time.monotonic()
    deadline = start + 50
    first = model_tree_snapshot(root, max_entries=30_000)
    if any((root / name).resolve(strict=True) != root / name for name, s in first.items() if stat.S_ISDIR(s[2])):
        raise ValueError("Engine package directory is aliased")
    files = {p: s for p, s in first.items() if stat.S_ISREG(s[2])}
    if (not 4 <= len(files) <= 10_000 or sum(s[3] for s in files.values()) > 128 * 1024**2
            or any(s[3] > 4_000_000 for s in files.values())):
        raise ValueError("Engine package exceeds its file budget or is incomplete")
    rows = []
    for name, signature in sorted(files.items()):
        path = root / name
        if time.monotonic() > deadline:
            raise TimeoutError("Engine inventory deadline exceeded")
        if path.resolve(strict=True) != path:
            raise ValueError("Engine package path is aliased")
        checksum = _read_engine_file(path, signature, deadline)
        rows.append({"path": name, "bytes": signature[3], "sha256": checksum, "executable": bool(signature[2] & 0o111)})
    if first != model_tree_snapshot(root, max_entries=30_000) or checked() != identity:
        raise ValueError("Engine package or container generation changed during inventory")
    elapsed = time.monotonic() - start
    if elapsed > 50:
        raise TimeoutError("Engine inventory deadline exceeded")
    claims = {"container_id": container_id, "recipe_sha256": recipe_sha256}
    witness = {**claims, "role": role, "encoded_sha": hashlib.sha256(engine_inventory_bytes(rows)).hexdigest(),
               "count": len(rows), "container_pid": pid, "started_at": started, "code_inode": inode,
               "at": time.time(), "elapsed": elapsed}
    return {**claims, "files": rows, "witness": witness}


# Freeze the deployed implementation while its source and function line numbers still match.
# A local update during a running lease cannot substitute different remote program text.
_NODE_SOURCE = "\n".join(["import hashlib,json,os,re,stat,time", "from pathlib import Path",
                         *(inspect.getsource(f) for f in (model_file_signature, model_tree_snapshot, engine_inventory_bytes,
                                                         _read_engine_file, capture_engine_inventory))])


def engine_inventory_source():
    """Fixed read-only library text for an adapter on a node without an installed Pilot package."""
    return _NODE_SOURCE
