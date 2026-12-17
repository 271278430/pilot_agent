"""Qualify fixed SGLang source excerpts against archived role inventories."""

import argparse
import base64
import hashlib
import inspect
import json
import os
import stat
import subprocess
import sys
import time
from pathlib import Path, PurePosixPath

from . import fleet_worker as worker
from . import pd_site_docker as site
from .pd_site_candidates import _checked_directory, _publish_archive
from .pd_site_decode import CHAT, DECODE
from .pd_site_overlay import _package_path
from .pd_site_prefill import CONNECTOR, SCHEDULER

SOURCE_SETS = {
    "cross_dp": ("srt/disaggregation/common/conn.py", "srt/layers/dp_attention.py",
                 "srt/managers/data_parallel_controller.py", "srt/managers/schedule_batch.py", "srt/managers/scheduler.py"),
    "decode_host_cache": ("srt/disaggregation/decode_hicache_mixin.py", "srt/managers/schedule_policy.py",
                          "srt/managers/cache_controller.py", "srt/mem_cache/hiradix_cache.py", "srt/mem_cache/pool_host/mha.py"),
    "cross_dp_transport": ("srt/disaggregation/{role}.py", "srt/disaggregation/base/conn.py",
                           "srt/disaggregation/common/utils.py", "srt/disaggregation/mooncake/conn.py", "srt/disaggregation/utils.py"),
}
MAX_INVENTORY = 8 * 1024**2
REBUILT_INPUTS = frozenset((CHAT, SCHEDULER, DECODE, CONNECTOR))


def source_paths(purpose, role):
    if role not in {"prefill", "decode"} or purpose == "decode_host_cache" and role != "decode":
        raise ValueError("Source purpose does not apply to this role")
    return {name.format(role=role) for name in SOURCE_SETS[purpose]}


def _inventory_owners(profile):
    owners = {0}
    observer = (profile.get("capture") or {}).get("observer_uid")
    if type(observer) is int and observer > 0 and observer != os.geteuid():
        owners.add(observer)
    return owners


def _trusted_inventory_entry(info, owners):
    return info.st_uid in owners and not info.st_mode & 0o022


def _inventory(state, profile, scope, grant, purpose):
    folder = state / "source-inventories"
    _checked_directory(folder)
    owners = _inventory_owners(profile)
    directory = folder.lstat()
    if not _trusted_inventory_entry(directory, owners):
        raise ValueError("Use the original administrator or observer inventory store")
    path = folder / (grant["reference_sha256"] + ".json")
    before = path.lstat()
    if (not _trusted_inventory_entry(before, owners) or not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1 or not 0 < before.st_size <= MAX_INVENTORY):
        raise ValueError("Untrusted site source inventory")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_BINARY", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        if not os.path.samestat(before, os.fstat(stream.fileno())):
            raise ValueError("Reference inventory changed")
        raw = stream.read(before.st_size + 1)
    if len(raw) != before.st_size or hashlib.sha256(raw).hexdigest() != grant["reference_sha256"]:
        raise ValueError("Reference inventory differs from its approval")
    value = json.loads(raw)
    keys = {"schema", "source", "role", "image_digest", "task_id", "run_id", "server_id", "container_id",
            "evidence_sha256", "tree_sha256", "snapshot_sha256", "count", "files"}
    schema = value.get("schema") if type(value) is dict else None
    if schema == 2:
        keys.add("image_inputs")
    if (type(schema) is not int or schema not in (1, 2) or set(value) != keys or value["source"] != "pd_batch_proof"
            or value["role"] != scope["role"] or value["image_digest"] != scope["image_digest"]
            or any(not site._match(value[k], site.HEX64) for k in ("container_id", "evidence_sha256", "tree_sha256", "snapshot_sha256"))
            or any(not site._match(value[k], site.HEX32) for k in ("task_id", "run_id"))
            or not site._match(value["server_id"], r"[A-Za-z0-9_-]{1,64}") or type(value["files"]) is not list
            or type(value["count"]) is not int or not 5 <= value["count"] == len(value["files"]) <= 10_000):
        raise ValueError("Reference inventory origin, role, image or count differs")
    rows = value["files"]
    selected = source_paths(purpose, scope["role"])
    inputs = value.get("image_inputs", {})
    if schema == 2 and (type(inputs) is not dict or set(inputs) != REBUILT_INPUTS):
        raise ValueError("Expected exactly the four rebuilt engine inputs")
    checked_inputs = set()
    pins = {}
    last = ""
    total = 0
    for row in rows:
        if type(row) is not dict or set(row) != {"path", "bytes", "sha256", "executable"}:
            raise ValueError("Invalid source inventory row")
        name, size, sha, mode = (row[key] for key in ("path", "bytes", "sha256", "executable"))
        if (not isinstance(name, str) or not 0 < len(name) <= 512 or name <= last or str(PurePosixPath(name)) != name
                or PurePosixPath(name).is_absolute() or not PurePosixPath(name).parts or ".." in PurePosixPath(name).parts
                or "\\" in name or any(ord(c) < 32 for c in name) or type(size) is not int or not 0 <= size <= 4_000_000
                or not site._match(sha, site.HEX64) or type(mode) is not bool):
            raise ValueError("Invalid or duplicate source inventory entry")
        last = name
        total += size
        if name in inputs:
            item = inputs[name]
            if (type(item) is not dict or set(item) != {"bytes", "sha256", "staged_bytes", "staged_sha256"}
                    or type(item["bytes"]) is not int or not 0 < item["bytes"] <= 2_000_000
                    or not site._match(item["sha256"], site.HEX64) or type(item["staged_bytes"]) is not int
                    or (item["staged_bytes"], item["staged_sha256"]) != (size, sha)):
                raise ValueError("Rebuilt source differs from the approved staged inventory")
            checked_inputs.add(name)
            size, sha, mode = item["bytes"], item["sha256"], None
        if name in selected:
            pins[name] = (size, sha, mode)
    from .pd_engine_inventory import engine_inventory_bytes

    if (checked_inputs != inputs.keys() or total > 128 * 1024**2 or worker.digest(rows) != value["tree_sha256"]
            or hashlib.sha256(engine_inventory_bytes(rows)).hexdigest() != value["snapshot_sha256"]
            or pins.keys() != selected or any(not 0 < row[0] <= 1_048_576 for row in pins.values())
            or sum(row[0] for row in pins.values()) > 1_500_000):
        raise ValueError("Complete role inventory, original node snapshot or selected source bounds differ")
    return {k: v for k, v in value.items() if k != "files"}, pins


def _read_sources(package, pins):
    package = Path(package)
    def snapshot():
        paths = [package / name for name in pins]
        directories = {parent for path in paths for parent in path.parents}
        identities = {}
        for directory in directories:
            info = directory.lstat()
            if not stat.S_ISDIR(info.st_mode) or directory.resolve(strict=True) != directory:
                raise ValueError("Aliased package directory")
            identities[directory] = (info.st_dev, info.st_ino)
        for name, (size, _, executable) in pins.items():
            path = package / name
            info = path.lstat()
            if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or path.resolve(strict=True) != path
                    or info.st_size != size or (executable is not None and bool(info.st_mode & 0o111) != executable)):
                raise ValueError("Source entry differs from its reference inventory")
            identities[path] = (info.st_dev, info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns)
        return identities

    before = snapshot()
    files = {}
    for name, (size, pin, _) in pins.items():
        path = package / name
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0) | getattr(os, "O_BINARY", 0)
        with os.fdopen(os.open(path, flags), "rb") as stream:
            original = os.fstat(stream.fileno())
            if (original.st_nlink != 1 or
                    (original.st_dev, original.st_ino, original.st_mode, original.st_size, original.st_mtime_ns) != before[path]):
                raise ValueError("Source changed before reading")
            raw = stream.read(size + 1)
            final = os.fstat(stream.fileno())
            if (not os.path.samestat(final, original) or final.st_nlink != 1 or final.st_mtime_ns != original.st_mtime_ns
                    or final.st_ctime_ns != original.st_ctime_ns or len(raw) != size or hashlib.sha256(raw).hexdigest() != pin):
                raise ValueError("Source content differs from its reference inventory")
        files[name] = base64.b64encode(raw).decode("ascii")
    if snapshot() != before:
        raise ValueError("Package entries changed during collection")
    return {"package_identity": list(before[package]), "files": files,
            "executable": {name: bool(before[package / name][2] & 0o111) for name in pins}}


def _grant(profile, scope, purpose):
    item = profile.get("source_qualification")
    if (type(item) is not dict or set(item) != {"package", "output_dir", "purposes", "reference_sha256"}
            or type(item["purposes"]) is not list or not all(isinstance(p, str) and p in SOURCE_SETS for p in item["purposes"])
            or len(set(item["purposes"])) != len(item["purposes"]) or purpose not in item["purposes"]
            or scope["role"] not in {"prefill", "decode"} or purpose == "decode_host_cache" and scope["role"] != "decode"
            or not site._match(item["reference_sha256"], site.HEX64)
            or not site._match(scope["image_digest"], "sha256:" + site.HEX64) or profile.get("relay_image_digest") != scope["image_digest"]
            or not site._match(profile.get("relay_container_id"), site.HEX64) or profile["recipe"]["transport"] != "ssh_tcp"):
        raise ValueError("Source purpose, enrolled image, original relay or reference role tree differs")
    _package_path(item["package"])
    return item, _output_directory(item["output_dir"])


def _output_directory(value):
    target = site._local_path(value)
    _checked_directory(target)
    info = target.lstat()
    if info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise ValueError("Choose a private output directory owned by the site control account")
    for parent in target.parents:
        info = parent.lstat()
        if info.st_uid not in {0, os.geteuid()} or info.st_mode & 0o022 and not (info.st_uid == 0 and info.st_mode & stat.S_ISVTX):
            raise ValueError("Untrusted output directory ancestor")
    return target


def _generation(backend, profile, scope, deadline):
    if backend._admin_scope(scope["task_id"]) != (profile, scope):
        raise ValueError("Site approval changed")
    root = site._local_path(profile["executor_root"])
    if site._read(root / "pilot-executor.json").get("executor_epoch") != scope["executor_epoch"]:
        raise ValueError("Fleet executor generation changed")
    backend._daemon(profile["daemon_id"])
    directory = backend.state / "relay-claims"
    site._private(directory, directory=True)
    record = site._read(directory / (scope["task_id"] + ".json"))
    if (record["phase"] != "running" or record["id"] != profile["relay_container_id"]
            or record["daemon"] != profile["daemon_id"] or record["root"] != str(root)
            or any(record.get(k) != v for k, v in scope.items()) or record["deadline"] < deadline):
        raise ValueError("Original relay claim differs from the enrolled role")
    image = site._inspect(backend.docker, "image", scope["image_digest"])
    if image.get("Os") != "linux" or type(image.get("Config")) is not dict or image["Config"].get("Volumes"):
        raise ValueError("Expected the recorded Linux image without implicit mounts")
    row = backend._relay_find(record)
    if not row or site._holder(backend.docker, profile, scope, deadline) != row["Id"]:
        raise ValueError("Original relay is unavailable")
    site._verify_carrier(row, record)
    process = row["State"]
    pid, started = process.get("Pid"), process.get("StartedAt")
    boot = worker.boot()
    if (process.get("Status") != "running" or process.get("Running") is not True or process.get("Restarting") or process.get("Paused")
            or type(pid) is not int or pid < 1 or not isinstance(started, str) or not 1 <= len(started) <= 128
            or not site._match(boot, r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}") or time.time() >= deadline):
        raise ValueError("Original relay has no live process generation")
    return {"container_id": row["Id"], "pid": pid, "started_at": started, "boot_id": boot,
            "claim_sha256": worker.digest(record)}


def _collect(docker, holder, package, pins):
    source = ("import os,sys,stat,json,hashlib,base64\nfrom pathlib import Path\n"
              + inspect.getsource(_read_sources)
              + "\nprint(json.dumps(_read_sources(sys.argv[1],json.loads(sys.argv[2]))))")
    raw = docker(["container", "exec", "--user", "65534:65534", holder, "python3", "-I", "-S", "-B", "-c",
                  source, package, json.dumps(pins)])
    result = json.loads(raw)
    if (type(result) is not dict or set(result) not in ({"package_identity", "files"}, {"package_identity", "files", "executable"}) or
            type(result["files"]) is not dict or set(result["files"]) != set(pins)
            or type(result["package_identity"]) is not list or len(result["package_identity"]) != 2
            or any(type(i) is not int or i < 0 for i in result["package_identity"]) or result["package_identity"][1] == 0):
        raise ValueError("Invalid source collection")
    modes = result.get("executable", {name: pin[2] for name, pin in pins.items()})
    if (type(modes) is not dict or modes.keys() != pins.keys() or any(type(modes[name]) is not bool or
            pin[2] is not None and modes[name] != pin[2] for name, pin in pins.items())):
        raise ValueError("Missing or inconsistent source file modes")
    files = {}
    for name, (size, expected, _) in pins.items():
        encoded = result["files"][name]
        if not isinstance(encoded, str) or len(encoded) != 4 * ((size + 2) // 3):
            raise ValueError("Source length differs from the reference inventory")
        data = base64.b64decode(encoded, validate=True)
        if len(data) != size or hashlib.sha256(data).hexdigest() != expected:
            raise ValueError("Source digest differs from the reference inventory")
        files[name] = data
    return result["package_identity"], files, modes


def export(backend, task_id, purpose):
    profile, scope = backend._admin_scope(task_id)
    grant, target = _grant(profile, scope, purpose)
    original_output = target.lstat()
    name = f"source-{scope['task_id']}-{scope['role']}-{purpose}.zip"
    if os.path.lexists(target / name):
        raise FileExistsError("Source archive already exists")
    deadline = time.time() + 60
    generation = _generation(backend, profile, scope, deadline)
    reference, pins = _inventory(backend.state, profile, scope, grant, purpose)
    package_id, files, modes = _collect(backend.docker, generation["container_id"], grant["package"], pins)
    if (_generation(backend, profile, scope, deadline) != generation or time.time() >= deadline
            or _grant(profile, scope, purpose) != (grant, target) or not os.path.samestat(original_output, target.lstat())
            or _inventory(backend.state, profile, scope, grant, purpose) != (reference, pins)):
        raise ValueError("Source authorization, holder generation or output directory changed during collection")
    manifest = {"schema": 1, "purpose": purpose, "formal_acceptance": False, "scope": scope,
                "holder": generation, "package": grant["package"], "package_identity": package_id,
                "reference_sha256": grant["reference_sha256"], "reference": reference,
                "files": {path: {"bytes": size, "sha256": sha, "executable": modes[path]} for path, (size, sha, _) in pins.items()}}
    files["manifest.json"] = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode("ascii")
    archive = _publish_archive(target / name, files, compressed=True)
    return {"purpose": purpose, "output": str(target / name), "archive_sha256": archive,
            "files": len(pins), "formal_acceptance": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, epilog=(
        "Use the non-root Linux site control account. Its root-owned docker-approved task profile must register "
        "the original running relay and source_qualification {package, output_dir, purposes, reference_sha256}. "
        "Choose an existing private local output directory. Each selected purpose exports five pinned sources."))
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--purpose", required=True, choices=tuple(SOURCE_SETS))
    args = parser.parse_args(argv)
    if sys.platform != "linux" or os.geteuid() == 0 or os.getresuid() != (os.geteuid(),) * 3:
        parser.error("Use the registered Linux control service account")
    try:
        result = export(site.PDSiteDocker(args.state_dir), args.task_id, args.purpose)
    except subprocess.TimeoutExpired:
        parser.exit(1, "Source qualification unconfirmed: local Docker deadline exceeded\n")
    except (OSError, ValueError, KeyError, TypeError) as error:
        parser.exit(1, f"Source qualification unconfirmed ({type(error).__name__}): {error}\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
