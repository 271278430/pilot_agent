"""Prepare and verify the exact offline Python dependencies in an approved PD site recipe."""

import argparse
import json
import math
import os
import re
import stat
import sys
import time
from pathlib import Path

from . import fleet_worker as worker
from .pd_site_protocol import AdmissionIssue


def validate_material(material, image_id, disk_gib):
    required = {"manifest_sha256", "entries", "container_id", "image_id", "site_packages", "max_bytes"}
    optional = {"max_files", "max_file_bytes", "include_wheel_records"}
    if (type(material) is not dict or not required <= set(material) <= required | optional
            or not isinstance(image_id, str) or not re.fullmatch("sha256:[0-9a-f]{64}", image_id)
            or material["image_id"] != image_id
            or any(not isinstance(material[k], str) or not re.fullmatch("[0-9a-f]{64}", material[k])
                   for k in ("manifest_sha256", "container_id"))
            or not isinstance(material["site_packages"], str) or len(material["site_packages"]) > 240
            or not re.fullmatch(r"/(?:\.?[A-Za-z0-9_-][A-Za-z0-9_.-]*/)+(?:site|dist)-packages", material["site_packages"])
            or type(material.get("include_wheel_records", False)) is not bool
            or type(disk_gib) not in (float, int) or not math.isfinite(disk_gib) or disk_gib <= 0):
        raise ValueError("Invalid frozen offline package source, image or task budget")
    cap, files, file_bytes = worker.package_bounds(material)
    entries = worker.package_entries(material)
    if 3 * cap + 128 * 1024**2 > disk_gib * 1024**3:
        raise ValueError("Offline package staging exceeds this task's approved disk budget")
    return {"max_bytes": cap, "max_files": files, "max_file_bytes": file_bytes, "allowed_entries": entries}


def reviewed_material(image, asset, node):
    material = asset.get("runtime_packages")
    proof = asset.get("prepared") or {}
    signature = (image.get("environment") or {}).get("runtime_packages_sha256")
    if (asset.get("kind") != "image" or asset.get("status") != "ready" or asset.get("server_id") != node.server_id
            or asset.get("asset_id") != node.image_asset or asset.get("revision") != image.get("fleet_asset_revision")
            or proof.get("digest") != image.get("digest") or not isinstance(material, dict) or not signature
            or (proof.get("environment") or {}).get("runtime_packages_sha256") != signature
            or material.get("manifest_sha256") != signature):
        raise ValueError("运行依赖与本节点已核验的镜像、登记版本或包清单不一致")
    validate_material(material, image["digest"], node.limits.disk_gib)
    return material


def verified_cache(profile, scope, *, monotonic_deadline=None):
    recipe = profile["recipe"]
    if "runtime_packages" not in recipe:
        return None
    material = recipe["runtime_packages"]
    bounds = validate_material(material, scope["image_digest"], recipe["node"]["limits"]["disk_gib"])
    try:
        root = Path(profile["executor_root"])
        folder = worker.path_in(root, "runtime-packages/" + material["manifest_sha256"])
        end = time.monotonic() + 60 if monotonic_deadline is None else monotonic_deadline
        if not folder.is_dir() or worker.package_manifest(folder, **bounds, check_cancelled=lambda: time.monotonic() >= end)[0] != material["manifest_sha256"]:
            raise ValueError("Original runtime package cache is missing or differs from its approved content")
        if os.name == "posix":
            tree = worker.model_tree_snapshot(folder, max_entries=max(30_000, 2 * bounds["max_files"]))
            for name, item in tree.items():
                mode = item[2]
                if (stat.S_ISREG(mode) and (mode & 0o222 or not mode & 0o004 or (folder / name).lstat().st_nlink != 1)
                        or stat.S_ISDIR(mode) and (mode & 0o022 or mode & 0o005 != 0o005)):
                    raise ValueError("Frozen Python packages must be read-only and traversable by the container")
        if time.monotonic() >= end:
            raise TimeoutError("Offline package cache verification expired")
        return folder
    except (ValueError, OSError) as error:
        raise AdmissionIssue("runtime_packages", "Offline runtime packages require local preparation or verification") from error


def prepare(backend, task_id, deadline):
    from .pd_site_docker import _local_path, _node_lock

    profile, scope = backend._admin_scope(task_id)
    recipe = profile["recipe"]
    material = recipe.get("runtime_packages")
    bounds = validate_material(material, scope["image_digest"], recipe["node"]["limits"]["disk_gib"])
    now = time.time()
    if (type(deadline) is not int or not 0 < deadline - now <= min(
            recipe["duration_seconds"], recipe["node"]["limits"]["duration_seconds"], worker.package_preview_seconds(material))):
        raise ValueError("Package preparation exceeds its approved duration")
    if (os.environ.get("DOCKER_HOST") != "unix:///var/run/docker.sock" or "DOCKER_CONTEXT" in os.environ
            or os.environ.get("PILOT_NODE_DOCKER_SUDO_PASSWORD") or os.environ.get("PILOT_NODE_DOCKER_USE_SUDO") == "1"):
        raise ValueError("Prepare packages through the site's registered local Docker socket")
    root = _local_path(profile["executor_root"])
    mono_end = time.monotonic() + deadline - now
    with _node_lock(root, scope["executor_epoch"]):
        # A waiting administrator can change the enrolled profile. Recheck it
        # inside the fleet lock before touching the content-addressed cache.
        if backend._admin_scope(task_id) != (profile, scope):
            raise ValueError("Site package approval changed")
        backend._daemon(profile["daemon_id"])
        target = worker.path_in(root, "runtime-packages/" + material["manifest_sha256"])
        reused = target.exists()
        original = worker.prepare_packages(root, material, scope["image_digest"], deadline,
                                           stop=lambda: time.monotonic() >= mono_end)
        if original != target or time.time() >= deadline or time.monotonic() >= mono_end:
            raise ValueError("Original package preparation is unconfirmed")
        if verified_cache(profile, scope, monotonic_deadline=mono_end) != target or time.time() >= deadline:
            raise ValueError("Prepared package cache is not mountable")
    return {"manifest_sha256": material["manifest_sha256"], "reused": reused,
            "entries": len(bounds["allowed_entries"]), "max_bytes": bounds["max_bytes"]}


def main(argv=None):
    from .pd_site_docker import PDSiteDocker

    parser = argparse.ArgumentParser(description="Prepare only the original task's reviewed offline package selection")
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--task-id", required=True)
    parser.add_argument("--deadline", required=True, type=int)
    args = parser.parse_args(argv)
    if sys.platform != "linux" or os.geteuid() == 0 or os.getresuid() != (os.geteuid(),) * 3:
        parser.error("Run this command as the registered non-root site control account")
    # This is an administrator-triggered CLI process, separate from the RPC
    # service. The common fleet reader must address this local Docker daemon.
    os.environ["DOCKER_HOST"] = "unix:///var/run/docker.sock"
    os.environ.pop("DOCKER_CONTEXT", None)
    os.umask(0o022)
    try:
        print(json.dumps(prepare(PDSiteDocker(args.state_dir), args.task_id, args.deadline)))
    except (OSError, KeyError, ValueError) as error:
        parser.error(str(error))
