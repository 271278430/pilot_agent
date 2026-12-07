"""Verify the weights used by settled single-node runs against their registered model."""

import hashlib
import inspect
import json
import os
import re
import sqlite3
import stat
import time
from contextlib import closing, contextmanager
from pathlib import Path

from pydantic import ValidationError

from .fleet_worker import model_file_signature, model_tree_snapshot
from .node_authority import require_operation
from .pd_baseline_report import (
    ModelSnapshot,
    WeightBracket,
    _retained_weights,
    archive_weight_bracket,
)
from .pd_owned_run import _stored_run, check_node
from .pd_recommend import _model_evidence
from .store import digest


def observe_content(request):
    """Node-side read. Recheck the file identities and limit every read to its observed size."""
    check_node(request, require_boot=True)
    base = Path(request["path"])
    if not base.is_absolute() or base.resolve(strict=True) != base or not base.is_dir():
        raise ValueError("Registered model directory changed")
    deadline = time.monotonic() + request["seconds"]
    initial = model_tree_snapshot(base, max_entries=32768)
    started = time.time()
    snapshot = {"entries": len(initial), "stat_digest": digest(initial), "time": started}
    if snapshot["stat_digest"] != request["stat_digest"]:
        raise ValueError("Weights have changed since the selected run")
    files = sorted(base / name for name, info in initial.items() if stat.S_ISREG(info[2]))
    total = sum(initial[p.relative_to(base).as_posix()][3] for p in files)
    if total > request["max_bytes"]:
        raise ValueError("Model exceeds its registered verification budget")
    rows = []
    for path in files:
        name = path.relative_to(base).as_posix()
        signature = initial[name]
        if path.resolve(strict=True) != path or time.monotonic() >= deadline:
            raise ValueError("Model path changed or verification timed out")
        checksum = hashlib.sha256()
        remaining = signature[3]
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            opened = os.fstat(fd)
            handle_signature = model_file_signature(opened)
            # On Windows, path stat can expose creation time as ctime while
            # fstat reports change time. Both identify creation explicitly.
            same_windows_file = (
                os.name == "nt"
                and handle_signature[:-1] == signature[:-1]
                and getattr(opened, "st_birthtime_ns", None) == signature[-1]
            )
            if handle_signature != signature and not same_windows_file:
                raise ValueError("Registered model file has been replaced")
            while remaining:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Model verification timed out")
                block = stream.read(min(remaining, 4 * 1024**2))
                if not block:
                    raise ValueError("Registered model file was truncated")
                checksum.update(block)
                remaining -= len(block)
            if stream.read(1) or model_file_signature(os.fstat(fd)) != handle_signature:
                raise ValueError("Model file changed during verification")
        rows.append({"path": name, "bytes": signature[3], "sha256": checksum.hexdigest()})
    manifest = digest(rows)
    if (
        manifest != request["manifest"]
        or model_tree_snapshot(base, max_entries=32768) != initial
        or time.monotonic() >= deadline
    ):
        raise ValueError("Full model content differs or verification timed out")
    check_node(request, require_boot=True)
    return {
        **snapshot,
        "model_manifest_sha256": manifest,
        "files": len(files),
        "bytes": total,
        "finished_at": time.time(),
    }


def _program():
    functions = (digest, model_file_signature, model_tree_snapshot, check_node, observe_content)
    return "\n".join(
        [
            "import hashlib,json,os,stat,sys,time",
            "from pathlib import Path",
            *(inspect.getsource(f) for f in functions),
            "os.nice(10)",
            "print(json.dumps(observe_content(json.load(sys.stdin))))",
        ]
    )


def _scope(service, task_id, run_ids, db):
    snapshots, archived = {}, {}
    target = None
    row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()
    task = json.loads(row[0]) if row else {}
    if not task or task["plan_digest"] != digest(task["plan"]):
        raise ValueError("Original model deployment plan is unavailable")
    nodes = {n["role"]: n for n in task["plan"]["nodes"]}
    for run_id in run_ids:
        history, bindings = _stored_run(db, task_id, run_id)
        server_id = history.get("server_id")
        proof = bindings.get(server_id, {})
        workspace = proof.get("workspace", {})
        selection = nodes.get(history.get("baseline_role"), {})
        if (
            history.get("execution_mode") != "single_node_baseline"
            or not history.get("container_cleanup_confirmed")
            or history.get("plan_digest") != task["plan_digest"]
            or selection.get("server_id") != server_id
            or selection.get("model_asset") != history.get("model_asset")
            or workspace.get("owner_namespace") != digest(str(service.root))
        ):
            raise ValueError("Select settled single-node runs in this Owner workspace")
        assets = history.get("baseline_assets") or {}
        try:
            before = ModelSnapshot.model_validate(assets.get("model_stat"), strict=True)
        except ValidationError as exc:
            raise ValueError(
                "This run lacks a valid prelaunch model snapshot. Run a new baseline with "
                "the registered model to verify its launch-time weights."
            ) from exc
        current = (
            server_id,
            history["model_asset"],
            workspace["model"],
            proof["node_identity"],
            proof["binding"]["boot_id"],
            assets["model_manifest_sha256"],
            before.stat_digest,
            before.entries,
        )
        if target and current != target:
            raise ValueError(
                "A shared verification requires the same physical node, boot and model files"
            )
        target = current
        snapshots[run_id] = (history["baseline_role"], before.model_dump())
        existing = _retained_weights(db, history)
        if existing:
            archived[run_id] = existing
    return target, snapshots, archived


def _registration(service, target):
    key, model_id, path, node, _, expected, _, _ = target
    server = service.registry.get(key)
    require_operation(server, "assets")
    asset = service.assets.asset(model_id)
    source = asset["source"]
    location = (
        source["location"]
        if source["kind"] == "existing"
        else (asset.get("prepared") or {}).get("path")
    )
    if (
        server["connection"]["transport"] not in {"ssh", "ssh_chain", "existing_tunnel"}
        or (server.get("last_node_check") or {}).get("node_identity") != node
        or asset.get("kind") != "model"
        or asset.get("server_id") != key
        or location != path
    ):
        raise ValueError("Current registered node or model differs from the run")
    evidence = _model_evidence(service.assets, server, asset)
    manifest = (evidence or {}).get("manifest") or {}
    files = manifest.get("files")
    if (
        not files
        or len(files) > 32768
        or digest(files) != expected
        or manifest.get("digest") != expected
    ):
        raise ValueError("Original registered full content manifest is unavailable")
    authority = {k: server.get(k) for k in ("revision", "policy_revision", "connection", "policy")}
    return server, asset, files, digest([authority, asset])


@contextmanager
def _node_reader(store, node):
    """Let SQLite release the node's I/O lock even if the Owner process exits abruptly."""
    lock = store.base / ("model-reader-" + digest(node) + ".sqlite3")
    if lock.resolve() != lock or (lock.exists() and lock.stat().st_nlink != 1):
        raise ValueError("Invalid model verification lock path")
    with closing(sqlite3.connect(lock, timeout=0)) as connection:
        try:
            connection.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            if getattr(exc, "sqlite_errorcode", None) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                raise ValueError(
                    "Weight verification is already running on this node. Check the run again "
                    "after the active verification finishes."
                ) from exc
            raise
        yield


def verify_baseline_weights(service, task_id, run_ids):
    """One low-priority read per group of runs. Archive the group atomically after rechecking its scope."""
    if (
        not isinstance(run_ids, list)
        or not 1 <= len(run_ids) <= 8
        or any(not isinstance(r, str) or not re.fullmatch("[0-9a-f]{32}", r) for r in run_ids)
        or len(set(run_ids)) != len(run_ids)
    ):
        raise ValueError("Select one to eight distinct baseline run IDs")
    with service.store.db() as db:
        db.execute("BEGIN")
        target, _, archived = _scope(service, task_id, run_ids, db)
    if len(archived) == len(run_ids):
        return {"runs": archived, "content_reads": 0}
    with _node_reader(service.store, target[3]):
        with service.store.db() as db:
            db.execute("BEGIN")
            current, before, archived = _scope(service, task_id, run_ids, db)
        if current != target:
            raise ValueError("Run changed before weight verification")
        if len(archived) == len(run_ids):
            return {"runs": archived, "content_reads": 0}
        return _verify_and_archive(service, task_id, run_ids, target, before)


def _verify_and_archive(service, task_id, run_ids, target, before):
    server, asset, files, original_scope = _registration(service, target)
    _, _, path, node, boot, expected, tree, _ = target
    seconds = min(1800, server["policy"]["max_duration_seconds"])
    request = {
        "node_identity": node,
        "binding": {"boot_id": boot},
        "path": path,
        "manifest": expected,
        "stat_digest": tree,
        "seconds": seconds,
        "max_bytes": asset["max_bytes"],
    }
    observed = service.assets.transport.observe_files(
        server, ["python3", "-I", "-B", "-c", _program()], request, seconds + 10
    )
    full = {**observed, "entries_sha256": files}
    after = {k: observed[k] for k in ("time", "entries", "stat_digest")}
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        current, snapshots, archived = _scope(service, task_id, run_ids, db)
        _, _, _, live_scope = _registration(service, target)
        if current != target or snapshots != before or live_scope != original_scope:
            raise ValueError("Run or registration changed during verification")
        for run_id, (role, initial) in snapshots.items():
            if run_id not in archived:
                bracket = WeightBracket.model_validate(
                    {
                        "run_id": run_id,
                        "node_identity": node,
                        "role": role,
                        "before": initial,
                        "after": after,
                        "full": full,
                    },
                    strict=True,
                )
                archived[run_id] = archive_weight_bracket(db, service, task_id, bracket)
    return {"runs": archived, "content_reads": 1}
