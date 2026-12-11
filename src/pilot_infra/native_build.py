"""Owner entry point for a reviewed native dependency build on a registered node."""

import argparse
import base64
import hashlib
import json
import os
import re
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from pilot_core.storage import StorageLayout
from repopilot.storage import atomic_json

from . import native_build_guest, native_build_worker
from .asset_service import AssetService
from .fleet_transport import FleetTransport
from .node_authority import current_node_check, require_operation
from .store import InfraStore

RECIPE = "mooncake-te-musa4-0.3.14"


class ExpiredNodeObservation(ValueError):
    """The original registered observation still matches its executor, but its TTL elapsed."""


def software_admission(server, executor):
    require_operation(server, "software")
    require_operation(server, "containers")
    require_operation(server, "assets")
    limits, policy = native_build_worker.DEFAULT_LIMITS, server["policy"]
    if any(
        policy.get(key, 0) < limits[name]
        for key, name in (
            ("max_cpu_cores", "cpu_cores"),
            ("max_memory_gib", "memory_gib"),
            ("max_disk_gib", "disk_gib"),
            ("max_duration_seconds", "duration_seconds"),
        )
    ):
        raise ValueError("Registered node limits do not cover the native build")
    now = time.time()
    if not current_node_check(server, executor, now):
        message = "Refresh the registered node and storage check before running the native build"
        check = server.get("last_node_check")
        received = check.get("received_at") if isinstance(check, dict) else None
        if type(received) in (int, float) and received < now and current_node_check(server, executor, received):
            raise ExpiredNodeObservation(message)
        raise ValueError(message)


def source_lock():
    from .native_build_sources import SOURCES

    rows = [dict(r) for r in SOURCES]
    if [r["key"] for r in rows] != ["mooncake", "pybind11", "yalantinglibs"] or any(
        not re.fullmatch("[a-f0-9]{64}", r["sha256"])
        or not re.fullmatch("[a-f0-9]{40}", r["commit"])
        or not re.fullmatch("[a-f0-9]{40}", r["git_tree"])
        or r["archive_origin"] not in {"official_codeload", "verified_git_tree_reconstruction"}
        or type(r["size_bytes"]) is not int
        or not 0 < r["size_bytes"] <= 192 * 1024**2
        or r["root_directory"] != r["repository"].split("/")[-1] + "-" + r["commit"]
        for r in rows
    ):
        raise ValueError(
            "The native recipe requires three independently verified immutable source archives"
        )
    if sum(r["size_bytes"] for r in rows) > 128 * 1024**2:
        raise ValueError("Combined compressed source material exceeds the reviewed disk budget")
    return rows


def verified_chunks(stream, row):
    """Check the remote prefix and pin each remaining chunk to the verified whole archive."""
    digest = hashlib.sha256()
    chunks = []
    for end, pending in ((row["uploaded_bytes"], False), (row["size_bytes"], True)):
        while stream.tell() < end:
            size = min(native_build_worker.MIB, end - stream.tell())
            block = stream.read(size)
            if len(block) != size:
                raise ValueError("Owner source truncated during verification")
            digest.update(block)
            if pending:
                chunks.append(hashlib.sha256(block).digest())
        if not pending and end and digest.hexdigest() != row["uploaded_sha256"]:
            raise ValueError("Previously staged prefix differs from the local archive")
    if stream.read(1) or digest.hexdigest() != row["sha256"]:
        raise ValueError("Owner source bytes differ from pinned upstream archive")
    stream.seek(row["uploaded_bytes"])
    return chunks


def verify_exported_elf(path, row):
    from .wheel_abi import elf_requirements

    with path.open("rb") as handle:
        data = handle.read(row["size_bytes"] + 1)
    if len(data) != row["size_bytes"] or hashlib.sha256(data).hexdigest() != row["sha256"]:
        raise ValueError("Exported ELF bytes differ from the native build receipt")
    architecture, needed = elf_requirements(data)
    if architecture != "EM_X86_64" or needed != row.get("needed"):
        raise ValueError("Exported ELF dependencies differ from the native build receipt")


class NativeBuild:
    """Plan and run via the existing Owner registry and verified fleet connection."""

    def __init__(self, project):
        self.layout = StorageLayout(project)
        self.transport = FleetTransport(self.layout.root, bounded_submit=True)
        self.assets = AssetService(self.layout.root, transport=self.transport)

    def directory(self, task_id):
        if not re.fullmatch(r"[a-f0-9]{32}", str(task_id)):
            raise ValueError("Expected a 32-character native task ID")
        return self.layout.path(Path(".local/native-builds") / task_id)

    def _scope(self, server_id, image_asset_id, task_id, python, *, review=None, refresh=False):
        from .fleet_contracts import require_shared_backend

        if python not in ("/usr/bin/python3", "/usr/bin/python3.10", "/opt/conda/bin/python"):
            raise ValueError("Expected the reviewed image CPython 3.10 entry point")
        server = self.assets.registry.get(server_id)
        executor = require_shared_backend(self.assets.executor(server_id))
        asset = self.assets.asset(image_asset_id)
        digest = (asset.get("prepared") or {}).get("digest")
        source = asset.get("source") or {}
        if source.get("kind") == "existing":
            if digest and digest != source["location"]:
                raise ValueError("Prepared image differs from the registered immutable local image")
            digest = source["location"]
        if (
            asset["kind"] != "image"
            or asset.get("server_id") != server_id
            or not re.fullmatch("sha256:[a-f0-9]{64}", str(digest))
        ):
            raise ValueError("Expected immutable image registered for this node")
        rows = source_lock()
        scope = {
            "recipe": RECIPE,
            "server_id": server_id,
            "server_revision": server["revision"],
            "image_asset_id": image_asset_id,
            "image_revision": asset["revision"],
            "image_id": digest,
            "python": python,
            "task_id": task_id,
            "executor_epoch": executor["probe"]["executor_epoch"],
            "executor_worker_sha256": executor["probe"]["worker_sha256"],
            **{
                k: executor[k]
                for k in (
                    "owner_namespace",
                    "node_identity",
                    "root",
                    "asset_root",
                    "storage_devices",
                )
            },
            "guest_sha256": native_build_worker.checksum(Path(native_build_guest.__file__)),
            "worker_sha256": native_build_worker.checksum(Path(native_build_worker.__file__)),
            "archives": rows,
            "limits": dict(native_build_worker.DEFAULT_LIMITS),
        }
        if review is not None:
            original_scope, original_node = review
            if scope != original_scope or any(
                server.get(k) != original_node.get(k)
                for k in ("id", "revision", "enabled", "policy_revision", "policy", "connection", "docker")
            ):
                raise ValueError("Registered image, source, node, software authority or build program changed")
        try:
            software_admission(server, executor)
        except ExpiredNodeObservation as exc:
            if not refresh or review is None:
                raise
            # Read the marker through the pinned worker before refreshing this observation.
            probe = self.transport.call(server, executor, "probe", {})
            for key, expected in (
                ("node_identity", scope["node_identity"]), ("executor_epoch", scope["executor_epoch"]),
                ("worker_sha256", scope["executor_worker_sha256"]), ("root", scope["root"]),
                ("asset_root", scope["asset_root"]),
            ):
                if probe.get(key) != expected:
                    raise ValueError("Original native build executor changed during observation") from exc
            self.assets.inspect_executor({"server_id": server_id, "expected_revision": scope["server_revision"],
                                         "root": scope["root"], "asset_root": scope["asset_root"]})
            return self._scope(server_id, image_asset_id, task_id, python, review=review)
        return scope, server

    def plan(self, *, server_id, image_asset_id, task_id, python="/usr/bin/python3"):
        directory = self.directory(task_id)
        store = InfraStore(self.layout.root)
        with store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            scope, server = self._scope(server_id, image_asset_id, task_id, python)
            self._save_plan(directory, scope, server)
        return scope

    def _save_plan(self, directory, scope, server):
        directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        with closing(sqlite3.connect(directory / "owner.lock.sqlite3")) as lock:
            lock.execute("BEGIN IMMEDIATE")
            if (directory / "scope.json").exists():
                if self.load(scope["task_id"]) != scope:
                    raise ValueError("Native task ID already binds a different review")
            else:
                for label, module in (
                    ("guest", native_build_guest),
                    ("worker", native_build_worker),
                ):
                    content = Path(module.__file__).read_bytes()
                    if hashlib.sha256(content).hexdigest() != scope[label + "_sha256"]:
                        raise ValueError("Build program changed during review")
                    (directory / (label + ".py")).write_bytes(content)
                atomic_json(directory / "node.json", server)
                atomic_json(directory / "scope.json", scope)

    def load(self, task_id):
        return json.loads((self.directory(task_id) / "scope.json").read_text(encoding="utf-8"))

    def status(self, plan):
        directory = self.directory(plan["task_id"])
        if self.load(plan["task_id"]) != plan:
            raise ValueError("Presented plan differs from the reviewed native build")
        return {
            "plan": plan,
            **{
                k: json.loads((directory / (k + ".json")).read_bytes())
                for k in ("materials", "receipt", "retired")
                if (directory / (k + ".json")).is_file()
            },
        }

    def _call(self, scope, action, *, exchange=None, **data):
        directory = self.directory(scope["task_id"])
        if self.load(scope["task_id"]) != scope:
            raise ValueError("Presented plan differs from the reviewed native build")
        server = json.loads((directory / "node.json").read_text(encoding="utf-8"))
        worker = (directory / "worker.py").read_bytes()
        if hashlib.sha256(worker).hexdigest() != scope["worker_sha256"]:
            raise ValueError("Frozen worker changed")
        if action in {"run", "stage", "publish", "append_source"}:
            if (directory / "retired.json").exists() or (directory / "retirement-intent.json").exists():
                raise ValueError("This native build is retiring or was retired; review a new task ID")
            _, server = self._scope(
                scope["server_id"], scope["image_asset_id"], scope["task_id"], scope["python"],
                review=(scope, server), refresh=action in {"stage", "append_source", "publish"},
            )
        if action == "run":
            guest = (directory / "guest.py").read_bytes()
            if hashlib.sha256(guest).hexdigest() != scope["guest_sha256"]:
                raise ValueError("Frozen build recipe changed")
            data["guest"] = base64.b64encode(guest).decode()
        dispatch = self.transport.exchange if exchange is None else exchange
        result = dispatch(
            server,
            ["python3", "-I", "-B", "-c", worker.decode()],
            {"action": action, "scope": scope, **data},
            timeout=1830 if action == "run" else 60,
        )
        if result.get("ok") is not True:
            raise ValueError(result.get("error", "Native build node protocol failed"))
        return result["value"]

    def stage(self, plan, source_dir=None):
        """Return only the three digest-keyed archive destinations and verified cache hits."""
        value = self._call(plan, "stage")
        archives = value["archives"]
        if len(archives) != len(plan["archives"]):
            raise ValueError("Node staging manifest differs from the reviewed sources")
        for expected, row in zip(plan["archives"], archives, strict=True):
            offset = row.get("uploaded_bytes")
            if (
                any(row.get(k) != v for k, v in expected.items())
                or type(row.get("present")) is not bool
                or type(offset) is not int
                or not 0 <= offset <= expected["size_bytes"]
                or (offset == 0 and row.get("uploaded_sha256") is not None)
                or (offset and not re.fullmatch("[a-f0-9]{64}", str(row.get("uploaded_sha256"))))
            ):
                raise ValueError("Node staging manifest differs from the reviewed sources")
        self._record_materials(plan, value["layout"])
        if source_dir is not None:
            for row in archives:
                if row["present"]:
                    continue
                self._upload_source(plan, row, source_dir)
                self.publish(plan, row["key"])
            return self.stage(plan)
        return value

    def _upload_source(self, plan, row, source_dir):
        local = Path(source_dir).absolute() / (row["key"] + "-" + row["commit"] + ".tar.gz")
        original = native_build_worker.regular(local, 192 * native_build_worker.MIB)
        with local.open("rb") as stream:
            if original.st_size != row["size_bytes"] or not os.path.samestat(original, os.fstat(stream.fileno())):
                raise ValueError("Owner source file differs from the reviewed material")
            chunks = verified_chunks(stream, row)
            offset = row["uploaded_bytes"]
            with self.transport.source_upload(plan["task_id"], row["key"], len(chunks)) as exchange:
                for expected in chunks:
                    block = stream.read(min(native_build_worker.MIB, row["size_bytes"] - offset))
                    if hashlib.sha256(block).digest() != expected:
                        raise ValueError("Owner source chunk changed during upload")
                    reply = self._call(
                        plan, "append_source", exchange=exchange, key=row["key"], offset=offset,
                        block=base64.b64encode(block).decode(),
                    )
                    offset += len(block)
                    if type(reply.get("offset")) is not int or reply["offset"] != offset:
                        raise ValueError("Native source upload offset differs")

    def _record_materials(self, plan, layout):
        if layout["scope_sha256"] != native_build_worker.sha(native_build_worker.canonical(plan)):
            raise ValueError("Native material receipt differs from the reviewed scope")
        atomic_json(self.directory(plan["task_id"]) / "materials.json", layout)

    def publish(self, plan, key):
        """Verify an upload and atomically register the exact archive on this node."""
        if key not in {r["key"] for r in plan["archives"]}:
            raise ValueError("Unregistered source key")
        value = self._call(plan, "publish", key=key)
        self._record_materials(plan, value["layout"])
        return value

    def _settle(self, plan, action):
        value = self._call(plan, action)
        if value.get("status") == "running" and value.get("task_id") == plan["task_id"]:
            return value
        expected = native_build_worker.sha(native_build_worker.canonical(plan))
        if (
            value.get("scope_sha256") != expected
            or value.get("evidence_scope") != "cpu_native_build_and_import"
            or value.get("gpu_execution") is not False
            or value.get("status") not in {"interrupted", "failed", "completed"}
            or value.get("cleanup") != {"container_absent": True, "workspace_absent": True}
            or value.get("source_sha256") != {r["key"]: r["sha256"] for r in plan["archives"]}
            or any(
                value.get(k) != plan[k]
                for k in (
                    "task_id",
                    "image_id",
                    "executor_epoch",
                    "node_identity",
                    "owner_namespace",
                )
            )
        ):
            raise ValueError("Native build receipt differs from the reviewed execution")
        atomic_json(self.directory(plan["task_id"]) / "receipt.json", value)
        return value

    def run(self, plan):
        if not (self.directory(plan["task_id"]) / "materials.json").is_file():
            self.stage(plan)
        return self._settle(plan, "run")

    def recover(self, plan):
        return self._settle(plan, "recover")

    def retire(self, plan):
        # Different jobs may own the containing directories and the final
        # archives. Finish every authorized archive release before the parents.
        self._retire_locked(plan, defer_directories=True)
        pending = []
        builds = self.directory(plan["task_id"]).parent
        for intent in sorted(builds.glob("*/retirement-intent.json")):
            task_id = intent.parent.name
            if task_id == plan["task_id"] or not re.fullmatch("[a-f0-9]{32}", task_id):
                continue
            peer = self.load(task_id)
            if peer.get("task_id") == task_id and native_build_worker.same_cache(plan, peer):
                pending.append(peer)
                self._retire_locked(peer, defer_directories=True)
        for peer in pending:
            self._retire_locked(peer)
        return self._retire_locked(plan)

    def _retire_locked(self, plan, *, defer_directories=False):
        directory = self.directory(plan["task_id"])
        with closing(sqlite3.connect(directory / "owner.lock.sqlite3", timeout=60)) as lock:
            lock.execute("BEGIN IMMEDIATE")
            return self._retire_one(plan, defer_directories)

    def _retire_one(self, plan, defer_directories):
        directory = self.directory(plan["task_id"])
        if self.load(plan["task_id"]) != plan:
            raise ValueError("Presented plan differs from the reviewed native build")
        archived = directory / "retired.json"
        intent = directory / "retirement-intent.json"
        if archived.is_file():
            value = json.loads(archived.read_bytes())
            if value.get("retired") is not True or value.get("task_id") != plan["task_id"]:
                raise ValueError("Local retirement evidence differs")
            if not value.get("shared_cleanup_pending"):
                intent.unlink(missing_ok=True)
                return value
        record = directory / "receipt.json"
        if not record.is_file():
            self.recover(plan)
        receipt = json.loads(record.read_bytes())
        if receipt["status"] == "completed":
            for row in receipt["artifacts"]:
                path = self.layout.path(directory / "artifacts" / row["name"])
                if (
                    not re.fullmatch(native_build_worker.FILE_PATTERN, row["name"])
                    or native_build_worker.checksum(path) != row["sha256"]
                ):
                    raise ValueError(
                        "Export the reviewed artifacts before retiring the original run"
                    )
        layout = json.loads((directory / "materials.json").read_bytes())
        checksum = native_build_worker.sha(native_build_worker.canonical(receipt))
        request = {"layout": layout, "receipt_sha256": checksum}
        if layout.get("shared_cleanup_version") == 1:
            claim = {"scope_sha256": native_build_worker.sha(native_build_worker.canonical(plan)),
                     "layout_sha256": native_build_worker.sha(native_build_worker.canonical(layout)),
                     "receipt_sha256": checksum}
            if intent.exists() and json.loads(intent.read_bytes()) != claim:
                raise ValueError("Pending shared cleanup differs from the archived native materials")
            atomic_json(intent, claim)
            request["reconcile_shared"] = True
            request["defer_shared_directories"] = defer_directories
        result = self._call(plan, "retire", **request)
        if result.get("retired") is not True or result.get("task_id") != plan["task_id"]:
            raise ValueError("Node retirement was not confirmed")
        atomic_json(directory / "retired.json", result)
        if not result.get("shared_cleanup_pending"):
            intent.unlink(missing_ok=True)
        return result

    def export(self, plan, *, remove_remote=False):
        receipt = self.recover(plan)
        if receipt["status"] != "completed":
            raise ValueError("Only a completed native build can export artifacts")
        rows = receipt["artifacts"]
        if (not isinstance(rows, list) or len(rows) != 2
                or not all(isinstance(row, dict) and isinstance(row.get("name"), str)
                           and re.fullmatch(native_build_worker.FILE_PATTERN, row["name"])
                           and type(row.get("size_bytes")) is int and 0 < row["size_bytes"] <= 96 * 1024**2 for row in rows)
                or len({r["name"] for r in rows}) != 2 or not any(r["name"] == "libasio.so" for r in rows)):
            raise ValueError("Expected the two distinct reviewed native build artifacts")
        dest = self.directory(plan["task_id"]) / "artifacts"
        dest.mkdir(mode=0o700, exist_ok=True)
        if dest.is_symlink() or dest.resolve() != dest:
            raise ValueError("Unsafe artifact destination")
        verified = {}
        for row in rows:
            path = self.layout.path(dest / row["name"])
            if path.is_file() and native_build_worker.checksum(path) == row["sha256"]:
                verify_exported_elf(path, row)
            else:
                import tempfile

                with tempfile.NamedTemporaryFile(dir=dest, delete=False) as f:
                    partial = Path(f.name)
                try:
                    with partial.open("wb") as stream:
                        while stream.tell() < row["size_bytes"]:
                            reply = self._call(plan, "read", name=row["name"], offset=stream.tell())
                            block = base64.b64decode(reply["block"], validate=True)
                            if len(block) != min(1024**2, row["size_bytes"] - stream.tell()):
                                raise ValueError("Truncated artifact chunk")
                            stream.write(block)
                    verify_exported_elf(partial, row)
                    partial.replace(path)
                finally:
                    partial.unlink(missing_ok=True)
            verified[row["name"]] = row["sha256"]
        removed = self._call(plan, "purge", verified=verified) if remove_remote else {}
        return {"path": str(dest), "verified": verified, **removed}


def main(argv=None):
    parser = argparse.ArgumentParser(description="Owner-managed offline native dependency build")
    parser.add_argument("--root", required=True, type=Path)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("plan", "stage", "run", "recover", "export", "publish", "retire", "status"):
        p = sub.add_parser(action)
        p.add_argument("--task-id", required=True)
        if action == "plan":
            p.add_argument("--server-id", required=True)
            p.add_argument("--image-asset-id", required=True)
            p.add_argument("--python", default="/usr/bin/python3")
        if action == "export":
            p.add_argument("--remove-remote", action="store_true")
        if action == "stage":
            p.add_argument(
                "--source-dir",
                type=Path,
                help="Upload missing pinned upstream archives from this local directory",
            )
        if action == "publish":
            p.add_argument(
                "--key", required=True, choices=["mooncake", "pybind11", "yalantinglibs"]
            )
    options = parser.parse_args(argv)
    svc = NativeBuild(options.root)
    if options.action == "plan":
        result = svc.plan(
            server_id=options.server_id,
            image_asset_id=options.image_asset_id,
            task_id=options.task_id,
            python=options.python,
        )
    else:
        plan = svc.load(options.task_id)
        if options.action == "export":
            result = svc.export(plan, remove_remote=options.remove_remote)
        elif options.action == "publish":
            result = svc.publish(plan, options.key)
        elif options.action == "stage":
            result = svc.stage(plan, source_dir=options.source_dir)
        else:
            result = getattr(svc, options.action)(plan)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
