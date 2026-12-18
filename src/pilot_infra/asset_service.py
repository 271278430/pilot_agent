"""Node asset registration, persistent preparation and compatibility projection."""

import json
import math
import re
import time
import uuid
from contextlib import contextmanager, nullcontext
from pathlib import Path

from .fleet_contracts import (
    AssetAction,
    AssetSave,
    ExecutorInspect,
    ExecutorUpdate,
    RegistrationRetirement,
    RegistrationRetirementReview,
    StackSave,
)
from .fleet_transport import FleetTransport
from .resource_registry import ResourceRegistry
from .stack_catalog import select_stacks
from .store import InfraStore, digest


def validated_runtime_fingerprint(value, image_digest):
    """Expose only a well-formed digest bound to this exact image ID."""
    if (not isinstance(value, dict)
            or set(value) != {"schema_version", "image_digest", "runtime_sha256"}
            or type(value.get("schema_version")) is not int or value["schema_version"] != 1
            or not isinstance(image_digest, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", image_digest)
            or value.get("image_digest") != image_digest
            or not isinstance(value.get("runtime_sha256"), str)
            or not re.fullmatch(r"[a-f0-9]{64}", value["runtime_sha256"])):
        return None
    return {"schema_version": 1, "image_digest": image_digest, "runtime_sha256": value["runtime_sha256"]}


def model_retry_hint(node):
    if not isinstance(node, dict) or node.get("error_type") != "HTTPError":
        return None
    hint = node.get("source_retry")
    if hint is None and isinstance(node.get("error"), str):
        status = re.match(r"HTTP Error (429|503):", node["error"])
        if status:
            return {"http_status": int(status[1])}
    if not isinstance(hint, dict) or type(hint.get("http_status")) is not int or hint["http_status"] not in (429, 503):
        return None
    when = hint.get("not_before_epoch")
    timing = {"not_before_epoch": when} if type(when) is int and 0 <= when <= 253402300799 else {}
    return {"http_status": hint["http_status"], **timing}


def check_package_limits(probe, material):
    from .fleet_worker import DEFAULT_PACKAGE_FILE_BYTES, DEFAULT_PACKAGE_FILES, package_bounds

    cap, files, file_bytes = package_bounds(material)
    if probe.get("fixed_runtime_packages") != 1:
        raise ValueError("节点执行器需升级后才能准备固定运行依赖")
    if material.get("include_wheel_records") and probe.get("filtered_wheel_records") != 1:
        raise ValueError("节点执行器需升级后才能生成已选文件的wheel安装清单")
    # The first package-capable worker did not advertise its limits.
    limits = probe.get("runtime_package_limits", {"bytes": 96 * 1024**2, "entries": 100})
    if (not isinstance(limits, dict) or type(limits.get("bytes")) is not int or type(limits.get("entries")) is not int
            or cap > limits["bytes"] or len(material["entries"]) > limits["entries"]):
        raise ValueError("固定运行依赖超过节点执行器支持的大小或条目上限")
    for name, requested, legacy in (("files", files, DEFAULT_PACKAGE_FILES),
                                    ("file_bytes", file_bytes, DEFAULT_PACKAGE_FILE_BYTES)):
        if name not in limits and requested == legacy:
            continue
        if type(limits.get(name)) is not int or limits[name] < requested:
            raise ValueError("节点执行器不支持指定的解包文件数或单文件限额")


class AssetService:
    def __init__(self, root, transport=None):
        self.root = Path(root).resolve()
        self.registry = ResourceRegistry(root)
        self.transport = transport or FleetTransport(root)
        with self.registry.db() as db:
            db.executescript("""CREATE TABLE IF NOT EXISTS fleet_assets(id TEXT PRIMARY KEY,revision INTEGER,data TEXT);
            CREATE TABLE IF NOT EXISTS fleet_stacks(id TEXT PRIMARY KEY,revision INTEGER,data TEXT);
            CREATE TABLE IF NOT EXISTS fleet_executors(server_id TEXT PRIMARY KEY,data TEXT);
            CREATE TABLE IF NOT EXISTS fleet_operations(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,asset_id TEXT,data TEXT);
            CREATE TABLE IF NOT EXISTS fleet_reviews(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,root_session TEXT,data TEXT);""")
            db.execute(
                "CREATE TABLE IF NOT EXISTS fleet_proposals(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,root_session TEXT,data TEXT)"
            )

    def executor(self, server_id, cleanup=False):
        with self.registry.db() as db:
            row = db.execute(
                "SELECT data FROM fleet_executors WHERE server_id=?", (server_id,)
            ).fetchone()
        if not row:
            raise ValueError("该服务器尚未配置持久执行器")
        value = json.loads(row[0])
        server = self.registry.get(server_id)
        if not cleanup and (
            value["server_revision"] != server["revision"]
            or not value["enabled"]
            or not server["enabled"]
        ):
            raise ValueError("执行器配置已失效或停用，请重新核验")
        return value

    def require_reviewed_executor(self, server_id, reviewed):
        current = self.executor(server_id)
        if (current.get("configuring") or (current.get("cleanup") or {}).get("status") in {"archiving", "running", "unknown"}
                or not isinstance(reviewed, dict) or (current | {"cleanup": None}) != (reviewed | {"cleanup": None})):
            raise ValueError("节点执行器与审阅记录不一致，请重新审阅任务")
        return current

    def executors(self):
        with self.registry.db() as db:
            return [json.loads(row[0]) for row in db.execute("SELECT data FROM fleet_executors")]

    def operation_rows(self):
        with self.registry.db() as db:
            return [
                json.loads(r[0])
                for r in db.execute("SELECT data FROM fleet_operations ORDER BY rowid DESC")
            ]

    def has_unsettled_work(self):
        with self.registry.db() as db:
            row = db.execute("""
                SELECT EXISTS (
                    SELECT 1 FROM fleet_operations
                    WHERE json_extract(data, '$.status') IN ('submitted', 'running', 'unknown')
                ) OR EXISTS (
                    SELECT 1 FROM fleet_executors
                    WHERE json_extract(data, '$.configuring') = 1
                       OR json_extract(data, '$.cleanup.status') IN ('archiving', 'running', 'unknown')
                )
            """).fetchone()
        return bool(row[0])

    def historical_model_manifest(self, asset, server):
        """Read a previous model verification for planning after temporary registration cleanup."""
        if (not server or not asset or asset.get("kind") != "model" or asset.get("status") != "registered"
                or asset.get("operation_id") or asset.get("server_id") != server["id"]):
            return None
        check = server.get("last_node_check") or {}
        source = asset.get("source") or {}
        identity = check.get("node_identity")
        if (check.get("ready") is not True or not re.fullmatch("[a-f0-9]{64}", str(identity))
                or source.get("kind") != "existing" or not isinstance(source.get("location"), str)
                or not source["location"] or type(asset.get("revision")) is not int):
            return None
        with self.registry.db() as db:
            row = db.execute("""
                SELECT id, json_extract(data,'$.node.result.manifest') FROM fleet_operations
                WHERE asset_id=? AND json_extract(data,'$.server_id')=? AND json_extract(data,'$.revision')=?
                  AND json_extract(data,'$.status')='completed' AND json_extract(data,'$.executor_snapshot.node_identity')=?
                  AND json_extract(data,'$.node.result.path')=? AND json_type(data,'$.node.result.manifest')='object'
                ORDER BY rowid DESC LIMIT 1""",
                (asset["asset_id"], server["id"], asset["revision"], identity, source["location"])).fetchone()
        if not row or not re.fullmatch("[a-f0-9]{32}", row[0]):
            return None
        manifest = json.loads(row[1])
        files = manifest.get("files")
        if (not isinstance(manifest.get("config"), dict) or not isinstance(files, list) or not files
                or not all(isinstance(f, dict) and isinstance(f.get("path"), str)
                           and type(f.get("bytes")) is int and f["bytes"] >= 0 for f in files)
                or manifest.get("digest") != digest(files)):
            return None
        return row[0], {"server_id": server["id"], "manifest": manifest}

    def historical_gpu_image_probe(self, asset, server):
        """Find the latest retained single-GPU result for this node, image and Python environment."""
        from .fleet_worker import normalized_reference

        node_check = server.get("last_node_check") or {}
        node_identity = node_check.get("node_identity")
        if (asset.get("kind") != "image" or asset.get("server_id") != server["id"]
                or node_check.get("ready") is not True or not isinstance(node_identity, str)
                or not re.fullmatch("[a-f0-9]{64}", node_identity)):
            return None
        source = asset.get("source") or {}
        material = asset.get("runtime_packages")
        manifest = material.get("manifest_sha256") if isinstance(material, dict) else None
        image_id = material.get("image_id") if isinstance(material, dict) else None
        if material is not None and (not re.fullmatch("[a-f0-9]{64}", str(manifest))
                                     or not re.fullmatch("sha256:[a-f0-9]{64}", str(image_id))):
            return None
        if source.get("kind") == "existing":
            if image_id and image_id != source.get("location"):
                return None
            image_id = source.get("location")
            if not re.fullmatch("sha256:[a-f0-9]{64}", str(image_id)):
                return None
        elif source.get("kind") != "oci" or not re.fullmatch(
                r"[A-Za-z0-9./:_-]+@sha256:[a-f0-9]{64}", str(source.get("location"))):
            return None

        with self.registry.db() as db:
            row = db.execute("SELECT data FROM fleet_stacks WHERE id=?", (asset.get("stack_id"),)).fetchone()
            if not row:
                return None
            recipe = json.loads(row[0])["recipe"]
            if recipe.get("image_probe_profile") != "sglang_pd" or recipe.get("platform") != "musa":
                return None
            # Filter before reading result JSON. The fixed identity, rather than a page
            # of recent unrelated operations or the continued existence of a temporary
            # registration, determines whether a retained result can be compared.
            records = db.execute("""
                SELECT id, asset_id, json_extract(data,'$.revision') revision,
                       json_extract(data,'$.probe_gpu_id') gpu, json_extract(data,'$.node.result') result
                FROM fleet_operations
                WHERE json_extract(data,'$.status')='completed'
                  AND json_extract(data,'$.server_id')=? AND json_extract(data,'$.executor_snapshot.node_identity')=?
                  AND json_extract(data,'$.node.result.environment.probe_profile')='sglang_pd'
                  AND json_extract(data,'$.node.result.environment.probe_accelerator')='musa'
                  AND json_type(data,'$.probe_gpu_id')='integer'
                  AND json_type(data,'$.node.result.probe_gpu_id')='integer'
                  AND json_extract(data,'$.node.result.probe_gpu_id')=json_extract(data,'$.probe_gpu_id')
                  AND json_extract(data,'$.node.result.environment.runtime_packages_sha256') IS ?
                  AND (? IS NULL OR json_extract(data,'$.node.result.digest')=?)
                ORDER BY rowid DESC
            """, (server["id"], node_identity, manifest, image_id, image_id))
            for row in records:
                if not re.fullmatch("[a-f0-9]{32}", row["id"]) or not 0 <= row["gpu"] <= 127:
                    continue
                same_revision = row["asset_id"] == asset["asset_id"] and row["revision"] == asset["revision"]
                if not same_revision and not manifest:
                    continue
                result = json.loads(row["result"])
                if not re.fullmatch("sha256:[a-f0-9]{64}", str(result.get("digest"))):
                    continue
                if source["kind"] == "oci":
                    repos = result.get("repository_digests")
                    if not isinstance(repos, list) or not any(isinstance(ref, str) and
                            normalized_reference(ref) == normalized_reference(source["location"]) for ref in repos):
                        continue
                env = result["environment"]
                versions = env.get("packages")
                if ("python_path" not in env or env["python_path"] != recipe.get("python_path")
                        or not isinstance(env.get("modules"), dict) or env["modules"].get("sglang") is not True
                        or any(not isinstance(versions, dict) or versions.get(c["package"]) != c["version"]
                               for c in recipe.get("runtime_versions", []))):
                    continue
                return {"operation_id": row["id"], "probe_gpu_id": row["gpu"], "environment": env,
                        "match": "asset_revision" if same_revision else "pinned_image_and_packages"}
        return None

    @staticmethod
    def _dependent_node_tasks(db, server_id):
        found = []
        names = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table in ("build_tasks", "network_tasks", "pd_tasks"):
            if table not in names:
                continue
            for (data,) in db.execute("SELECT data FROM " + table):
                task = json.loads(data)
                if task.get("status") in {"draft", "restored"} or task.get("restored") is True:
                    continue
                if task.get("server_id") == server_id or server_id in task.get("server_ids", []):
                    found.append(task)
        return found

    @staticmethod
    def _node_has_infra_claims(db, server_id):
        for plan_json, state_json in db.execute("SELECT plan,state FROM tasks"):
            plan, state = json.loads(plan_json), json.loads(state_json)
            if plan.get("machine_id") == server_id and (
                state.get("active_job") or state.get("service_candidate")
            ):
                return True
        prefix = server_id + ":"
        return db.execute(
            "SELECT 1 FROM locks WHERE substr(resource,1,?)=? LIMIT 1", (len(prefix), prefix)
        ).fetchone() is not None

    def dependent_node_tasks(self, server_id):
        from .store import InfraStore

        with InfraStore(self.root).db() as db:
            return self._dependent_node_tasks(db, server_id)

    def inspect_executor(self, args):
        request = ExecutorInspect.model_validate(args)
        server = self.registry.get(request.server_id)
        if server["revision"] != request.expected_revision:
            raise ValueError("服务器配置版本冲突，请重新读取")
        if not server["enabled"]:
            raise ValueError("服务器已停用")
        scope = {
            "namespace": digest(str(self.root))[:12],
            "owner_namespace": digest(str(self.root)),
            "resource_owner_namespace": __import__("hashlib")
            .sha256(str(self.root).encode())
            .hexdigest(),
            "root": request.root,
            **({"image_store": request.image_store.model_dump()} if request.image_store else {}),
            "asset_root": request.asset_root
            or (request.root + "/assets" if request.root else None),
        }
        value = self.transport.inspect_storage(server, scope)
        value.update(server_revision=server["revision"], received_at=time.time())
        self.registry.node_check_result(server["id"], server["revision"], value)
        return value

    def docker_inventory(self, args):
        from .docker_inventory import image_storage, program

        server = self.registry.get(args["server_id"])
        if not server["enabled"]:
            raise ValueError("服务器已停用")
        executor = next((e for e in self.executors() if e["server_id"] == server["id"]), None)
        reply = self.transport.exchange(
            server,
            ["python3", "-B", "-c", program()],
            {
                "root": executor["root"] if executor else None,
                **({"image_store": executor["image_store"]} if executor and executor.get("image_store") else {}),
                "owner_namespace": digest(str(self.root)),
                "discover_models": args.get("discover_models") is True,
                "model_paths": [a["source"]["location"] for a in self.rows("fleet_assets")
                                if a["kind"] == "model" and a["server_id"] == server["id"]
                                and a["source"]["kind"] == "existing"] if args.get("discover_models") is True else [],
            },
        )
        if not reply["ok"]:
            raise ValueError(reply.get("error", "节点Docker访问不可用，请检查登记的Docker访问方式"))
        result = reply["value"]
        return {**result, "server_id": server["id"], "image_storage": image_storage(result, expected_store=(
            (executor or {}).get("image_store") or {}).get("sha256"))}

    def node_readiness(self, *, include_model_ids=False):
        from .fleet_transport import worker_current
        from .node_authority import allowed_operations, current_node_check

        assets, executors = self.rows("fleet_assets"), self.executors()
        result = []
        for server in self.registry.catalog():
            executor = next((e for e in executors if e["server_id"] == server["id"]), None)
            active = bool(
                executor
                and executor.get("enabled")
                and executor["server_revision"] == server["revision"]
            )
            current_check = current_node_check(server, executor if active else None, time.time())
            node_assets = [a for a in assets if a["server_id"] == server["id"]]
            ready = [a for a in node_assets if a["status"] == "ready"]
            reasons = []
            if not server["enabled"]:
                reasons.append("服务器已停用")
            if not current_check:
                reasons.append("节点目录与Docker能力需核验")
            if not active:
                reasons.append("持久执行器未启用或配置已失效")
            elif server["connection"]["transport"] != "local" and not worker_current(executor):
                reasons.append("节点执行器版本需更新；空闲后重新核验并准备")
            for kind, label in [("model", "模型"), ("image", "镜像")]:
                if not any(a["kind"] == kind for a in ready):
                    reasons.append("目标节点缺少已核验" + label)
            if server["policy"]["mode"] != "review":
                reasons.append("当前仅允许观察")
            else:
                allowed = allowed_operations(server["policy"])
                if "inference" not in allowed:
                    reasons.append("尚未允许推理部署和测试")
                if "containers" not in allowed:
                    reasons.append("尚未允许本任务容器")
            if not server["policy"]["approvable_gpu_ids"]:
                reasons.append("尚未指定可审批设备")
            result.append(
                {
                    "server_id": server["id"],
                    "executor_registered": active,
                    "operator_module_supported": self.registry.operator_registration_supported(server, executor),
                    "node_check_current": bool(current_check),
                    "ready_assets": len(ready),
                    **({"registered_model_ids": sorted(a["asset_id"] for a in node_assets if a["kind"] == "model")}
                       if include_model_ids else {}),
                    "deployment_registered": not reasons,
                    "reasons": reasons,
                }
            )
        return result

    def discover_assets(self, args):
        from .node_authority import allowed_operations
        from .resource_contracts import ObserveRequest

        node = ObserveRequest.model_validate(args).server_id
        server = self.registry.get(node)
        inventory = self.docker_inventory({"server_id": node, "discover_models": True})
        registrations = [a for a in self.rows("fleet_assets") if a["server_id"] == node]
        images = []
        for item in inventory["images"]:
            ident = item.get("Id")
            if not isinstance(ident, str) or not re.fullmatch(r"sha256:[a-f0-9]{64}", ident):
                continue
            matches = [a["asset_id"] for a in registrations if a["kind"] == "image" and
                       (a["source"]["location"] in [ident, *(item.get("RepoDigests") or [])]
                        or (a.get("prepared") or {}).get("digest") == ident)]
            images.append({"image_id": ident, "bytes": item["Size"], "registrations": matches,
                           "running_containers": sum(c["state"] == "running" and c["image"] == ident
                                                     for c in inventory["containers"])})
        return {"server_id": node, "mode": server["policy"]["mode"],
                "allowed_operations": sorted(allowed_operations(server["policy"])) if server["policy"]["mode"] == "review" else [],
                "image_storage": inventory.get("image_storage"),
                "images": images, "inventory_truncated": inventory["truncated"],
                "model_candidates": [{"candidate_id": m["candidate_id"], "label": m["label"]}
                                     for m in inventory["model_directories"]],
                "model_paths_truncated": inventory["model_paths_truncated"],
                "registered_models": [{k: a[k] for k in ("asset_id", "label", "revision", "status")}
                                      for a in registrations if a["kind"] == "model"]}

    def configure_executor(self, args):
        request = ExecutorUpdate.model_validate(args)
        server = self.registry.get(request.server_id)
        if not request.enabled:
            with self.registry.db() as db:
                db.execute("BEGIN IMMEDIATE")
                previous = db.execute(
                    "SELECT data FROM fleet_executors WHERE server_id=?", (server["id"],)
                ).fetchone()
                if request.expected_revision != server["revision"]:
                    raise ValueError("服务器配置版本冲突")
                if not previous:
                    raise ValueError("首次配置请启用并核验节点执行器")
                value = json.loads(previous[0])
                if value.get("cleanup", {}).get("status") in {"archiving", "running", "unknown"}:
                    raise ValueError("节点清理尚未结算，不能变更执行器")
                if request.root != value["root"]:
                    raise ValueError("停用时保留原执行根；迁移目录需要重新启用核验")
                if request.asset_root and request.asset_root != value.get(
                    "asset_root", value["root"] + "/assets"
                ):
                    raise ValueError("停用时保留原资源目录")
                value.update(enabled=False, configuring=False)
                db.execute(
                    "UPDATE fleet_executors SET data=? WHERE server_id=?",
                    (json.dumps(value), server["id"]),
                )
            return value
        from .store import InfraStore

        active_tasks = [
            t
            for t in InfraStore(self.root).list()
            if t["plan"]["machine_id"] == server["id"]
            and (t["state"].get("active_job") or t["state"].get("service_candidate"))
        ]
        active_assets = [
            o
            for o in self.operation_rows()
            if o["server_id"] == server["id"] and o["status"] in {"submitted", "running", "unknown"}
        ]
        if active_tasks or active_assets or self.dependent_node_tasks(server["id"]):
            raise ValueError("节点有未结算任务或资产操作，先核对并停止自有操作再配置执行器")
        if request.expected_revision != server["revision"]:
            raise ValueError("服务器配置版本冲突")
        if not (server.get("last_connection_test") or {}).get("ready"):
            raise ValueError("先核验当前服务器接入")
        storage = self.inspect_executor(request.model_dump(exclude={"enabled"}))
        if not storage["ready"]:
            raise ValueError("节点准备条件未满足：" + "; ".join(storage["reasons"]))
        if request.image_store and not re.fullmatch(r"[0-9a-f]{64}", str(storage.get("image_store_sha256"))):
            raise ValueError("未获得独立镜像存储身份")
        observation = self.transport.transport.observe(server)
        value = {
            "server_id": server["id"],
            "cuda_runtime": storage.get("cuda_runtime"),
            "server_revision": server["revision"],
            "root": request.root,
            **({"image_store": {**request.image_store.model_dump(), "sha256": storage["image_store_sha256"],
                                "owner_namespace": digest(str(self.root))}} if request.image_store else {}),
            "asset_root": request.asset_root or request.root + "/assets",
            "machine_identity": observation["identity"]["machine_fingerprint"],
            "owner_namespace": digest(str(self.root)),
            "resource_owner_namespace": __import__("hashlib")
            .sha256(str(self.root).encode())
            .hexdigest(),
            "enabled": request.enabled,
            "platform": observation["accelerator_platform"],
            "server_snapshot": server,
            "checked_at": time.time(),
            "namespace": digest(str(self.root))[:12],
            "storage_devices": {k: storage["paths"][k]["device"] for k in ("root", "asset_root")},
            "node_identity": storage.get("node_identity"),
        }
        # Reserve configuration before touching the node; a concurrent prepare
        # must see a disabled/configuring executor and cannot submit to old roots.
        with InfraStore(self.root).db() as task_db:
            task_db.execute("BEGIN IMMEDIATE")
            # Distributed admission uses this same write lock and rechecks the
            # executor under it. A check only before node inspection can miss
            # a run that claimed the node while inspection was in progress.
            if (self._dependent_node_tasks(task_db, server["id"])
                    or self._node_has_infra_claims(task_db, server["id"])):
                raise ValueError("节点有未结算任务，先核对并停止自有操作再配置执行器")
            with self.registry.db() as db:
                db.execute("BEGIN IMMEDIATE")
                previous = db.execute(
                    "SELECT data FROM fleet_executors WHERE server_id=?", (server["id"],)
                ).fetchone()
                if previous and json.loads(previous[0]).get("cleanup", {}).get("status") in {"archiving", "running", "unknown"}:
                    raise ValueError("节点清理尚未结算，不能配置执行器")
                if previous and json.loads(previous[0]).get("image_store") != value.get("image_store") and (
                    json.loads(previous[0]).get("cleanup") or {}
                ).get("status") != "completed":
                    raise ValueError("切换镜像仓前需结算原执行器，保留原存储回执")
                if any(
                    json.loads(r[0])["server_id"] == server["id"]
                    and json.loads(r[0])["status"] in {"submitted", "running", "unknown"}
                    for r in db.execute("SELECT data FROM fleet_operations")
                ):
                    raise ValueError("节点已有未结算资产操作")
                pending = {**value, "enabled": False, "configuring": True}
                db.execute(
                    "INSERT OR REPLACE INTO fleet_executors VALUES(?,?)",
                    (server["id"], json.dumps(pending)),
                )
        if request.enabled:
            value["probe"] = self.transport.bootstrap(server, value)
            if value.get("image_store") and value["probe"].get("image_store_sha256") != value["image_store"]["sha256"]:
                raise ValueError("执行器未核实同一独立镜像仓")
        with self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            current = json.loads(
                db.execute(
                    "SELECT data FROM fleet_executors WHERE server_id=?", (server["id"],)
                ).fetchone()[0]
            )
            if (
                current != pending
                or self.registry.get(server["id"])["revision"] != server["revision"]
            ):
                raise ValueError("执行器或接入在核验中发生变化，请重新核验")
            db.execute(
                "UPDATE fleet_executors SET data=? WHERE server_id=?",
                (json.dumps(value), server["id"]),
            )
        return value

    def rows(self, table):
        if table not in {"fleet_assets", "fleet_stacks"}:
            raise ValueError("Invalid registry table")
        with self.registry.db() as db:
            return [
                {**json.loads(r["data"]), "revision": r["revision"]}
                for r in db.execute("SELECT * FROM " + table + " ORDER BY id")
            ]

    def asset(self, asset_id):
        value = next((a for a in self.rows("fleet_assets") if a["asset_id"] == asset_id), None)
        if not value:
            raise ValueError("资产尚未登记")
        return value

    def save(self, args, proposal_id=None):
        request = AssetSave.model_validate(args)
        self.require_not_in_use(request.asset_id)
        legacy = self.root / ".local/infra-assets.json"
        if legacy.is_file():
            values = json.loads(legacy.read_text())
            if request.asset_id in {
                a["id"] for key in ["models", "images"] for a in values.get(key, [])
            }:
                raise ValueError("资产ID与现有资产冲突，请使用新的节点资产ID")
        # Registration records an intended source. The live worker and its
        # current authority are checked when preparation is requested.
        self.registry.get(request.server_id)
        with self.idle_assets([request.asset_id]), self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            self.require_available_registration(db, "asset", request.asset_id)
            if request.stack_id and not db.execute("SELECT 1 FROM fleet_stacks WHERE id=?", (request.stack_id,)).fetchone():
                raise ValueError("先登记该兼容栈配方")
            old = db.execute(
                "SELECT * FROM fleet_assets WHERE id=?", (request.asset_id,)
            ).fetchone()
            if request.expected_revision != (old["revision"] if old else 0):
                raise ValueError("资产版本冲突，请刷新")
            if old and json.loads(old["data"]).get("operation_id"):
                raise ValueError("先结算原资产准备操作")
            value = {
                **request.model_dump(),
                "status": "registered",
                "prepared": None,
                "operation_id": None,
            }
            db.execute(
                "INSERT OR REPLACE INTO fleet_assets VALUES(?,?,?)",
                (request.asset_id, request.expected_revision + 1, json.dumps(value)),
            )
            if request.stack_id:
                db.execute("""UPDATE fleet_proposals SET data=json_set(data,'$.shared',json('true'))
                    WHERE json_extract(data,'$.experiment')=1 AND json_extract(data,'$.status')='registered'
                      AND json_extract(data,'$.kind')='stack' AND json_extract(data,'$.payload.recipe.id')=?
                      AND NOT EXISTS (SELECT 1 FROM fleet_proposals p WHERE p.id=? AND p.root_session=fleet_proposals.root_session
                        AND json_extract(p.data,'$.experiment')=1 AND json_extract(p.data,'$.status')='registering')""",
                           (request.stack_id, proposal_id))
            if proposal_id:
                self.finish_proposal(
                    db, proposal_id, {**value, "revision": request.expected_revision + 1}
                )
        return self.asset(request.asset_id)

    @staticmethod
    def _require_not_in_use(db, asset_id):
        for row in db.execute("SELECT plan,state FROM tasks"):
            plan, state = json.loads(row[0]), json.loads(row[1])
            if asset_id in {plan["model_asset"], plan["image_asset"]} and (
                state.get("active_job") or state.get("service_candidate") or state["status"] == "running"
            ):
                raise ValueError("资产被活动任务使用，请先停止任务的自有服务")
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "pd_tasks" in tables:
            rehearsing = InfraStore.unsettled_rehearsal_tasks(db)
            for (data,) in db.execute("SELECT data FROM pd_tasks"):
                task = json.loads(data)
                if task.get("id") not in rehearsing and (
                    task.get("status") == "draft"
                    or task.get("status") in {"stopped", "failed"} and task.get("restored") is True
                ):
                    continue
                if any(asset_id in {node.get("model_asset"), node.get("image_asset")}
                       for node in task["plan"]["nodes"]):
                    raise ValueError("资产被未清理的跨机任务使用，请先确认两节点已恢复")

    def require_not_in_use(self, asset_id):
        from .store import InfraStore

        with InfraStore(self.root).db() as db:
            self._require_not_in_use(db, asset_id)

    @contextmanager
    def idle_assets(self, asset_ids=(), stack_id=None):
        """Serialize asset edits with the task's transaction that claims execution."""
        from .store import InfraStore

        with InfraStore(self.root).db() as db:
            db.execute("BEGIN IMMEDIATE")
            affected = set(asset_ids)
            if stack_id:
                affected.update(a["asset_id"] for a in self.rows("fleet_assets") if a.get("stack_id") == stack_id)
            for asset_id in affected:
                self._require_not_in_use(db, asset_id)
            yield

    def save_stack(self, args, proposal_id=None):
        request = StackSave.model_validate(args)
        with self.idle_assets(stack_id=request.recipe.id), self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            self.require_available_registration(db, "stack", request.recipe.id)
            old = db.execute(
                "SELECT revision FROM fleet_stacks WHERE id=?", (request.recipe.id,)
            ).fetchone()
            if request.expected_revision != (old[0] if old else 0):
                raise ValueError("栈配方版本冲突")
            value = {"recipe": request.recipe.model_dump(), "runtime_receipts": []}
            db.execute(
                "INSERT OR REPLACE INTO fleet_stacks VALUES(?,?,?)",
                (request.recipe.id, request.expected_revision + 1, json.dumps(value)),
            )
            if proposal_id:
                self.finish_proposal(db, proposal_id, value)
        return value

    def operation(self, operation_id):
        with self.registry.db() as db:
            row = db.execute(
                "SELECT data FROM fleet_operations WHERE id=?", (operation_id,)
            ).fetchone()
        if not row:
            raise ValueError("未知资产操作")
        return json.loads(row[0])

    @staticmethod
    def transfer_allowed(server, asset, request):
        from .node_authority import allowed_operations

        return (request.probe_gpu_id is None and request.acquisition == "prefer_local" and asset["source"]["kind"] != "existing"
                and "downloads" in allowed_operations(server["policy"])
                and asset["max_bytes"] <= server["policy"]["max_disk_gib"] * 1024**3)

    @staticmethod
    def gpu_probe_scope(server, asset, recipe, gpu_id):
        from .node_authority import require_operation

        require_operation(server, "inference")
        require_operation(server, "containers")
        if (asset["kind"] != "image" or recipe.get("image_probe_profile") != "sglang_pd"
                or recipe.get("platform") != "musa" or recipe.get("engine") != "sglang"):
            raise ValueError("单卡入口检查需要本节点的 MUSA SGLang PD 镜像")
        if gpu_id not in server["policy"]["approvable_gpu_ids"]:
            raise ValueError("单卡入口检查超出节点可审批 GPU 范围")
        return {"id": gpu_id, "device_templates": recipe["device_templates"],
                "shared_devices": recipe.get("shared_devices", [])}

    @contextmanager
    def asset_transaction(self, store=None):
        # Asset state and device claims must commit together, including after a
        # Host restart. Take the task database first, as in executor cleanup.
        from .store import InfraStore

        with (store or InfraStore(self.root)).db() as db:
            db.execute("ATTACH DATABASE ? AS registry", (str(self.registry.path),))
            db.execute("BEGIN IMMEDIATE")
            yield db

    def image_probe_model(self, request, image, stack, db=None):
        if not request.probe_model_asset_id:
            return None
        if image["kind"] != "image" or stack.get("image_probe_profile") != "sglang_pd":
            raise ValueError("模型类导入检查需要 SGLang PD 镜像配方")
        with (nullcontext(db) if db is not None else self.registry.db()) as connection:
            row = connection.execute("SELECT data,revision FROM fleet_assets WHERE id=?", (request.probe_model_asset_id,)).fetchone()
        if not row:
            raise ValueError("模型资产尚未登记")
        model = {**json.loads(row[0]), "revision": row[1]}
        manifest = (model.get("prepared") or {}).get("manifest") or {}
        config = manifest.get("config") or {}
        architectures = config.get("architectures")
        if (model["kind"] != "model" or model.get("server_id") != image["server_id"]
                or model.get("status") != "ready" or model.get("operation_id")
                or config.get("model_type") not in stack.get("model_types", [])
                or not re.fullmatch(r"[a-f0-9]{64}", str(manifest.get("digest")))
                or not isinstance(architectures, list) or not 1 <= len(architectures) <= 8
                or any(not isinstance(name, str) or not re.fullmatch("[A-Za-z][A-Za-z0-9_]{0,119}", name)
                       for name in architectures) or len(set(architectures)) != len(architectures)):
            raise ValueError("模型类导入检查需要本节点已核验的兼容模型、清单及架构名称")
        return {"asset_id": model["asset_id"], "revision": model["revision"],
                "manifest_digest": manifest["digest"], "architectures": architectures}

    def prepare(self, args, root_session=None, expected_stack_digest=None, reviewed_server_revision=None,
                reviewed_probe_model=None):
        request = AssetAction.model_validate(args)
        owner_preparation = root_session is None
        root_session = root_session or ""
        request_digest = digest(request.model_dump(exclude_none=True))
        compatible_digests = {request_digest}
        if request.probe_gpu_id is None and request.acquisition == "prefer_local":
            compatible_digests.add(digest(request.model_dump(exclude={"acquisition"}, exclude_none=True)))
        asset = self.asset(request.asset_id)
        self.require_not_in_use(request.asset_id)
        if asset["revision"] != request.expected_revision:
            raise ValueError("资产版本已变化")
        executor = self.executor(asset["server_id"])
        server = self.registry.get(asset["server_id"])
        from .node_authority import require_operation

        require_operation(server, "assets")
        if reviewed_server_revision is not None and server["revision"] != reviewed_server_revision:
            raise ValueError("节点权限在审批后发生变化，请重新审阅")
        if asset["kind"] == "image":
            require_operation(server, "containers")
        elif request.probe_model_asset_id is not None:
            raise ValueError("模型类导入检查只适用于镜像资产")
        allow_download = self.transfer_allowed(server, asset, request)
        with self.registry.db() as db:
            existing = db.execute(
                "SELECT data FROM fleet_operations WHERE request_id=?", (request.request_id,)
            ).fetchone()
        if existing:
            value = json.loads(existing[0])
            if value["request_digest"] not in compatible_digests or value.get("root_session", "") != root_session:
                raise ValueError("操作ID冲突")
            return value
        if asset["operation_id"]:
            raise ValueError("先核对原准备操作，禁止重放")
        # Connection/identity preflight has no external effect. Do it before
        # claiming a persistent mutation so an unreachable node is retryable.
        probe = self.transport.call(server, executor, "probe", {})
        if executor.get("image_store") and probe.get("image_store_sha256") != executor["image_store"]["sha256"]:
            raise ValueError("Registered dedicated store changed before preparation")
        gpu_scope = None
        if request.probe_gpu_id is not None:
            from .resource_assessment import check_gpu_occupancy

            if probe.get("musa_pd_device_probe") != 1:
                raise ValueError("节点执行器需升级后才能执行单卡入口检查")
            recipe = next((s["recipe"] for s in self.rows("fleet_stacks")
                           if s["recipe"]["id"] == asset.get("stack_id")), {})
            gpu_scope = self.gpu_probe_scope(server, asset, recipe, request.probe_gpu_id)
            observation = self.transport.transport.observe(server)
            if (observation.get("scope") != "whole-machine" or observation.get("accelerator_platform") != "musa"
                    or (observation.get("identity") or {}).get("machine_fingerprint") != executor["machine_identity"]):
                raise ValueError("单卡入口检查需要相同节点的 MUSA 整机观测")
            check_gpu_occupancy(observation, [request.probe_gpu_id])
        if asset.get("runtime_packages"):
            check_package_limits(probe, asset["runtime_packages"])
        if asset["source"]["kind"] != "existing":
            if probe.get("local_asset_reuse") != 1:
                raise ValueError("节点执行器需升级后才能按本地优先策略核验资产")
        probe_python_path, probe_profile, probe_model = None, "standard", None
        with self.asset_transaction() as db:
            self._require_not_in_use(db, request.asset_id)
            latest = db.execute(
                "SELECT revision,data FROM fleet_assets WHERE id=?", (request.asset_id,)
            ).fetchone()
            if not latest or latest["revision"] != request.expected_revision or json.loads(latest["data"]).get(
                "operation_id"
            ):
                raise ValueError("资产在预检期间变化或原操作未结算")
            if self.registry.get(server["id"])["revision"] != server["revision"]:
                raise ValueError("权限或连接在预检期间变化")
            latest_executor = db.execute(
                "SELECT data FROM fleet_executors WHERE server_id=?", (server["id"],)
            ).fetchone()
            if not latest_executor or json.loads(latest_executor[0]) != executor:
                raise ValueError("执行器在预检期间变化，请重新核验")
            old = db.execute(
                "SELECT data FROM fleet_operations WHERE request_id=?", (request.request_id,)
            ).fetchone()
            if old:
                value = json.loads(old[0])
                if value["request_digest"] not in compatible_digests or value.get("root_session", "") != root_session:
                    raise ValueError("操作ID冲突")
                return value
            if asset["operation_id"]:
                raise ValueError("先核对原准备操作，禁止重放")
            if asset["kind"] == "image":
                stack = db.execute("SELECT data FROM fleet_stacks WHERE id=?", (asset["stack_id"],)).fetchone()
                if not stack:
                    raise ValueError("镜像兼容栈不存在，请重新登记")
                stack_recipe = json.loads(stack[0])["recipe"]
                probe_model = self.image_probe_model(request, asset, stack_recipe, db)
                if reviewed_probe_model is not None and probe_model != reviewed_probe_model:
                    raise ValueError("所选模型在审批后变化，请重新核验")
                if probe_model and probe.get("sglang_model_import_probe") != 1:
                    raise ValueError("节点执行器需更新后才能核验 SGLang 模型类")
                if gpu_scope is not None:
                    gpu_scope = self.gpu_probe_scope(server, asset, stack_recipe, request.probe_gpu_id)
                if expected_stack_digest is not None and digest(stack_recipe) != expected_stack_digest:
                    raise ValueError("镜像兼容栈已变化，请重新审批")
                probe_python_path = stack_recipe.get("python_path")
                probe_profile = stack_recipe.get("image_probe_profile", "standard")
                if asset.get("runtime_packages") and server["policy"]["max_disk_gib"] * 1024**3 < (
                        3 * asset["runtime_packages"]["max_bytes"] + 128 * 1024**2):
                    raise ValueError("运行依赖的暂存空间超过节点磁盘授权")
                if probe_profile in {"sglang_pd", "sglang_ngram", "vllm_parallel"}:
                    if probe_profile == "sglang_ngram" and (stack_recipe.get("platform") != "cuda" or stack_recipe.get("engine") != "sglang"):
                        raise ValueError("NGRAM 镜像核验需要 CUDA SGLang 兼容栈")
                    if probe_profile == "sglang_ngram" and (type(probe.get("sglang_ngram")) is not int or probe["sglang_ngram"] != 1):
                        raise ValueError("节点执行器需更新后才能核验 NGRAM 镜像")
                    if probe_profile == "vllm_parallel" and stack_recipe.get("engine") != "vllm":
                        raise ValueError("vLLM 并行参数核验需要 vLLM 镜像")
                    if probe_profile == "sglang_pd" and (stack_recipe.get("engine") != "sglang"
                            or not isinstance(stack_recipe.get("capabilities"), list)
                            or "pd" not in stack_recipe["capabilities"]):
                        raise ValueError("SGLang PD镜像核验需要声明对应引擎和PD能力")
                    require_operation(server, "containers")
                    policy = server["policy"]
                    limits = [(policy.get("max_cpu_cores"), 2), (policy.get("max_memory_gib"), 4),
                              (policy.get("max_duration_seconds"), 450 if asset.get("runtime_packages") else 180)]
                    if any(type(value) not in (int, float) or not math.isfinite(value) or value < minimum
                           for value, minimum in limits):
                        raise ValueError("完整镜像核验需要至少2核、4 GiB内存和" +
                                         str(limits[-1][1]) + "秒的节点授权")
                elif probe_profile != "standard":
                    raise ValueError("未知镜像核验方案，请重新登记兼容栈")
            op = uuid.uuid4().hex
            if gpu_scope is not None:
                key = f"{server['id']}:gpu:{request.probe_gpu_id}"
                if db.execute("SELECT 1 FROM locks WHERE resource=?", (key,)).fetchone():
                    raise ValueError("设备已由其他 Pilot 任务预留")
                db.execute("INSERT INTO locks VALUES(?,?)", (key, op))
            value = {
                "id": op,
                "asset_id": asset["asset_id"],
                "server_id": asset["server_id"],
                "request_digest": request_digest,
                "status": "submitted",
                "revision": asset["revision"],
                "root_session": root_session,
                "notified": False,
                "executor_snapshot": executor,
            }
            if gpu_scope is not None:
                value["probe_gpu_id"] = request.probe_gpu_id
                drivers = [gpu.get("driver") for gpu in observation.get("gpus", []) if gpu.get("index") == request.probe_gpu_id]
                if len(drivers) == 1 and isinstance(drivers[0], str) and re.fullmatch(r"[0-9][0-9A-Za-z.+_-]{0,39}", drivers[0]):
                    value["probe_driver"] = drivers[0]
            if request.probe_model_asset_id:
                value["probe_model_asset_id"] = request.probe_model_asset_id
            origin = self._experiment_origin(db, asset["asset_id"], asset["revision"])
            if origin and owner_preparation:
                value["owner_registration_proposal"] = origin["id"]
            if origin and probe_model and (owner_preparation or root_session == origin["root_session"]):
                target = self._experiment_origin(db, probe_model["asset_id"], probe_model["revision"])
                if target and target["root_session"] == origin["root_session"]:
                    value["probe_model_registration_proposal"] = target["id"]
            db.execute(
                "INSERT INTO fleet_operations VALUES(?,?,?,?)",
                (op, request.request_id, asset["asset_id"], json.dumps(value)),
            )
            asset.update(operation_id=op, status="preparing")
            asset.pop("revision")
            db.execute(
                "UPDATE fleet_assets SET data=? WHERE id=?", (json.dumps(asset), asset["asset_id"])
            )
        payload = {
            **asset,
            "action": "asset_prepare",
            "allow_download": allow_download,
            "asset_root": executor.get("asset_root", executor["root"] + "/assets"),
            "machine_identity": executor["machine_identity"],
            "boot_id": probe["boot_id"],
            "deadline": time.time() + server["policy"]["max_duration_seconds"],
        }
        if asset["kind"] == "image":
            if executor.get("image_store"):
                payload["image_store_sha256"] = executor["image_store"]["sha256"]
            payload["probe_python_path"] = probe_python_path
            payload["probe_profile"] = probe_profile
            if probe_model:
                payload["probe_model"] = {key: probe_model[key] for key in ("manifest_digest", "architectures")}
        if gpu_scope is not None:
            payload["probe_gpu"] = gpu_scope
        try:
            self.transport.call(
                server, executor, "submit", {"operation_id": op, "request": payload}
            )
        except Exception:
            with self.registry.db() as db:
                changed = db.execute(
                    """UPDATE fleet_operations SET data=json_set(data,'$.status','unknown') WHERE id=?
                    AND json_extract(data,'$.status')='submitted' AND json_type(data,'$.node') IS NULL""",
                    (op,),
                ).rowcount
            if changed:
                raise ValueError("提交响应丢失；核对原资产操作，不能重新提交") from None
        return self.operation(op)

    def request_prepare(self, args, root_session):
        request = AssetAction.model_validate(args)
        asset = self.asset(request.asset_id)
        if asset["revision"] != request.expected_revision or asset["operation_id"]:
            raise ValueError("资产版本变化或原操作未结算")
        server = self.registry.get(asset["server_id"])
        executor = self.executor(asset["server_id"])
        from .node_authority import require_operation

        require_operation(server, "assets")
        if asset["kind"] == "image":
            require_operation(server, "containers")
        scope = {
            "asset": asset,
            "server_revision": server["revision"],
            "executor_identity": executor["machine_identity"],
            "executor_digest": digest(executor),
            "input": request.model_dump(exclude_none=True),
            "allow_download": self.transfer_allowed(server, asset, request),
        }
        if request.probe_gpu_id is not None and asset["kind"] != "image":
            raise ValueError("单卡入口检查只适用于镜像资产")
        if request.probe_model_asset_id is not None and asset["kind"] != "image":
            raise ValueError("模型类导入检查只适用于镜像资产")
        if asset["kind"] == "image":
            stack = next((s for s in self.rows("fleet_stacks") if s["recipe"]["id"] == asset["stack_id"]), None)
            if not stack:
                raise ValueError("镜像兼容栈不存在，请重新登记")
            scope["stack_digest"] = digest(stack["recipe"])
            if request.probe_model_asset_id is not None:
                scope["probe_model"] = self.image_probe_model(request, asset, stack["recipe"])
            if request.probe_gpu_id is not None:
                self.gpu_probe_scope(server, asset, stack["recipe"], request.probe_gpu_id)
            scope["image_probe_profile"] = stack["recipe"].get("image_probe_profile", "standard")
            if scope["image_probe_profile"] in {"sglang_pd", "sglang_ngram", "vllm_parallel"}:
                scope["image_probe_limits"] = {"cpu_cores": 2, "memory_gib": 4,
                                               "duration_seconds": 420 if asset.get("runtime_packages") else 150,
                                               "gpu_count": int(request.probe_gpu_id is not None), "network": "none"}
                if request.probe_gpu_id is not None:
                    scope["image_probe_limits"]["exclusive_gpu_id"] = request.probe_gpu_id
        with self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT root_session,data FROM fleet_reviews WHERE request_id=?",
                (request.request_id,),
            ).fetchone()
            if old:
                review = json.loads(old[1])
                if old[0] != root_session or review["digest"] != digest(scope):
                    raise ValueError("资产审批请求冲突")
                return review
            current = db.execute("SELECT revision,data FROM fleet_assets WHERE id=?", (request.asset_id,)).fetchone()
            if not current or {**json.loads(current["data"]), "revision": current["revision"]} != asset:
                raise ValueError("资产版本变化或原操作未结算")
            if request.probe_model_asset_id and self.image_probe_model(request, asset, stack["recipe"], db) != scope["probe_model"]:
                raise ValueError("所选模型在审批后变化，请重新核验")
            review = {
                "id": uuid.uuid4().hex,
                "root_session": root_session,
                "digest": digest(scope),
                "scope": scope,
                "decision": None,
                "expires_at": time.time() + 600,
            }
            db.execute(
                "INSERT INTO fleet_reviews VALUES(?,?,?,?)",
                (review["id"], request.request_id, root_session, json.dumps(review)),
            )
        return review

    def decide_prepare(self, args, root_session):
        with self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT root_session,data FROM fleet_reviews WHERE id=?", (args["review_id"],)
            ).fetchone()
            if not old or old[0] != root_session:
                raise ValueError("资产审批不属于此根会话")
            review = json.loads(old[1])
            if review["digest"] != args["expected_digest"] or review["decision"]:
                raise ValueError("审批版本已变化或已结算")
            if args["decision"] not in {"allowed-once", "rejected", "cancelled", "unavailable"}:
                raise ValueError("无效审批决定")
            if time.time() >= review["expires_at"]:
                raise ValueError("资产审批已过期")
            current = self.asset(review["scope"]["asset"]["asset_id"])
            stack_changed = False
            if current["kind"] == "image":
                stack = db.execute("SELECT data FROM fleet_stacks WHERE id=?", (current["stack_id"],)).fetchone()
                stack_changed = not stack or digest(json.loads(stack[0])["recipe"]) != review["scope"].get("stack_digest")
                if args["decision"] == "allowed-once" and not stack_changed and review["scope"].get("probe_model"):
                    current_model = self.image_probe_model(AssetAction.model_validate(review["scope"]["input"]), current,
                                                          json.loads(stack[0])["recipe"], db)
                    if current_model != review["scope"]["probe_model"]:
                        raise ValueError("所选模型在审批后变化，请重新核验")
            if (
                current != review["scope"]["asset"]
                or self.registry.get(current["server_id"])["revision"]
                != review["scope"]["server_revision"]
                or digest(self.executor(current["server_id"])) != review["scope"]["executor_digest"]
                or stack_changed
            ):
                raise ValueError("源、资产或服务器版本变化，审批失效")
            review["decision"] = args["decision"]
            db.execute(
                "UPDATE fleet_reviews SET data=? WHERE id=?", (json.dumps(review), review["id"])
            )
        if review["decision"] == "allowed-once":
            operation = self.prepare(review["scope"]["input"], root_session, review["scope"].get("stack_digest"),
                                     review["scope"]["server_revision"], review["scope"].get("probe_model"))
            review.update(operation=operation, job_id=operation["id"])
            with self.registry.db() as db:
                db.execute(
                    "UPDATE fleet_reviews SET data=? WHERE id=?", (json.dumps(review), review["id"])
                )
        return review

    def monitor(self, root_session):
        result = []
        for operation in self.operation_rows():
            if operation.get("root_session") != root_session or operation.get("notified"):
                continue
            if operation["status"] in {"submitted", "running", "unknown"}:
                try:
                    operation = self.refresh(operation["id"])
                except (ValueError, OSError):
                    continue
            if operation["status"] in {"completed", "failed", "cancelled"}:
                result.append(operation)
        return result

    def notified(self, operation_id, root_session):
        with self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT data FROM fleet_operations WHERE id=?", (operation_id,)
            ).fetchone()
            if not row:
                raise ValueError("Unknown asset operation")
            operation = json.loads(row[0])
            if operation.get("root_session") != root_session:
                raise ValueError("Asset notification belongs to another root")
            operation["notified"] = True
            db.execute(
                "UPDATE fleet_operations SET data=? WHERE id=?",
                (json.dumps(operation), operation_id),
            )
        return {"notified": True}

    def refresh(self, operation_id, cancel=False, reconcile=False):
        value = self.operation(operation_id)
        if value["status"] in {"completed", "failed", "cancelled"}:
            return value
        asset = self.asset(value["asset_id"])
        executor = value.get("executor_snapshot") or self.executor(value["server_id"], cleanup=True)
        row = self.transport.call(
            executor["server_snapshot"],
            executor,
            "reconcile" if reconcile else "cancel" if cancel else "status",
            {"operation_id": operation_id},
        )
        if row["status"] == "completed" and asset["kind"] == "image" and (
            (row.get("result") or {}).get("image_store_sha256") != (executor.get("image_store") or {}).get("sha256")
        ):
            row = {**row, "status": "failed", "error": "Image preparation receipt belongs to a different store", "result": None}
        value.update(
            status=row["status"],
            node={
                k: row[k]
                for k in [
                    "result",
                    "error",
                    "error_type",
                    "progress",
                    "pid",
                    "start_ticks",
                    "boot_id",
                ]
                if k in row
            },
        )
        if row["status"] == "failed" and asset["kind"] == "model" and asset["source"]["kind"] == "huggingface":
            retry = model_retry_hint(row)
            if retry:
                value["node"]["source_retry"] = retry
        with self.asset_transaction() as db:
            latest = json.loads(
                db.execute(
                    "SELECT data FROM fleet_operations WHERE id=?", (operation_id,)
                ).fetchone()[0]
            )
            if latest["status"] in {"completed", "failed", "cancelled"}:
                return latest
            value["notified"] = latest.get("notified", False)
            db.execute(
                "UPDATE fleet_operations SET data=? WHERE id=?", (json.dumps(value), operation_id)
            )
            if row["status"] in {"completed", "failed", "cancelled"}:
                if value.get("probe_gpu_id") is not None:
                    db.execute("DELETE FROM locks WHERE resource=? AND task_id=?",
                               (f"{value['server_id']}:gpu:{value['probe_gpu_id']}", operation_id))
                current = db.execute(
                    "SELECT revision,data FROM fleet_assets WHERE id=?", (asset["asset_id"],)
                ).fetchone()
                actual = json.loads(current["data"])
                if (
                    current["revision"] == value["revision"]
                    and actual.get("operation_id") == operation_id
                ):
                    actual.update(
                        status="ready" if row["status"] == "completed" else row["status"],
                        prepared=row.get("result"),
                        operation_id=None,
                    )
                    db.execute(
                        "UPDATE fleet_assets SET data=? WHERE id=?",
                        (json.dumps(actual), asset["asset_id"]),
                    )
        return value

    def catalog(self):
        from pilot_core.resource_paths import layout

        with self.registry.db() as db:
            operations = [
                json.loads(r[0])
                for r in db.execute(
                    "SELECT data FROM fleet_operations ORDER BY rowid DESC LIMIT 50"
                )
            ]
        with self.registry.db() as db:
            proposals = [
                json.loads(r[0])
                for r in db.execute("""SELECT data FROM fleet_proposals WHERE rowid IN
                    (SELECT rowid FROM fleet_proposals ORDER BY rowid DESC LIMIT 50)
                    OR (json_extract(data,'$.experiment')=1 AND json_extract(data,'$.status')='registered') ORDER BY rowid DESC""")
            ]
        registered = self.rows("fleet_assets")
        models = {(a["asset_id"], a.get("revision")) for a in registered if a["source"]["kind"] == "huggingface"}
        for operation in operations:
            if operation.get("status") == "failed" and (operation.get("asset_id"), operation.get("revision")) in models:
                node = operation.get("node") or {}
                if retry := model_retry_hint(node):
                    node["source_retry"] = retry
        groups = {}
        for asset in registered:
            prepared = asset.get("prepared") or {}
            source = asset["source"]
            manifest = prepared.get("manifest") or {}
            verified = (manifest.get("digest") if asset["kind"] == "model" else prepared.get("digest"))
            if asset["status"] != "ready" or not re.fullmatch(r"(?:sha256:)?[a-f0-9]{64}", str(verified)):
                verified = None
            if source["kind"] == "huggingface":
                identity = {"kind": "model", "repository": source["location"], "revision": source["revision"]}
            elif source["kind"] == "oci" or asset["kind"] == "image":
                identity = {"kind": "image", "digest": source["location"]}
            elif verified:
                identity = {"kind": "model", "digest": verified}
            else:
                # A path on one host does not identify the contents at the same path on a peer.
                identity = {"kind": "model", "server_id": asset["server_id"], "asset_id": asset["asset_id"]}
            key = digest(identity)
            group = groups.setdefault(
                key, {"identity": identity, "label": asset["label"], "locations": []}
            )
            group["locations"].append(
                {
                    "asset_id": asset["asset_id"],
                    "server_id": asset["server_id"],
                    "status": asset["status"],
                    "path": prepared.get("path"),
                    "manifest_digest": manifest.get("digest"),
                    "verified_digest": verified,
                    "acquisition": prepared.get("acquisition"),
                    "owned": prepared.get("owned"),
                    "downloaded_bytes": prepared.get("downloaded_bytes"),
                }
            )
        for group in groups.values():
            checked = [v["verified_digest"] for v in group["locations"] if v["verified_digest"]]
            group["identity_consistent"] = (False if len(set(checked)) > 1 else
                                            True if len(checked) == len(group["locations"]) else None)
        readiness = self.node_readiness()
        capable = {row["server_id"] for row in readiness if row.get("operator_module_supported")}
        if capable:
            from .remote_operator import image_binding, image_matches

            rows = {(a["server_id"], a["asset_id"]): a for a in registered if not a.get("operation_id")}
            for image in self.projected()[1]:
                asset = rows.get((image["server_id"], image["id"]))
                if asset is None or image["server_id"] not in capable:
                    continue
                recipe = image_binding(image)
                if image_matches(recipe, image):
                    asset["operator_registration"] = {"expected_image_digest": image["digest"],
                                                       "expected_runtime_packages_sha256": recipe["runtime_packages_sha256"]}
        return {
            "assets": registered,
            "logical_assets": list(groups.values()),
            "stacks": self.rows("fleet_stacks"),
            "executors": self.executors(),
            "operations": operations,
            "proposals": proposals,
            "resource_paths": layout(self.root),
            "host_executor_supported": __import__("sys").platform == "linux",
            "node_readiness": readiness,
        }

    @staticmethod
    def agent_prepared(value):
        """Project runtime facts without local paths or full model metadata."""
        if not isinstance(value, dict):
            return None
        result = {}
        if isinstance(value.get("digest"), str) and re.fullmatch(r"sha256:[a-f0-9]{64}", value["digest"]):
            result["digest"] = value["digest"]
        if type(value.get("bytes")) is int and value["bytes"] >= 0:
            result["bytes"] = value["bytes"]
        if type(value.get("owned")) is bool:
            result["owned"] = value["owned"]
        if value.get("acquisition") in {"reused", "downloaded"}:
            result["acquisition"] = value["acquisition"]
        if type(value.get("downloaded_bytes")) is int and value["downloaded_bytes"] >= 0:
            result["downloaded_bytes"] = value["downloaded_bytes"]
        if isinstance(value.get("source_revision"), str) and re.fullmatch(r"[a-f0-9]{40}", value["source_revision"]):
            result["source_revision"] = value["source_revision"]
        manifest = value.get("manifest")
        if isinstance(manifest, dict):
            config = manifest.get("config") if isinstance(manifest.get("config"), dict) else {}
            quant = config.get("quantization_config")
            def safe_name(value):
                return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9_.-]{1,100}", value) else None
            result["manifest"] = {
                "digest": manifest.get("digest") if isinstance(manifest.get("digest"), str)
                          and re.fullmatch(r"[a-f0-9]{64}", manifest["digest"]) else None,
                "bytes": manifest.get("bytes") if type(manifest.get("bytes")) is int and manifest["bytes"] >= 0 else None,
                "file_count": len(manifest["files"]) if isinstance(manifest.get("files"), list) else None,
                "model_type": safe_name(config.get("model_type")),
                "quantization": safe_name(quant.get("quant_method")) if isinstance(quant, dict) else None,
            }
        environment = value.get("environment")
        if isinstance(environment, dict):
            allowed = {"modules": {"torch", "torch_musa", "torch_npu", "sglang", "vllm", "ray",
                                   "sglang_ray", "sglang_router", "mooncake"},
                       "cli_checks": {"sglang_router_help", "sglang_router_engine", "ray_start_help", "vllm_server_help",
                                      "sglang_rdma_map_source", "sglang_rdma_map_import", "sglang_server_help",
                                      "transformers_config_import", "sglang_sampling_import", "xgrammar_import",
                                      "sglang_runtime_import", "sglang_model_class_import", "sglang_calibration_hook", "sglang_ngram"}}
            result["environment"] = {
                name: {k: v for k, v in environment.get(name, {}).items()
                       if k in allowed[name] and type(v) is bool}
                for name in ("modules", "cli_checks") if isinstance(environment.get(name), dict)
            }
            if environment.get("probe_profile") in {"standard", "sglang_pd", "sglang_ngram", "vllm_parallel"}:
                result["environment"]["probe_profile"] = environment["probe_profile"]
            if (environment.get("probe_accelerator") == "musa" and type(value.get("probe_gpu_id")) is int
                    and 0 <= value["probe_gpu_id"] <= 127):
                result["probe_gpu_id"] = value["probe_gpu_id"]
                result["environment"]["probe_accelerator"] = "musa"
            diagnostics = environment.get("cli_diagnostics")
            if isinstance(diagnostics, dict):
                result["environment"]["diagnostics"] = {
                    name: {"status": item["status"], "missing_modules": [
                        module for module in (item.get("missing_modules") or [])[:3]
                        if isinstance(module, str) and re.fullmatch(r"[A-Za-z_][A-Za-z_0-9.]{0,79}", module)]}
                    for name, item in diagnostics.items() if name in allowed["cli_checks"] and isinstance(item, dict)
                    and item.get("status") in {"failed", "timeout", "not_checked", "ok", "unavailable"}
                    and isinstance(item.get("missing_modules", []), list)}
                for name, detail in result["environment"]["diagnostics"].items():
                    original = diagnostics[name]
                    for key in ("missing_distributions", "missing_libraries", "incompatible_imports"):
                        values = original.get(key)
                        if isinstance(values, list):
                            detail[key] = [v for v in values[:3] if isinstance(v, str)
                                           and re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.+-]{0,159}", v)]
                    if isinstance(original.get("exception"), str) and re.fullmatch(
                            r"[A-Za-z_][A-Za-z_0-9]{0,79}", original["exception"]):
                        detail["exception"] = original["exception"]
                    if original.get("device_unavailable") is True:
                        detail["device_unavailable"] = True
                    if original.get("device_initialization") == "musa":
                        detail["device_initialization"] = "musa"
                    if name == "sglang_model_class_import" and "loaded_kernel" in original:
                        from .fleet_worker import checked_loaded_kernel

                        overlay = re.fullmatch("[a-f0-9]{64}", str(environment.get("runtime_packages_sha256"))) is not None
                        if source := checked_loaded_kernel(original["loaded_kernel"], package_mount=overlay):
                            detail["loaded_kernel"] = source
            material = environment.get("runtime_packages_sha256")
            if isinstance(material, str) and re.fullmatch(r"[a-f0-9]{64}", material):
                result["environment"]["runtime_packages_sha256"] = material
        return result

    @classmethod
    def agent_operation(cls, value):
        result = {k: value[k] for k in ("id", "asset_id", "server_id", "status", "revision") if k in value}
        node = value.get("node")
        if isinstance(node, dict):
            visible = {}
            error_type = node.get("error_type")
            if isinstance(error_type, str) and error_type.isidentifier() and len(error_type) <= 80:
                visible["error_type"] = error_type
            if value.get("status") == "failed" and (retry := model_retry_hint(node)):
                visible["source_retry"] = retry
            progress = node.get("progress")
            if isinstance(progress, dict):
                visible["progress"] = {k: progress[k] for k in ("received_bytes", "downloaded_bytes", "expected_bytes")
                                       if type(progress.get(k)) is int and 0 <= progress[k] < 2**53}
            if "result" in node:
                visible["result"] = cls.agent_prepared(node["result"])
            result["node"] = visible
        return result

    def agent_catalog(self, root_session):
        """Allowlisted agent view; Owner catalog retains complete local records."""
        full = self.catalog()
        assets = []
        for asset in full["assets"]:
            row = {k: asset[k] for k in ("asset_id", "server_id", "kind", "label", "status", "revision",
                                         "stack_id", "max_bytes") if k in asset}
            row["source"] = {"kind": (asset.get("source") or {}).get("kind")}
            row["prepared"] = self.agent_prepared(asset.get("prepared"))
            assets.append(row)
        recipes = []
        for entry in full["stacks"]:
            recipe = entry.get("recipe") or {}
            recipes.append({"recipe": {k: recipe[k] for k in ("id", "label", "platform", "architecture",
                "engine", "model_types", "capabilities", "quantizations", "verified", "image_probe_profile") if k in recipe},
                "revision": entry.get("revision")})
        return {
            "assets": assets, "stacks": recipes,
            "executors": [{k: e[k] for k in ("server_id", "enabled", "platform") if k in e}
                          for e in full["executors"]],
            "operations": [self.agent_operation(o) for o in full["operations"]
                           if o.get("root_session") == root_session],
            "proposals": [{k: p[k] for k in ("id", "kind", "status", "digest") if k in p}
                          for p in full["proposals"] if p.get("root_session") == root_session],
            "host_executor_supported": full["host_executor_supported"],
            "node_readiness": full["node_readiness"],
        }

    def propose(self, kind, args, root_session, *, owner_draft=False):
        if not owner_draft and kind == "asset" and (args.get("source") or {}).get("kind") == "node_model":
            from .fleet_contracts import AssetProposal

            selected = AssetProposal.model_validate(args)
            inventory = self.docker_inventory({"server_id": selected.server_id, "discover_models": True})
            matches = [m for m in inventory["model_directories"] if m["candidate_id"] == selected.source.location]
            if len(matches) != 1:
                raise ValueError("节点模型目录候选已变化，请重新盘点")
            args = {**args, "source":{"kind":"existing", "location":matches[0]["path"]}}
        value = (
            AssetSave.model_validate(args).model_dump()
            if kind == "asset"
            else StackSave.model_validate(args).model_dump()
        )
        request_id = value.get("request_id") or digest(
            {"root": root_session, "kind": kind, "value": value}
        )
        if owner_draft and value["expected_revision"] != 0:
            raise ValueError("所有者登记草案需要新的登记编号和初始版本。")
        with self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT data FROM fleet_proposals WHERE request_id=?", (request_id,)
            ).fetchone()
            if old:
                proposal = json.loads(old[0])
                if proposal["root_session"] != root_session or proposal["payload"] != value:
                    raise ValueError("登记提案请求冲突")
                return proposal
            identity = value["asset_id"] if kind == "asset" else value["recipe"]["id"]
            if owner_draft:
                table = "fleet_assets" if kind == "asset" else "fleet_stacks"
                if db.execute(f"SELECT 1 FROM {table} WHERE id=?", (identity,)).fetchone():
                    raise ValueError("所有者登记草案需要新的登记编号和初始版本。")
            self.require_available_registration(db, kind, identity)
            if kind == "asset" and value.get("stack_id"):
                self.require_available_registration(db, "stack", value["stack_id"])
            proposal = {
                "id": uuid.uuid4().hex,
                "kind": kind,
                "root_session": root_session,
                "payload": value,
                "digest": digest(value),
                "status": "pending",
                **({"proposed_by": "owner"} if owner_draft else {}),
            }
            db.execute(
                "INSERT INTO fleet_proposals VALUES(?,?,?,?)",
                (proposal["id"], request_id, root_session, json.dumps(proposal)),
            )
        return proposal

    def register_proposal(self, args):
        decision = args["decision"]
        if decision not in {"register", "register_experiment", "reject"}:
            raise ValueError("无效登记决定")
        register = decision != "reject"
        experiment = decision == "register_experiment"
        with self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute(
                "SELECT data FROM fleet_proposals WHERE id=?", (args["proposal_id"],)
            ).fetchone()
            if not old:
                raise ValueError("未知登记提案")
            proposal = json.loads(old[0])
            if proposal["digest"] != args["expected_digest"]:
                raise ValueError("提案版本变化或已经结算")
            if experiment and (proposal["payload"]["expected_revision"] != 0 or not proposal["root_session"]):
                raise ValueError("实验只能以有根会话的提案首次创建登记")
            if proposal["status"] in {"registered", "registering"} and bool(proposal.get("experiment")) != experiment:
                raise ValueError("原登记决定与实验归属不一致")
            if proposal["status"] == "registered" and register:
                return proposal
            if proposal["status"] not in {"pending", "registering"}:
                raise ValueError("提案已经结算")
            if proposal["status"] == "registering" and not register:
                raise ValueError("登记正在结算，先核对原决定")
            if experiment:
                proposal["experiment"] = True
            else:
                proposal.pop("experiment", None)
            proposal["status"] = "registering" if register else "rejected"
            db.execute(
                "UPDATE fleet_proposals SET data=? WHERE id=?",
                (json.dumps(proposal), proposal["id"]),
            )
        if register:
            try:
                result = (
                    self.save(proposal["payload"], proposal_id=proposal["id"])
                    if proposal["kind"] == "asset"
                    else self.save_stack(proposal["payload"], proposal_id=proposal["id"])
                )
                proposal.update(status="registered", result=result)
            except Exception:
                with self.registry.db() as db:
                    db.execute("BEGIN IMMEDIATE")
                    current = json.loads(
                        db.execute(
                            "SELECT data FROM fleet_proposals WHERE id=?", (proposal["id"],)
                        ).fetchone()[0]
                    )
                    if current["status"] in {"registered", "retired"}:
                        return current
                    proposal["status"] = "pending"
                    db.execute(
                        "UPDATE fleet_proposals SET data=? WHERE id=?",
                        (json.dumps(proposal), proposal["id"]),
                    )
                raise
        return proposal

    @staticmethod
    def require_available_registration(db, kind, identity):
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='fleet_proposals'").fetchone():
            return
        if db.execute("""SELECT 1 FROM fleet_proposals WHERE json_extract(data,'$.status')='retired'
            AND json_extract(data,'$.kind')=? AND json_extract(data,'$.retirement.registration_id')=? LIMIT 1""",
                      (kind, identity)).fetchone():
            raise ValueError("该实验登记编号已归档，请使用新编号")

    @staticmethod
    def _experiment_origin(db, asset_id, version):
        if version != 1:
            return None
        rows = db.execute("""SELECT id,root_session,data FROM fleet_proposals WHERE
            json_extract(data,'$.kind')='asset' AND json_extract(data,'$.status')='registered'
            AND json_extract(data,'$.experiment')=1 AND json_extract(data,'$.payload.asset_id')=?""", (asset_id,)).fetchall()
        if len(rows) == 1:
            row = rows[0]
            proposal = json.loads(row["data"])
            if (proposal["id"] == row["id"] and row["root_session"] and proposal["root_session"] == row["root_session"]
                    and proposal["payload"]["expected_revision"] == 0 and proposal["result"]["revision"] == version
                    and digest(proposal["payload"]) == proposal["digest"]):
                return row
        return None

    @staticmethod
    def _closed_experiment_task(db, task_id, root_session):
        row = db.execute("SELECT state,json_extract(plan,'$.kind') FROM tasks WHERE id=?", (task_id,)).fetchone()
        if not row:
            return False
        state = json.loads(row[0])
        terminal = state.get("status") in {"completed", "cancelled"} or row[1] == "capacity_calibration" and state.get("status") == "failed"
        return (state.get("session_id") == root_session and terminal
                and not state.get("active_job") and not state.get("service_candidate")
                and not db.execute("SELECT 1 FROM locks WHERE task_id=?", (task_id,)).fetchone()
                and not db.execute("""SELECT 1 FROM operations WHERE task_id=?
                                  AND coalesce(status,'') NOT IN ('completed','failed','cancelled')""", (task_id,)).fetchone())

    @classmethod
    def _check_retirement_references(cls, db, proposal, identity):
        kind = proposal["kind"]
        pending = """SELECT 1 FROM fleet_proposals WHERE id<>? AND json_extract(data,'$.status') IN ('pending','registering')
            AND ((json_extract(data,'$.kind')=? AND coalesce(json_extract(data,'$.payload.asset_id'),
            json_extract(data,'$.payload.recipe.id'))=?) OR (?='stack' AND json_extract(data,'$.payload.stack_id')=?))"""
        if db.execute(pending, (proposal["id"], kind, identity, kind, identity)).fetchone():
            raise ValueError("实验登记仍有待处理的登记提案")
        if kind == "stack":
            if db.execute("SELECT 1 FROM fleet_assets WHERE json_extract(data,'$.stack_id')=?", (identity,)).fetchone():
                raise ValueError("兼容栈仍被镜像登记引用")
            return
        cls._check_experiment_asset_history(db, identity, proposal["root_session"], proposal["id"])

    @staticmethod
    def _check_experiment_asset_history(db, identity, root, proposal_id):
        operations = db.execute("""SELECT asset_id,data FROM fleet_operations WHERE asset_id=?
                                 OR json_extract(data,'$.probe_model_asset_id')=?""", (identity, identity))
        for asset_id, raw in operations:
            op = json.loads(raw)
            owning_proposal = (op.get("owner_registration_proposal") if asset_id == identity
                               else op.get("probe_model_registration_proposal"))
            own_session = op.get("root_session") == root
            own_registration = owning_proposal == proposal_id
            if (op.get("status") not in {"completed", "failed", "cancelled"} or asset_id != identity and not own_registration
                    or not (own_session or op.get("root_session") == "" and own_registration)):
                raise ValueError("资产操作尚未结算或不属于本实验")
        reviews = db.execute("""SELECT root_session,data FROM fleet_reviews WHERE json_extract(data,'$.scope.asset.asset_id')=?
            OR json_extract(data,'$.scope.input.probe_model_asset_id')=?""", (identity, identity))
        for owner, raw in reviews:
            review = json.loads(raw)
            if review.get("decision") in {"rejected", "cancelled", "unavailable"}:
                continue
            if review.get("decision") is None and review.get("expires_at", 0) <= time.time():
                continue
            job = review.get("job_id")
            if (owner != root or review.get("decision") != "allowed-once" or not job or not db.execute(
                """SELECT 1 FROM fleet_operations WHERE id=? AND json_extract(data,'$.root_session')=?
                   AND json_extract(data,'$.status') IN ('completed','failed','cancelled')""", (job, root)).fetchone()):
                raise ValueError("资产仍有关联审批或已由其他实验使用")

    def review_retirement(self, args):
        return self._retirement(RegistrationRetirementReview.model_validate(args), preview=True)

    def retire_registration(self, args):
        return self._retirement(RegistrationRetirement.model_validate(args), preview=False)

    def _retirement(self, request, *, preview):
        from .registration_retirement import reviewed_consumers
        from .store import InfraStore

        confirmation = None if preview or not request.consumer_review else request.consumer_review.model_dump()
        store = InfraStore(self.root)
        with self.asset_transaction(store) as db:
            row = db.execute("SELECT root_session,data FROM fleet_proposals WHERE id=?", (request.proposal_id,)).fetchone()
            proposal = json.loads(row["data"]) if row else {}
            if (proposal.get("experiment") is not True or proposal.get("id") != request.proposal_id
                    or not row["root_session"] or proposal.get("root_session") != row["root_session"]
                    or proposal.get("digest") != request.expected_digest or digest(proposal["payload"]) != request.expected_digest
                    or proposal["payload"].get("expected_revision") != 0 or request.expected_revision != 1):
                raise ValueError("无法确认本次实验的首次登记与版本")
            if proposal["status"] == "retired":
                if preview:
                    raise ValueError("该实验登记已退役")
                if confirmation is not None and proposal["retirement"].get("consumer_review") != confirmation:
                    raise ValueError("退役确认与已归档回执不一致")
                return proposal["retirement"]
            if proposal["status"] != "registered" or proposal.get("shared") or proposal["kind"] not in {"asset", "stack"}:
                raise ValueError("实验登记未完成或已共享")
            stack = proposal["kind"] == "stack"
            identity = proposal["payload"]["recipe"]["id"] if stack else proposal["payload"]["asset_id"]
            table = "fleet_stacks" if stack else "fleet_assets"
            current = db.execute("SELECT revision,data FROM " + table + " WHERE id=?", (identity,)).fetchone()
            if not current or current["revision"] != request.expected_revision:
                raise ValueError("实验登记内容或版本已变化")
            record = json.loads(current["data"])
            if stack:
                if record.get("recipe") != proposal["result"]["recipe"]:
                    raise ValueError("兼容栈配方已变化")
            elif {**record, "revision": 1} != proposal["result"] or record.get("status") != "registered":
                raise ValueError("资产尚未恢复初始登记状态或已变更")
            self._check_retirement_references(db, proposal, identity)
            try:
                review = reviewed_consumers(db, proposal, record, self._closed_experiment_task, store,
                                            explicit=preview or confirmation is not None)
            except (KeyError, TypeError, IndexError, OSError) as exc:
                raise ValueError("任务缺少完整的登记身份、审批或运行证据") from exc
            if preview:
                return review
            if confirmation is not None and review["consumer_review"] != confirmation:
                raise ValueError("关联任务或审批已变化，请重新审阅完整任务集")
            receipt = {"proposal_id": request.proposal_id, "kind": proposal["kind"], "registration_id": identity,
                       "revision": request.expected_revision, "retired": True}
            if confirmation is not None:
                receipt["consumer_review"] = confirmation
            proposal.update(status="retired", retirement=receipt)
            if stack and record["runtime_receipts"]:
                proposal["retired_runtime_receipts"] = record["runtime_receipts"]
            db.execute("DELETE FROM " + table + " WHERE id=? AND revision=?", (identity, request.expected_revision))
            db.execute("UPDATE fleet_proposals SET data=? WHERE id=?", (json.dumps(proposal), request.proposal_id))
        return receipt

    @staticmethod
    def finish_proposal(db, proposal_id, result):
        proposal = json.loads(
            db.execute("SELECT data FROM fleet_proposals WHERE id=?", (proposal_id,)).fetchone()[0]
        )
        if proposal["status"] != "registering":
            raise ValueError("登记提案认领状态变化")
        proposal.update(status="registered", result=result)
        db.execute(
            "UPDATE fleet_proposals SET data=? WHERE id=?", (json.dumps(proposal), proposal_id)
        )

    def record_runtime(self, task, candidate, result, evidence_sha256):
        """Only independent quality/identity acceptance generates this receipt."""
        accepted = result.get("identity", {})
        if (
            not result.get("passed")
            or not accepted.get("passed")
            or accepted.get("runtime") != "remote-docker"
        ):
            return
        image = next(
            (i for i in self.projected()[1] if i["id"] == task["plan"]["image_asset"]), None
        )
        model = next(
            (m for m in self.projected()[0] if m["id"] == task["plan"]["model_asset"]), None
        )
        if (
            not image
            or not model
            or accepted.get("image") != image["digest"]
            or accepted.get("model_manifest") != model["manifest_digest"]
            or accepted.get("config_digest") != candidate["digest"]
        ):
            raise ValueError("栈验收证据与冻结资源不一致")
        config = model["manifest"]["config"]
        receipt = {
            "task_id": task["id"],
            "job_id": result["job_id"],
            "observed_at": result["observed_at"],
            "model_type": config.get("model_type"),
            "quantization": (config.get("quantization_config") or {}).get("quant_method", "none"),
            "image_digest": image["digest"],
            "platform": image["platform"],
            "architecture": image["stack_recipe"]["architecture"],
            "model_manifest": model["manifest_digest"],
            "evidence_sha256": evidence_sha256,
            "protocol": result.get("protocol"),
            "scope": "quality_and_identity",
        }
        with self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT data FROM fleet_stacks WHERE id=?", (image["stack_recipe"]["id"],)
            ).fetchone()
            value = json.loads(row[0])
            if value["recipe"] != image["stack_recipe"]:
                raise ValueError("栈配方在验收期间变化")
            value["runtime_receipts"] = [
                r for r in value.get("runtime_receipts", []) if r["job_id"] != receipt["job_id"]
            ] + [receipt]
            db.execute(
                "UPDATE fleet_stacks SET data=? WHERE id=?",
                (json.dumps(value), image["stack_recipe"]["id"]),
            )

    def cleanup_executor(self, args):
        server_id = args["server_id"]
        executor = self.executor(server_id, cleanup=True)
        from .store import InfraStore

        # Admission and task claims share the same task-store write lock.
        # Disable this exact executor before any remote request, while also
        # excluding concurrent asset submissions in the registry transaction.
        with InfraStore(self.root).db() as task_db:
            task_db.execute("BEGIN IMMEDIATE")
            if (self._dependent_node_tasks(task_db, server_id)
                    or self._node_has_infra_claims(task_db, server_id)):
                raise ValueError("节点有未结算任务，先结算并清理自有工作区")
            with self.registry.db() as db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT data FROM fleet_executors WHERE server_id=?", (server_id,)).fetchone()
                if not row or json.loads(row[0]) != executor:
                    raise ValueError("节点执行器已变化，请重新检查清理范围")
                previous_cleanup = executor.get("cleanup") or {}
                if previous_cleanup.get("status") in {"running", "unknown"}:
                    raise ValueError("原清理操作未结算，不能重放")
                if previous_cleanup.get("status") == "completed":
                    return previous_cleanup["result"]
                if executor.get("configuring"):
                    raise ValueError("执行器正在配置，不能清理")
                if any(
                    json.loads(r[0])["server_id"] == server_id
                    and json.loads(r[0])["status"] in {"submitted", "running", "unknown"}
                    for r in db.execute("SELECT data FROM fleet_operations")
                ):
                    raise ValueError("节点已有未结算资产操作")
                if previous_cleanup.get("status") == "archiving":
                    cleanup_id = previous_cleanup.get("id")
                    was_enabled = previous_cleanup.get("was_enabled")
                    if not isinstance(cleanup_id, str) or not re.fullmatch("[0-9a-f]{32}", cleanup_id) or type(was_enabled) is not bool:
                        raise ValueError("清理归档缺少原执行器状态")
                else:
                    cleanup_id, was_enabled = uuid.uuid4().hex, executor["enabled"]
                archiving = {**executor, "enabled": False,
                             "cleanup": {"id": cleanup_id, "status": "archiving", "was_enabled": was_enabled}}
                db.execute("UPDATE fleet_executors SET data=? WHERE server_id=?",
                           (json.dumps(archiving), server_id))
        from repopilot.storage import atomic_json

        archive = self.root / ".local/fleet-archives" / (server_id + "-" + cleanup_id + ".json")
        try:
            snapshot = self.transport.call(executor["server_snapshot"], executor, "export", {})
            evidence = {"archive": str(archive.relative_to(self.root)), "archive_sha256": digest(snapshot)}
            with self.registry.db() as db:
                db.execute("BEGIN IMMEDIATE")
                # Multiple Owners may resume an interrupted read-only export. Only the first
                # to seal its snapshot and transition this reservation may submit the removal.
                pending = {**archiving, "cleanup": {"id": cleanup_id, "status": "unknown", **evidence}}
                if db.execute("UPDATE fleet_executors SET data=? WHERE server_id=? AND data=?",
                              (json.dumps(pending), server_id, json.dumps(archiving))).rowcount != 1:
                    raise ValueError("清理归档已被其他操作结算")
                archive.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                atomic_json(archive, snapshot)
                archive.chmod(0o600)
        except Exception as exc:
            # The destructive call has not been sent. Restore only our reservation.
            failed = {**executor, "enabled": was_enabled,
                      "cleanup": {"id": cleanup_id, "status": "archive_failed", "error_type": type(exc).__name__}}
            with self.registry.db() as db:
                db.execute("UPDATE fleet_executors SET data=? WHERE server_id=? AND data=?",
                           (json.dumps(failed), server_id, json.dumps(archiving)))
            raise
        result = self.transport.call(
            executor["server_snapshot"], executor, "cleanup_executor",
            {"owner_namespace": executor["owner_namespace"]},
        )
        if (result.get("restored") is False and result.get("declined_before_worker") is True
                and result.get("reason") in {"mounted_filesystem_present", "rehearsal_workspace_present", "unverified_storage"}):
            # The fixed transport wrapper refused before entering the remote worker.
            # A lost reply still follows the existing unknown-outcome recovery path.
            with self.registry.db() as db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT data FROM fleet_executors WHERE server_id=?", (server_id,)).fetchone()
                if not row or json.loads(row[0]) != pending:
                    raise ValueError("清理状态已变化，请核对原执行器")
                restored = {**executor, "enabled": was_enabled,
                            "cleanup": {"id":cleanup_id, "status":"refused", "reason":result["reason"], **evidence}}
                db.execute("UPDATE fleet_executors SET data=? WHERE server_id=?", (json.dumps(restored), server_id))
            raise ValueError("执行根仍有挂载、试跑工作区或无法核实的文件系统；核对并结算后再清理")
        if result.get("restored") is not True:
            raise ValueError("节点清理未确认")
        result = {**result, **evidence}
        with self.registry.db() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT data FROM fleet_executors WHERE server_id=?", (server_id,)).fetchone()
            current = json.loads(row[0]) if row else {}
            if current.get("cleanup") != pending["cleanup"]:
                raise ValueError("清理操作状态已变化，不能推断恢复完成")
            current["cleanup"] = {"id": cleanup_id, "status": "completed", "result": result}
            db.execute("UPDATE fleet_executors SET data=? WHERE server_id=?", (json.dumps(current), server_id))
            for row in db.execute("SELECT id,data FROM fleet_assets").fetchall():
                asset = json.loads(row["data"])
                if asset["server_id"] == server_id:
                    asset.update(status="registered", prepared=None, operation_id=None)
                    db.execute("UPDATE fleet_assets SET data=? WHERE id=?", (json.dumps(asset), row["id"]))
        return result

    def preview_packages(self, args):
        from .fleet_contracts import PackagePreview
        from .fleet_worker import package_preview_seconds
        from .node_authority import require_operation

        request = PackagePreview.model_validate(args)
        server = self.registry.get(request.server_id)
        require_operation(server, "assets")
        require_operation(server, "containers")
        executor = self.executor(request.server_id)
        material = request.selection.model_dump()
        check_package_limits(executor.get("probe") or {}, material)
        if 3 * request.selection.max_bytes + 128 * 1024**2 > server["policy"]["max_disk_gib"] * 1024**3:
            raise ValueError("节点执行器版本或授权空间不足以核验运行依赖")
        return self.transport.call(server, executor, "preview_packages", {
            "selection": material, "deadline": time.time() + min(package_preview_seconds(material), server["policy"]["max_duration_seconds"])})

    def resolve_image(self, args):
        server = self.registry.get(args["server_id"])
        executor = self.executor(server["id"])
        return self.transport.call(
            server, executor, "resolve_image", {"reference": args["reference"]}
        )

    def resolve_model(self, args):
        from .fleet_contracts import ModelMetadata
        from .fleet_worker import resolve_model

        request = ModelMetadata.model_validate(args)
        if not request.server_id:
            return resolve_model(request.endpoint, request.repository, request.revision)
        server = self.registry.get(request.server_id)
        executor = self.executor(server["id"])
        code = """import hashlib,json,runpy,sys
from pathlib import Path
v=json.load(sys.stdin);p=Path(v['worker'])
assert not p.is_symlink() and hashlib.sha256(p.read_bytes()).hexdigest()==v['worker_sha256']
ns=runpy.run_path(str(p))
result=ns['resolve_model'](v['endpoint'],v['repository'],v['revision'])
print(json.dumps({'ok':True,'value':result}))
"""
        return self.transport.exchange(
            server,
            ["python3", "-B", "-c", code],
            {
                "worker": executor["root"] + "/worker.py",
                "worker_sha256": executor["probe"]["worker_sha256"],
                "endpoint": request.endpoint,
                "repository": request.repository,
                "revision": request.revision,
            },
            timeout=80,
        )["value"]

    def match(self, server_id, asset_id, capabilities=()):
        server = self.registry.get(server_id)
        asset = self.asset(asset_id)
        if asset["server_id"] != server_id or asset["kind"] != "model":
            raise ValueError("请选择目标服务器上的模型登记")
        observation = self.transport.transport.observe(server)
        if asset.get("prepared"):
            config = asset["prepared"]["manifest"]["config"]
        elif asset["source"]["kind"] == "huggingface":
            source = asset["source"]
            config = self.resolve_model(
                {
                    "server_id": server_id,
                    "endpoint": source["endpoint"],
                    "repository": source["location"],
                    "revision": source["revision"],
                }
            )["config"]
        else:
            raise ValueError("先核验现有目录的模型配置")
        return {
            "observation": observation,
            "candidates": select_stacks(
                self.rows("fleet_stacks"),
                observation,
                config,
                capabilities,
            ),
        }

    def projected(self):
        models = []
        images = []
        stores = {e["server_id"]: (e.get("image_store") or {}).get("sha256") for e in self.executors()}
        stacks = {s["recipe"]["id"]: s["recipe"] for s in self.rows("fleet_stacks")}
        for a in self.rows("fleet_assets"):
            p = a.get("prepared")
            if a["status"] != "ready" or not p:
                continue
            if a["kind"] == "model":
                models.append(
                    {
                        "id": a["asset_id"],
                        "label": a["label"],
                        "server_id": a["server_id"],
                        "path": p["path"],
                        "manifest_digest": p["manifest"]["digest"],
                        "manifest": p["manifest"],
                        "fleet_asset_revision": a["revision"],
                    }
                )
            elif a["stack_id"] in stacks:
                if p.get("image_store_sha256") != stores.get(a["server_id"]):
                    continue
                recipe = stacks[a["stack_id"]]
                environment = p.get("environment", {})
                if environment.get("runtime_packages_sha256") != (a.get("runtime_packages") or {}).get("manifest_sha256"):
                    continue
                if (not environment.get("modules", {}).get(recipe["engine"])
                        or environment.get("python_path") != recipe.get("python_path")
                        or environment.get("probe_profile", "standard") != recipe.get("image_probe_profile", "standard")):
                    continue
                if any(
                    environment.get("packages", {}).get(c["package"]) != c["version"]
                    for c in recipe.get("runtime_versions", [])
                ):
                    continue
                images.append(
                    {
                        "id": a["asset_id"],
                        "label": a["label"],
                        "server_id": a["server_id"],
                        "digest": p["digest"],
                        **({"image_store_sha256": p["image_store_sha256"]} if p.get("image_store_sha256") else {}),
                        "backend": "docker",
                        "platform": recipe["platform"],
                        "engine": recipe["engine"],
                        "stack_recipe": recipe,
                        "environment": p.get("environment", {}),
                        "runtime_fingerprint": validated_runtime_fingerprint(p.get("runtime_fingerprint"), p["digest"]),
                        "fleet_asset_revision": a["revision"],
                    }
                )
        return models, images
