import json
import re
import stat
from pathlib import Path

from pydantic import Field, model_validator

from repopilot.storage import atomic_json

from .resource_contracts import ObserveRequest
from .resource_registry import ResourceRegistry
from .store import digest


class SiteRegistrationChange(ObserveRequest):
    expected_version: str = Field(pattern=r"^[a-f0-9]{64}$")
    server_revision: int = Field(strict=True, ge=1)
    control_uid: int | None = Field(default=None, strict=True, ge=1, lt=2**32 - 1)
    observer_uid: int | None = Field(default=None, strict=True, ge=1, lt=2**32 - 1)
    rdma_namespace: dict | None = None
    remove: bool = Field(default=False, strict=True)

    @model_validator(mode="after")
    def distinct_roles(self):
        if self.remove:
            if self.control_uid is not None or self.observer_uid is not None or "rdma_namespace" in self.model_fields_set:
                raise ValueError("移除站点登记时不能指定服务 UID")
        elif self.control_uid is None or self.observer_uid is None or self.control_uid == self.observer_uid:
            raise ValueError("请填写两个不同的非 root 服务 UID")
        if self.rdma_namespace is not None:
            from .rdma_site import validate_pins

            validate_pins(self.rdma_namespace)
        return self


def site_path(root):
    path = Path(root).resolve() / ".local" / "pd-site.json"
    if path.resolve() != path:
        raise ValueError("PD 站点配置路径不能使用符号链接")
    return path


def unique_fields(pairs):
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("Duplicate PD site configuration key")
    return value


def read_nodes(root):
    path = site_path(root)
    try:
        if not stat.S_ISREG(path.stat().st_mode):
            raise ValueError("PD 站点配置必须是普通文件")
        with path.open("rb") as stream:
            data = stream.read(32769)
    except FileNotFoundError:
        return {}
    except OSError:
        raise ValueError("PD 站点配置无法读取") from None
    try:
        if len(data) > 32768:
            raise ValueError
        value = json.loads(data, object_pairs_hook=unique_fields)
        if (type(value) is not dict or set(value) != {"schema_version", "nodes"}
                or type(value["schema_version"]) is not int or value["schema_version"] != 1
                or type(value["nodes"]) is not dict or not 1 <= len(value["nodes"]) <= 64):
            raise ValueError
        roles = {"control_uid", "observer_uid"}
        for name, pins in value["nodes"].items():
            if (not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name) or type(pins) is not dict
                    or not roles <= pins.keys() <= roles | {"rdma_namespace", "ssh_route_sha256"}
                    or "ssh_route_sha256" in pins and (not isinstance(pins["ssh_route_sha256"], str)
                                                       or not re.fullmatch("[a-f0-9]{64}", pins["ssh_route_sha256"]))
                    or any(type(pins[k]) is not int or not 1 <= pins[k] < 2**32 - 1 for k in roles)
                    or pins["control_uid"] == pins["observer_uid"]):
                raise ValueError
        return value["nodes"]
    except (TypeError, ValueError, RecursionError):
        raise ValueError("PD 站点配置无效，须登记节点及两个不同的非 root 服务 UID") from None


def checked_nodes(root, *, rdma=False):
    from .rdma_site import validate_pins

    result = {}
    registry = None
    for name, pins in read_nodes(root).items():
        if "ssh_route_sha256" in pins:
            registry = registry or ResourceRegistry(root)
            try:
                if digest(registry.get(name)["connection"]) != pins["ssh_route_sha256"]:
                    continue
            except (ValueError, KeyError):
                continue
        if not rdma:
            result[name] = {k: pins[k] for k in ("control_uid", "observer_uid")}
        elif "rdma_namespace" in pins:
            validate_pins(pins["rdma_namespace"])
            result[name] = pins["rdma_namespace"]
    return result


def registration(infra, args, *, save=False):
    from .pd_site_check import ssh_route_status

    request = (SiteRegistrationChange if save else ObserveRequest).model_validate(args)
    registry = ResourceRegistry(infra.root)
    sid = request.server_id
    with infra.store.db() as db:
        if save:
            db.execute("BEGIN IMMEDIATE")
        server = registry.get(sid)
        nodes = read_nodes(infra.root)
        current = nodes.get(sid)
        route = digest(server["connection"])

        def view(entry):
            return {"server_id": sid, "server_revision": server["revision"], "version": digest([sid, server["revision"], entry]),
                    "control_uid": entry["control_uid"] if entry else None, "observer_uid": entry["observer_uid"] if entry else None,
                    "has_rdma": bool(entry and "rdma_namespace" in entry),
                    **({"rdma_namespace": entry["rdma_namespace"]} if entry and "rdma_namespace" in entry else {}),
                    "route_changed": bool(entry and entry.get("ssh_route_sha256", route) != route)}

        if not save:
            return view(current)
        if request.server_revision != server["revision"]:
            raise ValueError("服务器登记已变化，请重新读取")
        expected = None
        if not request.remove:
            if not server["enabled"] or ssh_route_status(server["connection"]) != "pinned":
                raise ValueError("登记 PD 服务身份需要已启用并固定主机指纹的 SSH 连接")
            expected = {**(current or {}), "control_uid": request.control_uid, "observer_uid": request.observer_uid, "ssh_route_sha256": route}
            if current and current.get("ssh_route_sha256", route) != route and "rdma_namespace" in current:
                raise ValueError("连接变化后须移除旧的 RDMA 站点登记并重新核验")
            if "rdma_namespace" in request.model_fields_set:
                if request.rdma_namespace is None:
                    expected.pop("rdma_namespace", None)
                else:
                    expected["rdma_namespace"] = request.rdma_namespace
        if current == expected:
            return view(current)
        if request.expected_version != view(current)["version"]:
            raise ValueError("站点登记已变化，请重新读取")
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pd_tasks'").fetchone():
            active = db.execute("""SELECT 1 FROM pd_tasks t, json_each(t.data, '$.plan.nodes') n
                WHERE json_extract(n.value, '$.server_id')=? AND json_extract(t.data, '$.plan.mode')='sglang_pd'
                AND (json_extract(t.data, '$.status') NOT IN ('draft','stopped','failed')
                    OR EXISTS(SELECT 1 FROM locks WHERE task_id=t.id)) LIMIT 1""", (sid,)).fetchone()
            if active:
                raise ValueError("该节点有待结算的 PD 运行，恢复后可修改登记")
        if request.remove:
            del nodes[sid]
        else:
            nodes[sid] = expected
        path = site_path(infra.root)
        if nodes:
            configuration = {"schema_version": 1, "nodes": nodes}
            if len(nodes) > 64 or len(json.dumps(configuration, ensure_ascii=False, indent=2).encode()) + 1 > 32768:
                raise ValueError("PD 站点配置已达到容量上限")
            atomic_json(path, configuration, private=True)
        else:
            path.unlink()
        return view(expected)
