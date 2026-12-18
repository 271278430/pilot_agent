"""Host protocol for administrator-managed PD control and observation services."""

import json
import math
import re
import time
import uuid
from contextlib import nullcontext
from functools import cache
from pathlib import Path

from .asset_service import AssetService
from .distributed_recipes import review_material
from .distributed_recovery import node_restoration
from .fleet_transport import FleetTransport
from .node_authority import require_operation
from .node_source import node_source
from .pd_capacity import head_slice_eligible
from .pd_online_client import PDOnlineClient
from .pd_participants import (
    ATTENTION_DP_PENDING,
    CROSS_DP_SITE_SCOPE,
    attention_dp_gateway_profiles,
    prefill_state_requirements,
)
from .pd_site_check import ssh_route_status
from .pd_site_probe import CONCURRENT_PROTOCOL, ONLINE_PROTOCOLS, probe_body, verified_probe_reply
from .pd_site_protocol import (
    ADMISSION,
    ADMISSION_ISSUES,
    CONTROL,
    OBSERVER,
    PROTOCOL,
    SITE_TIMEOUTS,
    AdmissionIssue,
    check_peer_uid,
    checked_socket_directory,
    checked_socket_path,
    head_slice_sources,
    rdma_model_layout,
    rdma_model_material,
    site_socket_path,
)
from .pd_site_registration import checked_nodes as _site_nodes
from .resource_registry import ResourceRegistry
from .store import digest

SITE_REVIEW_ISSUES = {
    **ADMISSION_ISSUES,
    "registration_missing": "请登记该节点的 PD 控制与独立观察服务身份。",
    "registration_invalid": "本站 PD 执行器配置无效，请核对本机站点登记。",
    "inventory_unconfirmed": "请检查该节点的独立观察服务和当前草稿的模型、设备清单。",
    "gateway_visibility": "请用本站登记的独立观察账户核验固定网关进程、监听套接字和采集目录的访问权限。",
    "online_protocol": "节点观察服务尚未确认支持受租约约束的在线 PD 请求，请更新站点组件后重新审阅。",
    "admission_unconfirmed": "请核对该节点的控制服务、任务配方、设备与租约后重新审阅。",
}


def site_check_row(node, inventory, admission="unchecked", issue_code=None):
    return {"server_id": node["server_id"], "role": node["role"], "inventory": inventory, "admission": admission,
            **({"issue_code": issue_code, "issue": SITE_REVIEW_ISSUES[issue_code]} if issue_code else {})}


def last_site_review(task):
    record = task.get("last_site_review")
    if (task.get("status") != "draft" or task["plan"].get("mode") != "sglang_pd" or type(record) is not dict
            or record.get("task_id") != task["id"] or record.get("plan_digest") != task["plan_digest"]
            or type(record.get("review_revision")) is not int or record["review_revision"] != task.get("review_revision")
            or record["review_revision"] < 1 or type(record.get("checked_at")) not in (int, float)
            or not math.isfinite(record["checked_at"]) or type(record.get("site_checks")) is not list
            or len(record["site_checks"]) != len(task["plan"]["nodes"]) or len(record["site_checks"]) != 2):
        return None
    states = ("verified", "unconfirmed", "unchecked")
    checks = []
    for node, row in zip(task["plan"]["nodes"], record["site_checks"], strict=True):
        if (type(row) is not dict or row.get("inventory") not in states or row.get("admission") not in states
                or "issue_code" in row and (type(row["issue_code"]) is not str or row["issue_code"] not in SITE_REVIEW_ISSUES)):
            return None
        public = site_check_row(node, row["inventory"], row["admission"], row.get("issue_code"))
        if public != row:
            return None
        checks.append(public)
    if any(r["inventory"] != "verified" for r in checks) and any(r["admission"] != "unchecked" for r in checks):
        return None
    return {"review_revision": record["review_revision"], "checked_at": record["checked_at"], "site_checks": checks}


class SiteRegistrationMissing(ValueError):
    pass


class SiteAdmissionPending(ValueError):
    """One or more sites have not confirmed this exact recipe."""

    def __init__(self, checks):
        self.checks = checks
        first = next(row for row in checks if "issue_code" in row)
        self.server_id = first["server_id"]
        self.reason = first["issue_code"] if first["issue_code"] in ADMISSION_ISSUES else None
        super().__init__(first["issue"])


class SiteReceiptUnavailable(ValueError):
    """The site operation may already have finished without returning its receipt."""


class UnsupportedSiteObservation(ValueError):
    pass


def load_pd_site_adapter(root, **kwargs):
    if not _site_nodes(root):
        return None
    return PDSiteAdapter(root, **kwargs)


def head_slice_scope(layout, *, aux_protocol=None):
    return {"kv_shard_layout": layout, **({"pd_aux_protocol": aux_protocol} if aux_protocol is not None else {}),
            "head_slice_sources": {role: dict(head_slice_sources(role, aux_protocol=aux_protocol)) for role in ("prefill", "decode")}}


def archived_head_slice_sources(layout, sources, *, aux_protocol=None):
    from .pd_site_decode import AUX_SOURCES
    from .pd_site_prefill import (
        ALIGNED_SLICE_SOURCES,
        DECODE_REPLICA_SLICE_SOURCES,
        PAGED_SOURCES,
        TOKEN_SLICE_SOURCES,
        TP2_TP4_SLICE_SOURCES,
    )

    roles = layout["roles"]
    widths = len(roles["prefill"]["gpu_ids"]), len(roles["decode"]["gpu_ids"])
    if aux_protocol is not None or widths[0] > widths[1]:
        connector = layout.get("connector")
        page = layout.get("page_size", 1)
        return (aux_protocol == "source_rank_v1" and widths == (4, 2) and type(page) is int and page == 1
                and isinstance(connector, dict) and connector.get("aux_protocol") == aux_protocol
                and "request_blocker" not in connector
                and type(layout.get("kv_heads")) is int and layout["kv_heads"] > 0 and layout["kv_heads"] % 4 == 0
                and sources == head_slice_scope(layout, aux_protocol=aux_protocol)["head_slice_sources"])
    current = head_slice_scope(layout)["head_slice_sources"]
    if any(sources == {**current, "prefill": pins} for pins in PAGED_SOURCES):
        return True
    if layout.get("page_size", 1) != 1 or type(sources) is not dict or sources.get("decode") != AUX_SOURCES:
        return False
    current = {**current, "decode": AUX_SOURCES}
    if sources == {**current, "prefill": TOKEN_SLICE_SOURCES}:
        return True
    if sources == {**current, "prefill": DECODE_REPLICA_SLICE_SOURCES}:
        return layout["kv_heads"] >= widths[0]
    return (layout["kv_heads"] >= widths[1] and
            (sources == {**current, "prefill": ALIGNED_SLICE_SOURCES}
             or widths == (2, 4) and sources == {**current, "prefill": TP2_TP4_SLICE_SOURCES}))


def reviewed_rdma_models(plan, rows):
    if plan.get("pd_transport") != "rdma" or len(rows) != 2:
        return {}
    if (not rdma_model_layout(plan) or {r["role"] for r in rows} != {"prefill", "decode"}
            or any(r.get("platform") != "musa" or not _sha((r.get("pd_site_binding") or {}).get("rdma_namespace_sha256"))
                   or "rdma_model" not in r or "runtime_packages" in r for r in rows)):
        return {}
    source = next(r for r in rows if r["role"] == "prefill")
    devices = next(n["gpu_ids"] for n in plan["nodes"] if n["role"] == "prefill")
    models = {r["role"]: rdma_model_material(r["rdma_model"], r["role"]) for r in rows}
    states = set().union(*prefill_state_requirements(source["pd_state_manifest"], source, devices).values())
    if states and (states != {"mamba"} or "decode_source_sha256" not in models["decode"]):
        return {}
    return models


def _exchange_frame(client, uid, request, deadline):
    """Authenticate a connected Unix peer and exchange one length-prefixed request and reply."""
    import json
    import socket
    import struct
    import time

    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("Duplicate reply key")
        return result

    def reject_constant(_):
        raise ValueError("Invalid reply number")

    def budget():
        left = deadline - time.monotonic()
        if left <= 0:
            raise TimeoutError("Site call expired")
        client.settimeout(left)

    def receive(size):
        output = bytearray()
        while len(output) < size:
            budget()
            block = client.recv(min(65536, size - len(output)))
            if not block:
                raise EOFError("Incomplete site response")
            output.extend(block)
        return output

    check_peer_uid(client, uid)
    data = json.dumps(request, allow_nan=False, separators=(",", ":")).encode()
    if not 0 < len(data) <= 128 * 1024:
        raise ValueError("Site request exceeds budget")
    budget()
    client.sendall(struct.pack("!I", len(data)) + data)
    client.shutdown(socket.SHUT_WR)
    size, = struct.unpack("!I", receive(4))
    if not 0 < size <= 2 * 1024**2:
        raise ValueError("Site response exceeds budget")
    return json.loads(receive(size), object_pairs_hook=unique, parse_constant=reject_constant)


def _socket_exchange(path, uid, request, limit):
    import socket
    import time

    if limit <= 0:
        raise TimeoutError("Site call already expired")
    deadline = time.monotonic() + limit
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(limit)
        client.connect(path)
        return _exchange_frame(client, uid, request, deadline)


def _relay():
    """Fixed unprivileged Linux SSH client. Each endpoint has its own service UID."""
    import json
    import sys
    import time

    inputs = json.load(sys.stdin)
    request = inputs["request"]
    role = inputs["endpoint"]
    actions = {"control": {"admit", "lane_probe", "launch", "fence", "settle", "dp_gateway_prepare", "dp_gateway_exchange", "dp_gateway_close"},
               "observer": {"inventory", "baseline", "readiness", "probe", "read_probe", "collect", "read_collection", "dp_gateway_observe", "dp_gateway_visibility",
                            "close_observation", "restoration", "serving_capability", "serving_identity", "serving_begin", "serving_read", "serving_cancel",
                            "serving_arm_transfer", "serving_collect_transfer", "serving_cancel_transfer"}}
    uid = inputs["uid"]
    if (role not in actions or request["action"] not in actions[role]
            or type(uid) is not int or uid <= 0 or request["protocol"] != "pilot-pd-site-v1"):
        raise ValueError("Invalid site operation")
    path = checked_socket_path(role, uid)
    limit = min(inputs["timeout"], request["expires_at"] - time.time())
    reply = _socket_exchange(path, uid, request, limit)
    sys.stdout.write(json.dumps(reply, allow_nan=False, separators=(",", ":")))


@cache
def relay_source():
    return "\n".join(node_source(fn) for fn in
                     (site_socket_path, checked_socket_directory, checked_socket_path, check_peer_uid, _exchange_frame, _socket_exchange, _relay)) + "\n_relay()"


class PDSiteAdapter(PDOnlineClient):
    """Dispatch only reviewed PD recipes through the registered SSH route."""

    def __init__(self, root, *, assets=None, registry=None, transport=None, clock=time.time,
                 sleep=time.sleep, monotonic=time.monotonic):
        self.root = Path(root)
        self.assets = assets or AssetService(root)
        self.registry = registry or ResourceRegistry(root)
        self.transport = transport or FleetTransport(root, bounded_submit=True)
        self.clock = clock
        self.sleep = sleep
        self.monotonic = monotonic

    def confirm_pins(self, rows):
        pins = _site_nodes(self.root)
        for row in rows:
            binding = row["pd_site_binding"]
            if pins.get(row["server_id"]) != {key: binding[key] for key in ("control_uid", "observer_uid")}:
                raise ValueError("站点登记已变化，请重新读取")
            if "rdma_namespace_sha256" in binding and digest(_site_nodes(self.root, rdma=True).get(row["server_id"])) != binding["rdma_namespace_sha256"]:
                raise ValueError("RDMA 站点登记已变化，请重新审阅")

    def _binding(self, node, row, *, cleanup=False, rdma=False):
        from .fleet_contracts import require_shared_backend

        server_id = node["server_id"]
        pins = _site_nodes(self.root).get(server_id)
        if not pins:
            raise SiteRegistrationMissing("该节点尚未配置正式 PD 站点服务")
        server = self.registry.get(server_id)
        executor = self.assets.executor(server_id, cleanup=True) if cleanup else self.assets.executor(server_id)
        require_shared_backend(executor)
        epoch = executor.get("probe", {}).get("executor_epoch")
        connection = server["connection"]
        if (server["id"] != server_id or executor.get("server_id") != server_id
                or row["server_id"] != server_id or row["role"] != node["role"]
                or ssh_route_status(connection) != "pinned"
                or not re.fullmatch(r"[a-f0-9]{32}", str(epoch)) or row["executor_epoch"] != epoch
                or not re.fullmatch(r"[a-f0-9]{64}", str(row["node_identity"]))
                or row["node_identity"] != executor["node_identity"]):
            raise ValueError("PD 站点身份或执行器代次不匹配")
        if not cleanup:
            if server["revision"] != row["server_revision"] or digest(executor) != row["executor_digest"]:
                raise ValueError("PD 站点登记已变化，请重新审阅")
            for operation in ("inference", "containers", "network"):
                require_operation(server, operation)
        # Permission flags and revision counters may change after launch. Cleanup still
        # requires the original host-key chain, physical identity and executor namespace.
        route = {"server_id": server_id, "connection": server["connection"], "epoch": epoch,
                 **{k: executor.get(k) for k in ("root", "asset_root", "owner_namespace", "machine_identity",
                                                  "node_identity", "storage_devices")}}
        binding = {"protocol": PROTOCOL, "route_digest": digest(route), **pins}
        if rdma:
            registered = _site_nodes(self.root, rdma=True).get(server_id)
            if registered and set(registered["hcas"]) == set(node.get("rdma_devices") or [node.get("rdma_device")]):
                binding["rdma_namespace_sha256"] = digest(registered)
        return server, binding

    def _exchange(self, server, binding, action, scope, body, *, lease=None):
        if action not in CONTROL | OBSERVER:
            raise ValueError("不支持的 PD 站点操作")
        endpoint = "control" if action in CONTROL else "observer"
        now = self.clock()
        expires = now + SITE_TIMEOUTS[action]
        if lease is not None:
            if type(lease) not in (float, int) or not math.isfinite(lease):
                raise ValueError("PD 站点租约期限无效")
            expires = min(expires, lease)
        if expires <= now:
            raise TimeoutError("PD 站点操作已到期")
        timeout = max(1, math.ceil(expires - now))
        request = {"protocol": PROTOCOL, "action": action, "nonce": uuid.uuid4().hex,
                   "scope": scope, "body": body, "expires_at": expires}
        if len(json.dumps(request, allow_nan=False, separators=(",", ":")).encode()) > 128 * 1024:
            raise ValueError("PD 站点请求超过大小上限")
        command = ["python3", "-I", "-B", "-c", relay_source()]
        try:
            # The fixed relay receives no Docker credentials and spawns no site program.
            reply = self.transport.observe_files(server, command,
                    {"endpoint": endpoint, "uid": binding[endpoint + "_uid"],
                     "request": request, "timeout": timeout}, timeout)
        except TimeoutError:
            raise TimeoutError(f"PD 站点 {action} 超时，须按原运行核查") from None
        except Exception:
            # Remote stderr and endpoint details can be sensitive. Never replay a request
            # after a lost response, including a probe that may already have generated.
            raise SiteReceiptUnavailable(f"PD 站点 {action} 未取得可信回执，须按原运行核查") from None
        if self.clock() >= expires:
            raise TimeoutError(f"PD 站点 {action} 回执已过期")
        fields = {"protocol", "action", "nonce", "scope"}
        if type(reply) is not dict or any(reply.get(key) != request[key] for key in fields):
            raise ValueError("PD 站点回执未绑定本次操作和节点")
        if set(reply) == fields | {"error"} and action == "admit":
            error = reply["error"]
            if (type(error) is dict and set(error) == {"code", "reason"} and error["code"] == "admission_pending"
                    and type(error["reason"]) is str and error["reason"] in ADMISSION_ISSUES):
                raise AdmissionIssue(error["reason"])
        if set(reply) == fields | {"error"} and reply["error"] == {"code": "operation_unconfirmed"}:
            raise SiteReceiptUnavailable("PD 站点未确认本次操作，请从原运行核查")
        if set(reply) != fields | {"result"} or type(reply["result"]) is not dict:
            raise ValueError("PD 站点回执未绑定本次操作和节点")
        return reply["result"]

    @staticmethod
    def _scope(plan_digest, node, row):
        return {"plan_digest": plan_digest, "role": node["role"], "server_id": node["server_id"],
                **{k: row[k] for k in ("model_digest", "image_digest", "node_identity", "executor_epoch")}}

    @staticmethod
    def _inputs(plan, node, row):
        return {"node": node, "peers": [{k: peer[k] for k in ("role", "server_id", "address", "ports")}
                                       for peer in plan["nodes"]],
                "model_path": row["model_path"], "served_model_name": plan["served_model_name"],
                "transport": plan.get("pd_transport", "rdma"), "duration_seconds": plan["duration_seconds"],
                "pd_parallel": plan.get("pd_parallel"), "pd_runtime": plan.get("pd_runtime"),
                **({"pd_dp_protocol": plan["pd_dp_protocol"]} if plan.get("pd_dp_protocol") else {})}

    def inspect_node(self, plan, node, report):
        from .pd_site_observer import _check_inventory

        if plan["mode"] != "sglang_pd" or node not in plan["nodes"]:
            raise ValueError("站点协议只支持已审阅的 SGLang PD 节点")
        server, binding = self._binding(node, report, rdma=plan.get("pd_transport", "rdma") == "rdma")
        scope, body = self._scope(digest(plan), node, report), self._inputs(plan, node, report)
        result = self._exchange(server, binding, "inventory", scope, body)
        _check_inventory(result, scope, body)
        return {"pd_site_binding": binding, **result}

    def _node_recipe(self, task, node, row, *, gateway_enrollment=False):
        plan = task["plan"]
        recipe = review_material(plan, site=True)
        scope = task["review"]["scope"]
        if (scope.get("auxiliary_transport") != "tcp" or digest(recipe) != scope["commands_digest"]
                or digest(scope) != task["review"]["digest"] or digest(plan) != scope["plan_digest"]):
            raise ValueError("PD 执行配方已变化，请重新审阅")
        slice_recipe = {}
        if plan.get("pd_transport") == "ssh_tcp" and (len({len(n["gpu_ids"]) for n in plan["nodes"]}) > 1
                                                      or {"head_slice_sources", "kv_shard_layout", "pd_aux_protocol"} & scope.keys()):
            layout = scope.get("kv_shard_layout")
            if (not head_slice_eligible(plan, layout)
                    or ("pd_aux_protocol" in scope) != (plan.get("pd_aux_protocol") is not None)
                    or scope.get("pd_aux_protocol") != plan.get("pd_aux_protocol")
                    or scope.get("head_slice_sources") != head_slice_scope(layout, aux_protocol=plan.get("pd_aux_protocol"))["head_slice_sources"]):
                raise ValueError("头切片布局或观察包已变化，请重新审阅")
            slice_recipe["head_slice_sources"] = dict(scope["head_slice_sources"][node["role"]])
            if "pd_aux_protocol" in scope:
                slice_recipe["pd_aux_protocol"] = scope["pd_aux_protocol"]
        if plan.get("pd_dp_protocol"):
            profiles = attention_dp_gateway_profiles(task, allow_missing=gateway_enrollment)
            if not profiles:
                raise UnsupportedSiteObservation(ATTENTION_DP_PENDING)
            frozen = task["dp_review_material"]
            slice_recipe.update(upstream_sources=frozen["upstream_sources"][node["role"]], dp_capture_sources=frozen["candidate_sources"][node["role"]])
            if not gateway_enrollment:
                slice_recipe["dp_gateway_profile_sha256"] = profiles[node["role"]]
        roles = {"prefill", "router"} if node["role"] == "prefill" else {"decode"}
        material = {section: {k: v for k, v in values.items() if k in roles}
                    for section, values in recipe.items()}
        if "rdma_models" in scope:
            models = reviewed_rdma_models(plan, scope["nodes"])
            if not models or models != scope["rdma_models"]:
                raise ValueError("受管 RDMA 模型制品或站点登记已变化，请重新审阅")
            slice_recipe["rdma_model"] = models[node["role"]]
        return {**self._inputs(plan, node, row), "material": material, **slice_recipe,
                **({"image_python_path": row["image_python_path"]} if row.get("image_python_path") else {}),
                **({"runtime_packages": row["runtime_packages"]} if "runtime_packages" in row else {})}

    def site_enrollment(self, task, *, gateway_enrollment=False):
        """Host side of each private admin profile. Local attestations are supplied on site."""
        if (gateway_enrollment or task["plan"].get("pd_dp_protocol")) and not attention_dp_gateway_profiles(task, allow_missing=gateway_enrollment):
            raise UnsupportedSiteObservation(ATTENTION_DP_PENDING)
        review = task["review"]
        rows = {row["server_id"]: row for row in review["scope"]["nodes"]}
        profiles = []
        for node in task["plan"]["nodes"]:
            row = rows[node["server_id"]]
            profiles.append({"schema": 1, "task_id": task["id"], "review_digest": review["digest"],
                             **self._scope(task["plan_digest"], node, row), "plan": task["plan"],
                             "model_path": row["model_path"], "recipe": self._node_recipe(task, node, row, gateway_enrollment=gateway_enrollment)})
        if gateway_enrollment:
            purpose = {"purpose": "attention_dp_gateway_enrollment", "requires_site_approval": True, "model_launch_authorized": False}
            return {"review_digest": review["digest"], **purpose, "nodes": [
                {**p, **purpose, "dp_material_sha256": review["scope"]["dp_material_sha256"]} for p in profiles]}
        if "rdma_models" in review["scope"]:
            purpose = "rdma_model_deployment"
            return {"review_digest": review["digest"], "purpose": purpose, "requires_site_approval": True,
                    "model_launch_authorized": False,
                    "nodes": [{**p, "purpose": purpose, "rdma_model": p["recipe"]["rdma_model"]} for p in profiles]}
        return {"review_digest": review["digest"], "nodes": profiles}

    def _call(self, task, node, action, body=None, *, with_recipe=False, call_deadline=None):
        plan = task["plan"]
        scope = task["review"]["scope"]
        if (plan["mode"] != "sglang_pd" or node not in plan["nodes"] or digest(plan) != task["plan_digest"]
                or scope["plan_digest"] != task["plan_digest"] or digest(scope) != task["review"]["digest"]
                or not re.fullmatch(r"[a-f0-9]{32}", task["id"])):
            raise ValueError("PD 站点操作缺少匹配的任务和审阅")
        rows = [row for row in scope["nodes"] if row["server_id"] == node["server_id"]]
        if len(rows) != 1:
            raise ValueError("PD 站点操作缺少唯一的节点审阅")
        row = rows[0]
        cleanup = action in {"fence", "settle", "close_observation", "dp_gateway_close", "restoration", "serving_cancel", "serving_cancel_transfer"}
        original = row.get("pd_site_binding") or {}
        rdma = "rdma_namespace_sha256" in original
        server, binding = self._binding(node, row, cleanup=cleanup, rdma=rdma and not cleanup)
        if cleanup and rdma:
            binding["rdma_namespace_sha256"] = original["rdma_namespace_sha256"]
        if row.get("pd_site_binding") != binding:
            raise ValueError("PD 站点绑定已变化，无法核验原节点")
        if action.startswith("serving_") and not cleanup and server.get("policy_revision") != row.get("policy_revision"):
            raise ValueError("节点授权已变化，请重新审阅在线 PD 计划")
        identity = {**self._scope(task["plan_digest"], node, row), "task_id": task["id"],
                    "review_digest": task["review"]["digest"]}
        lease = None
        if action == "lane_probe":
            from .pd_site_lane import validate_step

            if task.get("status") != "draft" or task.get("run_id") or plan.get("pd_transport") != "ssh_tcp" or with_recipe:
                raise ValueError("CPU 通道探测需要尚未启动的 SSH/TCP PD 草稿")
            _, _, lease = validate_step(identity, body or {}, self.clock())
        elif action not in {"admit", "serving_capability", "dp_gateway_visibility"}:
            if not re.fullmatch(r"[a-f0-9]{32}", str(task.get("run_id", ""))):
                raise ValueError("缺少正式 PD 运行身份")
            identity["run_id"] = task["run_id"]
            if not cleanup:
                lease = task["deadline"]
                if action == "serving_begin":
                    lease = min(lease, body["deadline"])
        if with_recipe:
            recipe = self._node_recipe(task, node, row)
            if recipe.keys() & (body or {}).keys():
                raise ValueError("请求与已审阅的节点配方冲突")
            body = {**recipe, **(body or {})}
        if call_deadline is not None:
            lease = min(lease, call_deadline) if lease is not None else call_deadline
        return self._exchange(server, binding, action, identity, body or {}, lease=lease)

    def preflight(self, task, checked):
        if checked.get("ready_for_review") is not True or checked["nodes"] != task["review"]["scope"]["nodes"]:
            raise ValueError("PD 站点准入需要与审阅一致的预检")
        if task["plan"].get("pd_transport", "rdma") == "rdma":
            models = reviewed_rdma_models(task["plan"], checked["nodes"])
            if not models or models != task["review"]["scope"].get("rdma_models"):
                raise UnsupportedSiteObservation("RDMA 模型部署需要两端登记单 VF、固定模型运行库及等宽 TP。混合 Mamba 状态还需登记 Decode 的状态采集源码摘要。")
        nodes = {n["role"]: n for n in task["plan"]["nodes"]}
        unequal = len(nodes["prefill"]["gpu_ids"]) != len(nodes["decode"]["gpu_ids"])
        scope = task["review"]["scope"]
        if (task["plan"].get("pd_parallel") or {}).get("dp_size", 1) != 1 and not attention_dp_gateway_profiles(task):
            raise UnsupportedSiteObservation(ATTENTION_DP_PENDING if task["plan"].get("pd_dp_protocol") else CROSS_DP_SITE_SCOPE)
        if (("pd_aux_protocol" in scope) != (task["plan"].get("pd_aux_protocol") is not None)
                or scope.get("pd_aux_protocol") != task["plan"].get("pd_aux_protocol") or unequal and
                (not head_slice_eligible(task["plan"], scope.get("kv_shard_layout"))
                 or checked.get("kv_shard_layout") != scope["kv_shard_layout"]
                 or head_slice_scope(scope["kv_shard_layout"], aux_protocol=task["plan"].get("pd_aux_protocol"))["head_slice_sources"] != scope.get("head_slice_sources"))):
            raise UnsupportedSiteObservation("不等宽 TP 需要与审阅一致的头切片布局和辅助传输协议。")
        if task["plan"].get("pd_online_serving") and any(row.get("platform") != "musa" for row in checked["nodes"]):
            raise UnsupportedSiteObservation("当前在线 PD 站点适配器需要两组已登记的 MUSA 设备。")
        protocol = task["plan"].get("pd_online_protocol")
        if task["plan"].get("pd_online_serving") and protocol not in ONLINE_PROTOCOLS:
            raise UnsupportedSiteObservation("请新建在线 PD 草稿并审阅生成协议后再启动。")
        row = next(r for r in checked["nodes"] if r["role"] == "prefill")
        requirements = prefill_state_requirements(row["pd_state_manifest"], row, nodes["prefill"]["gpu_ids"])
        if unequal and any(requirements.values()):
            raise UnsupportedSiteObservation("不等宽 TP 的站点采集需要两台节点使用同一原生纯 KV 模型")
        if task["plan"].get("pd_decode_radix_cache") and any(requirements.values()):
            raise UnsupportedSiteObservation("Decode 设备前缀缓存需要逐卡核验为纯 K/V 的模型")
        if any(types - {"mamba"} for types in requirements.values()):
            raise UnsupportedSiteObservation("当前 PD 逐请求采集器支持直接 K/V 和 Mamba。此模型还需要额外状态采集适配。")
        planned_nodes = task["plan"]["nodes"]
        gateway_profiles = attention_dp_gateway_profiles(task) if task["plan"].get("pd_dp_protocol") == "attention_dp2_gateway_v1" else {}
        if task["plan"].get("pd_online_serving"):
            checks = []
            for node in planned_nodes:
                try:
                    capability = self._call(task, node, "serving_capability", {"online_protocol": protocol} if protocol == CONCURRENT_PROTOCOL else {})
                except (ValueError, TimeoutError):
                    capability = None
                checks.append(site_check_row(node, "verified") if capability == {"online_protocol": protocol}
                              else site_check_row(node, "verified", "unconfirmed", "online_protocol"))
            if any("issue_code" in row for row in checks):
                raise SiteAdmissionPending(checks)
        checks = []
        for node in planned_nodes:
            reason = None
            if gateway_profiles:
                body = {"dp_gateway_profile_sha256": gateway_profiles[node["role"]]}
                try:
                    visibility = self._call(task, node, "dp_gateway_visibility", body)
                except (ValueError, TimeoutError):
                    visibility = None
                if visibility != {**body, "visible": True} or visibility["visible"] is not True:
                    checks.append(site_check_row(node, "verified", "unconfirmed", "gateway_visibility"))
                    continue
            try:
                result = self._call(task, node, "admit", with_recipe=True)
                admitted = {key: True for key in ADMISSION}
                if gateway_profiles:
                    row = next(r for r in checked["nodes"] if r["role"] == node["role"])
                    admitted.update(dp_gateway_profile_sha256=gateway_profiles[node["role"]], gateway_observer_uid=row["pd_site_binding"]["observer_uid"])
                if result != admitted or any(result[key] is not True for key in ADMISSION):
                    reason = "admission_unconfirmed"
                if gateway_profiles and (type(result.get("gateway_observer_uid")) is not int or result["gateway_observer_uid"] != admitted["gateway_observer_uid"]):
                    reason = "gateway_visibility"
            except AdmissionIssue as error:
                reason = error.code
            except (ValueError, TimeoutError):
                reason = "admission_unconfirmed"
            checks.append(site_check_row(node, "verified", "unconfirmed" if reason else "verified", reason))
            if reason and "site_checks" not in checked:
                raise SiteAdmissionPending(checks)
        if any("issue_code" in row for row in checks):
            raise SiteAdmissionPending(checks)
        return checks

    def capture_baselines(self, task):
        from .pd_site_protocol import online_rank_capture

        snapshots = {}
        probe_id = task["acceptance_probe_id"]
        if not re.fullmatch(r"[a-f0-9]{32}", str(probe_id)):
            raise ValueError("缺少正式 PD 验收请求身份")
        for node in task["plan"]["nodes"]:
            baseline = self._call(task, node, "baseline", {"acceptance_probe_id": probe_id,
                                  **({"online_capture_plan": task["plan"]} if online_rank_capture(task["plan"]) else {}),
                                  "lease_deadline": task["deadline"]}, with_recipe=True)
            if set(baseline) != {"state_sha256"} or not _sha(baseline["state_sha256"]):
                raise ValueError("PD 独立观察端未记录运行前状态")
            snapshots[node["server_id"]] = baseline["state_sha256"]
        return snapshots

    def launch(self, task, node):
        baselines = task.get("site_baselines")
        if (type(baselines) is not dict or set(baselines) != {peer["server_id"] for peer in task["plan"]["nodes"]}
                or any(not _sha(value) for value in baselines.values())):
            raise ValueError("PD 两端的原始状态尚未完整留存")
        baseline = baselines[node["server_id"]]
        result = self._call(task, node, "launch",
                            {"baseline_sha256": baseline, "lease_deadline": task["deadline"]},
                            with_recipe=True)
        fields = {"submitted", "baseline_sha256"}
        model = task["review"]["scope"].get("rdma_models", {}).get(node["role"])
        if model:
            fields.add("managed_engine")
            engine = result.get("managed_engine")
            if (type(engine) is not dict or set(engine) != {"container_id", "runtime_sha256", "holder_profile_sha256"}
                    or not all(_sha(v) for v in engine.values()) or engine["holder_profile_sha256"] != model["holder_profile_sha256"]):
                raise ValueError("RDMA 受管容器与本次启动审批不匹配")
        if task["plan"].get("pd_dp_protocol") == "attention_dp2_gateway_v1":
            from .pd_gateway_host import checked_holder

            fields.add("dp_gateway_holder")
            profile = attention_dp_gateway_profiles(task).get(node["role"])
            checked_holder(result.get("dp_gateway_holder"), profile)
        if set(result) != fields or result["baseline_sha256"] != baseline or result["submitted"] is not True:
            raise ValueError("PD 站点未确认原运行提交")
        return result.get("dp_gateway_holder") or result.get("managed_engine")

    def _readiness(self, task, node):
        components = self._call(task, node, "readiness")
        expected = {"engine", "router"} if node["role"] == "prefill" else {"engine"}
        if set(components) != expected:
            raise ValueError("PD 独立观测缺少本角色的引擎或路由")
        row = next(row for row in task["review"]["scope"]["nodes"] if row["server_id"] == node["server_id"])
        identity = {"run_id": task["run_id"], "review_digest": task["review"]["digest"],
                    "server_id": node["server_id"], "node_identity": row["node_identity"], "role": node["role"]}
        for name, observation in components.items():
            if type(observation) is not dict or any(observation.get(k) != v for k, v in identity.items()):
                raise ValueError("PD 冷启动观测不属于原运行与节点")
            state = observation.get("state")
            fields = {"state", *identity}
            loading_ranks = (state == "loading" and name == "engine" and task["plan"].get("pd_dp_protocol") == "attention_dp2_gateway_v1"
                             and "dp_gateway_ranks" in observation)
            if state == "ready" or loading_ranks:
                fields.update({"container_id", "runtime_sha256", "image_digest"})
                if (not _sha(observation.get("container_id")) or not _sha(observation.get("runtime_sha256"))
                        or observation.get("image_digest") != row["image_digest"]):
                    raise ValueError("PD 冷启动观测的容器或镜像身份不匹配")
                if name == "engine":
                    fields.update({"model_digest", "gpu_ids"})
                    if task["review"]["scope"].get("rdma_models"):
                        fields.add("init_runtime_sha256")
                        launch = (task.get("rdma_launches") or {}).get(node["role"]) or {}
                        if (not _sha(launch.get("runtime_sha256")) or observation.get("init_runtime_sha256") != launch["runtime_sha256"]
                                or observation["container_id"] != launch.get("container_id")):
                            raise ValueError("RDMA 模型容器的进程代次与控制端启动回执不符")
                    if task["plan"].get("pd_dp_protocol") == "attention_dp2_gateway_v1":
                        from .pd_gateway_host import checked_ranks

                        fields.add("dp_gateway_ranks")
                        checked_ranks(node["role"], node["gpu_ids"], observation.get("dp_gateway_ranks"))
                    devices = observation.get("gpu_ids")
                    if (observation.get("model_digest") != row["model_digest"] or type(devices) is not list
                            or any(type(device) is not int for device in devices) or devices != node["gpu_ids"]):
                        raise ValueError("PD 冷启动观测的引擎模型或设备不匹配")
                else:
                    fields.add("port")
                    if type(observation.get("port")) is not int or observation["port"] != node["ports"]["router"]:
                        raise ValueError("PD 冷启动观测的路由端口不匹配")
            elif state not in ("boot", "loading", "failed"):
                raise ValueError("PD 冷启动状态未知")
            if set(observation) != fields:
                raise ValueError("PD 冷启动观测字段无效")
        return components

    def wait_ready(self, task, still_starting, *, on_change=None, gateway_listeners=False):
        """Poll both owned services without generating until one full round is ready."""
        deadline = task["deadline"]
        available = min(task["plan"]["duration_seconds"], deadline - self.clock())
        end = self.monotonic() + available
        def remaining():
            if not still_starting():
                raise ValueError("原 PD 运行已中断，停止等待冷启动")
            left = min(deadline - self.clock(), end - self.monotonic())
            if left <= 0:
                raise TimeoutError("原 PD 租约已到期，未发起验收请求")
            return left
        delay = 1
        previous = None
        while True:
            snapshots = {}
            for node in task["plan"]["nodes"]:
                remaining()
                components = self._readiness(task, node)
                snapshots[node["server_id"]] = components
                for name, sample in components.items():
                    if sample["state"] == "failed":
                        if on_change is not None:
                            on_change(snapshots)
                        raise ValueError(f"PD {node['role']} {name} 冷启动失败")
            left = remaining()
            if on_change is not None and snapshots != previous:
                on_change(snapshots)
                previous = snapshots
            if gateway_listeners:
                if all("dp_gateway_ranks" in parts["engine"] for parts in snapshots.values()):
                    return snapshots
            elif all(item["state"] == "ready" for parts in snapshots.values() for item in parts.values()):
                return snapshots
            self.sleep(min(delay, left))
            delay = min(8, delay * 2)

    def verify(self, task):
        return self.verify_and_record(task, lambda _receipt: None)

    def verify_and_record(self, task, publish, *, finish_readiness=None):
        from .pd_evidence import PDEvidenceAccumulator, ready_component_identity
        from .pd_site_collection import (
            auxiliary_tcp_result,
            check_decode_receipt,
            check_prefill_diagnostic,
            collection_digest,
            transfer_verification,
        )

        evidence = PDEvidenceAccumulator(task, site_head_slices=head_slice_eligible(task["plan"], task["review"]["scope"].get("kv_shard_layout")))
        nodes = {node["role"]: node for node in task["plan"]["nodes"]}
        probe_id = task["acceptance_probe_id"]
        protocol = task["plan"].get("pd_online_protocol")
        engines = {}
        recovered = []
        def observe(role, action, body, read_action, read_body):
            try:
                return self._call(task, nodes[role], action, body)
            except (TimeoutError, SiteReceiptUnavailable) as original:
                # A missing seal or uncertain HTTP outcome must never trigger a
                # second generation. Read only the already committed observation.
                try:
                    receipt = self._call(task, nodes[role], read_action, read_body)
                except (ValueError, TimeoutError):
                    raise original from None
                recovered.append({"role": role, "action": action})
                return receipt

        saved = {"run_id": task["run_id"], "review_digest": task["review"]["digest"], "request_id": probe_id,
                 "recovered_receipts": recovered}
        def generate(stopped=None):
            if finish_readiness:
                finish_readiness(stopped)
            engines.update({role: ready_component_identity(task, node, "engine") for role, node in nodes.items()})
            router = ready_component_identity(task, nodes["prefill"], "router")
            saved["router_identity"] = router
            probe = probe_body(probe_id, task["plan"]["served_model_name"], nodes["prefill"]["ports"]["router"], router, protocol=protocol)
            if stopped is not None and stopped.is_set():
                raise SiteReceiptUnavailable("PD 网关已关闭，请核查本次运行")
            return observe("prefill", "probe", probe, "read_probe", {"request_id": probe_id, "router_identity": probe["router_identity"]})
        if task["plan"].get("pd_dp_protocol") == "attention_dp2_tcp_v1":
            raise UnsupportedSiteObservation(ATTENTION_DP_PENDING)
        if task["plan"].get("pd_dp_protocol") == "attention_dp2_gateway_v1":
            from .pd_gateway_host import forward_probe

            def seal(receipts):
                saved["dp_gateway_receipts"] = receipts
                publish(dict(saved))
            frames = getattr(self.transport, "pd_frame_connections", None)
            with frames(task) if frames else nullcontext():
                http = forward_probe(self, task, generate, seal)
        else:
            http = generate()
        if not verified_probe_reply(http, task["plan"]["served_model_name"], probe_id, protocol):
            raise ValueError("PD 独立请求的输出未通过短答校验")
        evidence.add("http", http)
        generations = {"router": saved["router_identity"]}
        saved["http"] = http
        publish(dict(saved))
        diagnostic, destination, failures = None, None, []
        for role in ("decode", "prefill"):
            node = nodes[role]
            gap = None
            try:
                body = {"request_id": probe_id, "engine_identity": engines[role]}
                observed = observe(role, "collect", body, "read_collection", body)
                if observed.get("engine_identity") != engines[role]:
                    gap = "request_mismatch"
                    raise ValueError("PD 独立节点采集的引擎已变化")
                if task["plan"].get("pd_dp_protocol"):
                    if set(observed) != {"engine_identity", "dp2_diagnostic"}:
                        raise ValueError("跨 DP 请求缺少本站冻结的采集窗口")
                elif role == "prefill" and set(observed) == {"engine_identity", "diagnostic"}:
                    if isinstance(observed["diagnostic"], dict) and observed["diagnostic"].get("request_id") != probe_id:
                        gap = "request_mismatch"
                    check_prefill_diagnostic(task, node, observed["diagnostic"])
                    diagnostic = observed["diagnostic"]
                else:
                    fields = {"route", "ranks", "engine_identity"}
                    optional = {"aux_tcp_writes"} if role == "decode" else set()
                    if role == "decode" and task["plan"].get("pd_transport", "rdma") == "rdma":
                        optional.update({"model_elf_sha256", "receiver_vf"})
                    if (set(observed) - optional != fields or not isinstance(observed["route"], dict)
                            or observed["route"].get("role") != role or not isinstance(observed["ranks"], list)
                            or not 1 <= len(observed["ranks"]) <= len(node["gpu_ids"])):
                        raise ValueError("PD 独立节点采集与本角色不匹配")
                    if role == "decode":
                        check_decode_receipt(observed)
                    if observed["route"].get("observed_marker") != probe_id:
                        gap = "request_mismatch"
                    evidence.add("route", observed["route"])
                    for row in observed["ranks"]:
                        if isinstance(row, dict):
                            gap = "request_mismatch" if row.get("request_id") != probe_id else "rank_mismatch"
                        evidence.add("source" if role == "prefill" else "destination", row)
                        gap = None
                    if role == "decode":
                        destination = observed
                    else:
                        observed = {"engine_identity": engines[role], "legacy_observation_sha256": digest(observed)}
                generations[role] = observed["engine_identity"]
                saved[role] = {"status": "collected", "receipt": observed}
            except (ValueError, TimeoutError) as exc:
                failures.append(exc)
                saved[role] = {"status": "unconfirmed", **({"reason": gap} if gap else {})}
            publish(dict(saved))
        if diagnostic is not None or destination is not None and "aux_tcp_writes" in destination:
            saved["auxiliary_tcp"] = auxiliary_tcp_result(task, diagnostic, destination)
        if (task["plan"].get("pd_transport", "rdma") == "rdma" and diagnostic is not None
                and any("rdma_calls" in row for row in diagnostic["ranks"])):
            if task["review"]["scope"].get("rdma_models") and task.get("rdma_launches"):
                saved["managed_launch_sha256"] = digest(task["rdma_launches"])
            saved["native_capture_sha256"] = collection_digest(saved)
        decision = transfer_verification(task, saved)
        saved["transfer_verification"] = decision
        publish(dict(saved))
        if failures:
            raise failures[0]
        if decision["status"] != "verified":
            return {"passed": False, "status": "diagnostic_only", "run_id": task["run_id"],
                    "review_digest": task["review"]["digest"], "request_id": probe_id}
        return {"passed": True, "run_id": task["run_id"], "review_digest": task["review"]["digest"], "http": http,
                "site_generations": generations, "site_collection_sha256": collection_digest(saved)}

    def fence(self, task, node):
        result = self._call(task, node, "fence")
        if set(result) != {"fenced"} or result["fenced"] is not True:
            raise ValueError("站点未确认原运行已隔离")
        return {"server_id": node["server_id"], "run_id": task["run_id"], "fenced": True}

    def settle_control(self, task, node):
        settled = self._call(task, node, "settle")
        if (set(settled) != {"fenced", "restored", "submitted", "baseline_sha256"}
                or settled["fenced"] is not True or settled["restored"] is not True
                or type(settled["submitted"]) is not bool
                or (not _sha(settled["baseline_sha256"]) if settled["submitted"] else settled["baseline_sha256"] is not None)):
            raise ValueError("站点未确认原运行已结算")
        original = task.get("site_baselines", {}).get(node["server_id"])
        if settled["submitted"] and original != settled["baseline_sha256"]:
            raise ValueError("独立观察到的现场与原运行基线不一致")
        return settled["submitted"]

    def observe_restoration(self, task, node, submitted):
        closed = self._call(task, node, "close_observation")
        if set(closed) != {"closed"} or closed["closed"] is not True:
            raise ValueError("独立观察端未确认本次观察窗口已关闭")
        check = self._call(task, node, "restoration")
        if set(check) != {"before_sha256", "after_sha256", "remaining"}:
            raise ValueError("独立观察端未确认原运行的资源已恢复")
        observation = node_restoration(task, node["server_id"], {"submitted": submitted, **check},
                                       required=True)
        return {"server_id": node["server_id"], "run_id": task["run_id"], "fenced": True,
                "restored": True, **observation}

    def settle(self, task, node):
        submitted = self.settle_control(task, node)
        return self.observe_restoration(task, node, submitted)

    def fence_and_stop(self, task, node):
        self.fence(task, node)
        return self.settle(task, node)


def _sha(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None
