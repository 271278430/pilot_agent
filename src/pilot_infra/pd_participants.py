"""Bind attention DP groups to the physical devices and runtime under review."""

import re

CROSS_DP_SITE_SCOPE = "内置站点的逐请求采集器目前只支持单个 DP 组。单组配方仍需通过模型、设备和传输审阅。"
ATTENTION_DP_GATEWAY_REQUIRED = "双组正式验收需要两端各自批准的网关、固定控制通道和两个单卡组的独立观测。"
ATTENTION_DP_PENDING = "跨 DP 双组配方等待两端逐请求采集器核验。需关联选组、物理端点、KV 和辅助槽写入、Decode 提交及未选组的完整记录。"


def attention_dp_parallel(prefill_fraction=0.18, decode_fraction=0.18):
    return {"dp_size": 2, "ep_size": 1, "dp_attention": True, "dp_lm_head": False, "moe_a2a_backend": "none",
            "prefill_memory_fraction": prefill_fraction, "decode_memory_fraction": decode_fraction,
            "prefill_max_running_requests": 2, "decode_max_running_requests": 2, "decode_nextn": False}


CROSS_DP_REQUEST_EVIDENCE = {
    "prefill": (
        "把请求和 bootstrap room 对应到实际选中的 Prefill 组，核对显式组号、启用的 room 路由规则或按 room 查询的结果。",
        "核对每个参与 rank 唯一登记的进程、GPU、传输端点和最终发送记录。",
        "核对同一时间窗口内其余 Prefill 组没有为该请求发送。",
    ),
    "decode": (
        "把同一请求和 bootstrap room 对应到实际选中的 Decode 组、传输会话和已注册的目标缓冲区。",
        "核对目标 GPU 收到的 K/V、辅助槽内容及 Decode 对该请求的提交。",
        "核对同一时间窗口内其余 Decode 组没有为该请求接收或提交。",
    ),
}


def prefill_state_requirements(manifest, scope, gpus):
    """Bind the independent per-rank state inventory to the reviewed model, image and node."""
    fields = {"schema_version", "inspection_complete", "image_digest", "model_digest", "node_identity", "ranks"}
    pins = {"image_digest": r"sha256:[a-f0-9]{64}", "model_digest": r"[a-f0-9]{64}", "node_identity": r"[a-f0-9]{64}"}
    if (type(manifest) is not dict or set(manifest) != fields or type(manifest["schema_version"]) is not int
            or manifest["schema_version"] != 1 or manifest["inspection_complete"] is not True
            or any(not isinstance(scope.get(k), str) or not re.fullmatch(pattern, scope[k])
                   or manifest[k] != scope[k] for k, pattern in pins.items())
            or type(manifest["ranks"]) is not list or len(manifest["ranks"]) != len(gpus)):
        raise ValueError("Incomplete Prefill model-state inventory")
    result = {}
    for row in manifest["ranks"]:
        if type(row) is not dict or set(row) != {"rank", "gpu_id", "required_types"}:
            raise ValueError("Invalid Prefill rank inventory")
        rank, types = row["rank"], row["required_types"]
        if (type(rank) is not int or not 0 <= rank < len(gpus) or rank in result or type(row["gpu_id"]) is not int
                or row["gpu_id"] != gpus[rank] or type(types) is not list or len(types) > 16
                or any(type(t) is not str or not re.fullmatch("[A-Za-z0-9_.-]{1,64}", t) for t in types)
                or len(set(types)) != len(types)):
            raise ValueError("Invalid Prefill rank or required state types")
        result[rank] = set(types)
    return result


def device_partition(value):
    """Validate a complete, even partition of logical device indices."""
    if not isinstance(value, list) or not 1 <= len(value) <= 8:
        raise ValueError("Expected a bounded DP device partition")
    groups, all_gpus = {}, set()
    for row in value:
        if not isinstance(row, dict) or set(row) != {"attention_dp_rank", "logical_gpus"}:
            raise ValueError("Invalid DP group")
        rank, gpus = row["attention_dp_rank"], row["logical_gpus"]
        if (type(rank) is not int or rank < 0 or rank in groups or not isinstance(gpus, list)
                or not 1 <= len(gpus) <= 8 or any(type(gpu) is not int or not 0 <= gpu < 8 for gpu in gpus)
                or len(set(gpus)) != len(gpus) or all_gpus.intersection(gpus)):
            raise ValueError("Duplicate or invalid DP device")
        groups[rank] = set(gpus)
        all_gpus.update(gpus)
    if (set(groups) != set(range(len(groups)))
            or len({len(gpus) for gpus in groups.values()}) != 1):
        raise ValueError("Incomplete or uneven DP partition")
    return groups


def reviewed_node_partition(plan_digest, dp_size, node, row):
    try:
        layout = row["pd_device_partition"]
        if (not isinstance(layout, dict) or type(layout.get("schema_version")) is not int
                or layout["schema_version"] != 1 or layout.get("inspection_complete") is not True
                or not isinstance(plan_digest, str) or not re.fullmatch(r"[a-f0-9]{64}", plan_digest)
                or layout.get("plan_digest") != plan_digest or layout.get("role") != node["role"]
                or row["server_id"] != node["server_id"] or type(dp_size) is not int or not 1 <= dp_size <= 8):
            return None
        for field, pattern in (("node_identity", r"[a-f0-9]{64}"), ("model_digest", r"[a-f0-9]{64}"),
                               ("image_digest", r"sha256:[a-f0-9]{64}"), ("executor_epoch", r"[a-f0-9]{32}")):
            if (not isinstance(row.get(field), str) or not re.fullmatch(pattern, row[field])
                    or layout.get(field) != row[field]):
                return None
        physical = layout.get("physical_gpu_ids")
        if (not isinstance(physical, list) or any(type(n) is not int for n in physical)
                or physical != node["gpu_ids"]):
            return None
        groups = device_partition(layout.get("groups"))
        if len(groups) == dp_size and set.union(*groups.values()) == set(range(len(physical))):
            return groups
    except (KeyError, TypeError, ValueError):
        pass
    return None


def reviewed_device_partitions(task):
    """Read both inspector inventories from the review, never from transfer evidence."""
    try:
        plan = task["plan"]
        reviewed = task["review"]["scope"]["nodes"]
        if not (plan.get("pd_runtime") or plan.get("pd_dp_protocol")) or not isinstance(reviewed, list) or len(reviewed) != 2:
            return None
        partitions = {}
        for node in plan["nodes"]:
            row = next(row for row in reviewed if row["server_id"] == node["server_id"])
            groups = reviewed_node_partition(task["plan_digest"], plan["pd_parallel"]["dp_size"], node, row)
            if groups is None:
                return None
            partitions[node["role"]] = groups
        return partitions if set(partitions) == {"prefill", "decode"} else None
    except (KeyError, TypeError, ValueError, StopIteration):
        return None


def attention_dp_material(plan):
    from .distributed_recipes import review_material
    from .pd_attention_dp_sources import (
        ATTENTION_DP_WHEEL,
        attention_dp_candidate_sources,
        attention_dp_sources,
    )
    from .store import digest

    launch = review_material(plan, site=True)
    return {"protocol": plan["pd_dp_protocol"], "plan_digest": digest(plan),
            "launch": launch, "commands_sha256": digest(launch),
            "upstream_wheel_sha256": ATTENTION_DP_WHEEL,
            "upstream_sources": {role: attention_dp_sources(role) for role in ("prefill", "decode")},
            "candidate_sources": {role: attention_dp_candidate_sources(role, gateway=plan["pd_dp_protocol"] == "attention_dp2_gateway_v1")
                                  for role in ("prefill", "decode")}}


def attention_dp_gateway_profiles(task, *, allow_missing=False):
    from .store import digest

    plan = task["plan"]
    if plan.get("pd_dp_protocol") != "attention_dp2_gateway_v1":
        return {}
    try:
        material = attention_dp_material(plan)
        scope = task["review"]["scope"]
        if (task["plan_digest"] != digest(plan) or task["review"]["digest"] != digest(scope)
                or scope["plan_digest"] != task["plan_digest"] or scope.get("auxiliary_transport") != "tcp"
                or task.get("dp_review_material") != material or scope["dp_material_sha256"] != digest(material)
                or scope["commands_digest"] != material["commands_sha256"]
                or reviewed_device_partitions(task) != {r: {0: {0}, 1: {1}} for r in ("prefill", "decode")}):
            return {}
        rows = {r["role"]: r for r in scope["nodes"]}
        profiles = {}
        for node in plan["nodes"]:
            role, row = node["role"], rows[node["role"]]
            binding = row["pd_site_binding"]
            profile = row.get("dp_gateway_profile_sha256")
            if (row["server_id"] != node["server_id"] or row["platform"] != "musa" or binding["protocol"] != "pilot-pd-site-v1"
                    or not re.fullmatch("[0-9a-f]{64}", binding["route_digest"]) or binding["control_uid"] == binding["observer_uid"]
                    or any(type(binding[k]) is not int or binding[k] <= 0 for k in ("control_uid", "observer_uid"))
                    or not (allow_missing and "dp_gateway_profile_sha256" not in row or
                            isinstance(profile, str) and re.fullmatch("[0-9a-f]{64}", profile))):
                return {}
            if role == "prefill" and any(prefill_state_requirements(row["pd_state_manifest"], row, node["gpu_ids"]).values()):
                return {}
            profiles[role] = profile
        if (rows["prefill"]["model_digest"] == rows["decode"]["model_digest"]
                and rows["prefill"]["node_identity"] != rows["decode"]["node_identity"]
                and (None in profiles.values() or len(set(profiles.values())) == 2)):
            return profiles
    except (KeyError, TypeError, ValueError):
        pass
    return {}


def cross_dp_review(plan, plan_digest=None, inventories=()):
    dp_size = (plan.get("pd_parallel") or {}).get("dp_size", 1)
    if plan["mode"] != "sglang_pd" or dp_size <= 1:
        return {}
    from .store import digest

    material = attention_dp_material(plan) if plan.get("pd_dp_protocol") else None
    gateway = plan.get("pd_dp_protocol") == "attention_dp2_gateway_v1"
    roles = []
    for node in plan["nodes"]:
        matches = [r for r in inventories if isinstance(r, dict) and r.get("server_id") == node["server_id"]]
        groups = (reviewed_node_partition(plan_digest, dp_size, node, matches[0])
                  if (plan.get("pd_runtime") or plan.get("pd_dp_protocol")) and len(matches) == 1 else None)
        source = material["upstream_sources"][node["role"]] if material else {}
        roles.append({**({"upstream_sources_sha256": digest(source), "upstream_files": len(source)} if source else {}),
                      "role": node["role"], "server_id": node["server_id"], "configured_gpu_ids": node["gpu_ids"],
                      "reviewed_groups": [{"attention_dp_rank": rank, "gpu_ids": [node["gpu_ids"][i] for i in sorted(groups[rank])]}
                                          for rank in sorted(groups)] if groups else None,
                      "required_request_evidence": list(CROSS_DP_REQUEST_EVIDENCE[node["role"]])})
    return {"cross_dp_review": {"dp_size": dp_size, "runtime_configured": bool(plan.get("pd_runtime") or plan.get("pd_dp_protocol")),
                                **({"pd_dp_protocol": material["protocol"], "material_sha256": digest(material),
                                    "commands_sha256": material["commands_sha256"], "upstream_wheel_sha256": material["upstream_wheel_sha256"],
                                    "required_relay_evidence": "按本次请求核对两端网关与模型进程、实际转发连接、写入地址范围和确认帧。" if gateway else "两端须分别核对管理端口、原生 RPC 会话和数据监听套接字，再用同一条 SSH 转发流的身份关联两端网关进程、网络命名空间和连接。当前站点登记只绑定网络载体。"}
                                   if material else {}),
                                "builtin_site_scope": ATTENTION_DP_GATEWAY_REQUIRED if gateway else ATTENTION_DP_PENDING if plan.get("pd_dp_protocol") else CROSS_DP_SITE_SCOPE,
                                "required_source_evidence": "按角色核对本次进程实际加载的源码版本，覆盖 room 选组、rank 映射、缓冲区注册、数据传输与状态帧。",
                                "roles": roles}}
