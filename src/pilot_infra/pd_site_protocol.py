"""Wire limits and Linux socket identities shared by the Host and the PD site services."""

import re

PROTOCOL = "pilot-pd-site-v1"
AUX_TCP_ENV = "SGLANG_MOONCAKE_SEND_AUX_TCP"
CONTROL = frozenset({"admit", "lane_probe", "launch", "fence", "settle", "dp_gateway_prepare", "dp_gateway_exchange", "dp_gateway_close"})
OBSERVER = frozenset({"inventory", "baseline", "readiness", "probe", "read_probe", "collect", "read_collection", "dp_gateway_observe", "dp_gateway_visibility",
                      "close_observation", "restoration", "serving_capability", "serving_identity", "serving_begin", "serving_read", "serving_cancel",
                      "serving_arm_transfer", "serving_collect_transfer", "serving_cancel_transfer"})
ADMISSION = frozenset({"container_isolation", "device_mapping", "port_isolation", "idle_devices",
                       "asset_digests", "lease_expiry", "durable_fencing"})
ADMISSION_ISSUES = {
    "profile_missing": "本站尚未安装这份任务配方。",
    "gpu_unavailable": "本站获准的 GPU 当前被占用、已预留或缺少可用显存。",
    "model_changed": "本站模型目录与已登记的文件清单不一致。",
    "image_sources": "本站镜像内的 SGLang 源码与观测候选不匹配。",
    "dp_gateway": "请复核本站固定网关的角色配方、监听进程和当前套接字，再重新审阅。",
    "runtime_packages": "本站尚未核验通过本次配方的离线依赖。",
}


class AdmissionIssue(ValueError):
    def __init__(self, code, detail=None):
        if code not in ADMISSION_ISSUES:
            raise ValueError("Unknown site admission issue")
        self.code = code
        super().__init__(detail or ADMISSION_ISSUES[code])


def rdma_model_material(value, role=None):
    from .pd_site_overlay import _package_path

    if (type(value) is not dict or set(value) - {"decode_source_sha256"} != {"holder_profile_sha256", "native_elf_sha256", "sglang_package"}
            or any(type(value[k]) is not str or not re.fullmatch("[0-9a-f]{64}", value[k])
                   for k in ("holder_profile_sha256", "native_elf_sha256"))):
        raise ValueError("Incomplete reviewed RDMA model material")
    if "decode_source_sha256" in value:
        from .pd_site_decode import DECODE, RDMA_STATE_SOURCES

        if role == "prefill" or value["decode_source_sha256"] != RDMA_STATE_SOURCES[DECODE]:
            raise ValueError("Unrecognized Decode capture source")
    _package_path(value["sglang_package"])
    return value


def rdma_model_layout(plan):
    nodes = plan["nodes"]
    return (plan["mode"] == "sglang_pd" and plan.get("pd_transport") == "rdma"
            and not any(plan.get(key) for key in ("pd_parallel", "pd_runtime", "pd_decode_radix_cache", "pd_online_serving"))
            and len(nodes) == 2 and {n["role"] for n in nodes} == {"prefill", "decode"}
            and len({len(n["gpu_ids"]) for n in nodes}) == 1
            and all(len(n.get("rdma_devices") or ([n["rdma_device"]] if n.get("rdma_device") else [])) == 1 for n in nodes))


def online_rank_capture(plan):
    from .pd_site_probe import CONCURRENT_PROTOCOL, ONLINE_PROTOCOL

    return (type(plan) is dict and plan.get("mode") == "sglang_pd" and plan.get("pd_online_serving") is True
            and plan.get("pd_transport") == "ssh_tcp" and type(plan.get("max_concurrency")) is int
            and (plan.get("pd_online_protocol") == ONLINE_PROTOCOL and plan["max_concurrency"] == 1
                 or plan.get("pd_online_protocol") == CONCURRENT_PROTOCOL and 2 <= plan["max_concurrency"] <= 8
                 and not plan.get("pd_decode_radix_cache"))
            and not plan.get("pd_parallel") and not plan.get("pd_runtime") and type(plan.get("nodes")) is list
            and len(plan["nodes"]) == 2 and all(type(n) is dict and type(n.get("gpu_ids")) is list and 1 <= len(n["gpu_ids"]) <= 8 for n in plan["nodes"])
            and {n.get("role") for n in plan["nodes"]} == {"prefill", "decode"} and len({len(n["gpu_ids"]) for n in plan["nodes"]}) == 1)


def head_slice_fanout(plan):
    if (plan.get("mode") != "sglang_pd" or plan.get("pd_transport") != "ssh_tcp"
            or any(plan.get(key) for key in ("pd_parallel", "pd_runtime", "pd_decode_radix_cache", "pd_online_serving", "pd_aux_protocol"))):
        return 0
    widths = {node["role"]: len(node["gpu_ids"]) for node in plan["nodes"]}
    prefill, decode = widths.get("prefill", 0), widths.get("decode", 0)
    return decode // prefill if 1 <= prefill < decode <= 8 and decode % prefill == 0 else 0


def ranked_aux_contraction(plan):
    if (plan.get("pd_aux_protocol") != "source_rank_v1" or plan.get("mode") != "sglang_pd" or plan.get("pd_transport") != "ssh_tcp"
            or any(plan.get(key) for key in ("pd_parallel", "pd_runtime", "pd_decode_radix_cache", "pd_online_serving"))
            or type(plan.get("pd_page_size", 1)) is not int or plan.get("pd_page_size", 1) != 1):
        return False
    nodes = plan.get("nodes")
    return bool(isinstance(nodes, list) and len(nodes) == 2 and all(type(n) is dict and type(n.get("gpu_ids")) is list for n in nodes)
                and {n.get("role"): len(n["gpu_ids"]) for n in nodes} == {"prefill": 4, "decode": 2})


def head_slice_geometry(heads, prefill, decode):
    if (any(type(n) is not int for n in (heads, prefill, decode)) or not 1 <= heads <= 65536
            or not 1 <= prefill <= 8 or not 1 <= decode <= 8 or prefill == decode
            or max(prefill, decode) % min(prefill, decode) or heads % prefill and (prefill > decode or prefill % heads)
            or heads % decode and decode % heads):
        return ()
    return max(1, heads // prefill), max(1, heads // decode), max(1, decode // heads)


def head_slice_sources(role, *, aux_protocol=None):
    if aux_protocol == "source_rank_v1":
        from .pd_site_decode import RANKED_AUX_SOURCES
        from .pd_site_prefill import RANKED_SLICE_SOURCES

        return {"prefill": RANKED_SLICE_SOURCES, "decode": RANKED_AUX_SOURCES}[role]
    if aux_protocol is not None:
        raise ValueError("Unknown PD auxiliary transfer protocol")
    from .pd_site_decode import PAGED_AUX_SOURCES
    from .pd_site_prefill import SLICE_SOURCES

    return {"prefill": SLICE_SOURCES, "decode": PAGED_AUX_SOURCES}[role]


SITE_TIMEOUTS = {"inventory": 30, "admit": 60, "lane_probe": 20, "baseline": 30, "launch": 60,
                 "dp_gateway_prepare": 15, "dp_gateway_exchange": 15, "dp_gateway_close": 15, "dp_gateway_observe": 15,
                 "readiness": 15, "probe": 600, "read_probe": 15, "collect": 60, "read_collection": 15,
                 "fence": 30, "settle": 120,
                 "close_observation": 15, "restoration": 60,
                 "dp_gateway_visibility": 15, "serving_capability": 15, "serving_identity": 15, "serving_begin": 15, "serving_read": 15, "serving_cancel": 15,
                 "serving_arm_transfer": 15, "serving_collect_transfer": 15, "serving_cancel_transfer": 15}


def site_socket_path(role):
    if role not in ("control", "observer"):
        raise ValueError("Invalid site endpoint")
    return "/run/pilot-pd/" + role + "/agent.sock"


def checked_socket_directory(role, uid):
    """Validate the fixed, root-provisioned layout even before a listener exists."""
    import os
    import stat

    directory = os.path.dirname(site_socket_path(role))
    parent = os.path.dirname(directory)
    for name in (os.path.dirname(parent), parent, directory):
        entry = os.lstat(name)
        if not stat.S_ISDIR(entry.st_mode) or entry.st_mode & 0o022:
            raise ValueError("Untrusted site directory")
        if name == directory:
            if entry.st_uid <= 0 or (uid is not None and entry.st_uid != uid):
                raise ValueError("Untrusted site directory owner")
        elif entry.st_uid != 0:
            raise ValueError("Untrusted site parent owner")
    return directory, entry.st_uid


def checked_socket_path(role, uid):
    import os
    import stat

    directory, owner = checked_socket_directory(role, uid)
    path = directory + "/agent.sock"
    entry = os.lstat(path)
    if not stat.S_ISSOCK(entry.st_mode) or entry.st_uid != owner or entry.st_mode & 0o002:
        raise ValueError("Untrusted site socket")
    return path


def check_peer_uid(client, uid):
    import socket
    import struct

    _, peer_uid, _ = struct.unpack("iII", client.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    if peer_uid != uid:
        raise ValueError("Wrong site peer identity")
