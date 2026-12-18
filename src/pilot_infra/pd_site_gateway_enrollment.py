"""Bind the fixed peer-facing API or bootstrap proxy to its enrolled Linux carrier."""

import hashlib
import os
import re
from pathlib import Path

from .pd_model_transport_ports import ROLES, _read, listen_snapshot
from .pd_site_runtime import runtime_watch

PROTOCOL = "attention_dp2_gateway_v1"
ENROLLMENT = "attention_dp_gateway_enrollment"


def validate_recipe(scope, profile, enrollment):
    from .pd_attention_dp_sources import attention_dp_candidate_sources, attention_dp_sources
    from .pd_participants import attention_dp_parallel
    from .pd_site_protocol import AdmissionIssue

    plan, recipe = profile["plan"], profile["recipe"]
    parallel = plan.get("pd_parallel") or {}
    fractions = (parallel.get("prefill_memory_fraction"), parallel.get("decode_memory_fraction"))
    nodes = plan["nodes"]
    peers = [{k: node[k] for k in ("role", "server_id", "address", "ports")} for node in nodes]
    if (recipe.get("pd_dp_protocol") != PROTOCOL or plan.get("pd_page_size", 1) != 1
            or type(plan.get("max_concurrency")) is not int or plan["max_concurrency"] != 1
            or any(plan.get(k) for k in ("pd_runtime", "pd_aux_protocol", "pd_decode_radix_cache", "pd_online_serving", "pd_online_protocol"))
            or plan.get("pd_transport") != "ssh_tcp" or {n["role"] for n in nodes} != {"prefill", "decode"} or len(nodes) != 2
            or any(len(n["gpu_ids"]) != 2 or n["gpu_ids"] != sorted(set(n["gpu_ids"])) for n in nodes)
            or any(type(value) not in (float, int) or not 0 < value < 1 for value in fractions)
            or parallel != attention_dp_parallel(*fractions) or recipe.get("pd_parallel") != parallel or recipe.get("peers") != peers
            or (plan.get("pd_memory_fraction") is not None and fractions != (plan["pd_memory_fraction"],) * 2)
            or scope["role"] not in {"prefill", "decode"} or recipe.get("upstream_sources") != attention_dp_sources(scope["role"])
            or recipe.get("dp_capture_sources") != attention_dp_candidate_sources(scope["role"], gateway=True)
            or "candidates" not in profile or not profile.get("capture")
            or {"pd_aux_protocol", "head_slice_sources", "rdma_model"}.intersection(recipe)):
        raise AdmissionIssue("image_sources", "DP gateway tasks require the fixed role sources, topology and observer")
    expected = fixed_listener(scope["role"], peers)
    if "dp_fixed_gateway" in profile and not valid_observation(profile["dp_fixed_gateway"], expected):
        raise AdmissionIssue("dp_gateway", "The fixed gateway registration differs from the approved peer listener")
    if enrollment:
        if "dp_gateway_profile_sha256" in recipe or profile.get("model_launch_authorized") is not False:
            raise AdmissionIssue("dp_gateway", "Provisional carrier registration cannot authorize a model")
        return
    pin = recipe.get("dp_gateway_profile_sha256")
    if (not isinstance(pin, str) or not re.fullmatch("[0-9a-f]{64}", pin)
            or "dp_fixed_gateway" not in profile
            or any(k not in profile for k in ("relay_container_id", "relay_image_digest", "relay_command_digest"))
            or profile.get("model_launch_authorized", True) is not True):
        raise AdmissionIssue("dp_gateway", "A complete reviewed gateway registration is required for the model role")
    from .pd_site_gateway_control import gateway_profile_sha256

    if pin != gateway_profile_sha256(scope, profile):
        raise AdmissionIssue("dp_gateway", "The approved role gateway differs from the current site registration")


def valid_observation(record, expected):
    if (not isinstance(record, dict) or set(record) != {"host_pid", "cmdline_sha256", "runtime_sha256", "netns", "listener"}
            or type(record["host_pid"]) is not int or not 1 <= record["host_pid"] < 2**31
            or any(not isinstance(record[k], str) or not re.fullmatch("[0-9a-f]{64}", record[k]) for k in ("cmdline_sha256", "runtime_sha256"))
            or not isinstance(record["netns"], list) or len(record["netns"]) != 2 or any(type(n) is not int or n <= 0 for n in record["netns"])):
        return False
    entry = record["listener"]
    return (isinstance(entry, dict) and set(entry) == {"inode", "address", "port"} and type(entry["inode"]) is int
            and entry["inode"] > 0 and type(entry["port"]) is int and (entry["address"], entry["port"]) == expected)


def fixed_listener(role, peers):
    peer, port = {"prefill": ("decode", "api"), "decode": ("prefill", "bootstrap")}[role]
    node, = [node for node in peers if node["role"] == peer]
    value = node["ports"][port]
    if type(value) is not int or not 1024 <= value <= 65535:
        raise ValueError("Invalid fixed peer port in the approved plan")
    return ROLES[peer], value


def _observe_proxy(init, holder, pid, command_sha256, expected, *, check_shm=False):
    if (type(pid) is not int or not 1 <= pid < 2**31 or not isinstance(command_sha256, str)
            or not re.fullmatch("[0-9a-f]{64}", command_sha256) or type(init) is not int or not 1 <= init < 2**31):
        raise ValueError("Expected the enrolled carrier, original host PID and reviewed proxy command SHA-256")
    ns = (Path("/proc") / str(init) / "ns/net").stat()
    netns = [ns.st_dev, ns.st_ino]
    process = Path("/proc") / str(pid)
    command = process / "cmdline"
    with runtime_watch({"init_pid": init, "role_pids": [pid]}, netns) as current:
        identity = current()
        if identity["container_id"] != holder or hashlib.sha256(_read(command, 131072)).hexdigest() != command_sha256:
            raise ValueError("Fixed peer listener process differs from its reviewed carrier or command")
        snapshot = listen_snapshot(pid)
        listeners = snapshot["listeners"]
        if check_shm:
            _check_tap_directory(process, Path("/proc") / str(init))
        if (len(listeners) != 1 or (listeners[0]["address"], listeners[0]["port"]) != expected
                or snapshot["net_ns"] != netns[1] or current() != identity
                or hashlib.sha256(_read(command, 131072)).hexdigest() != command_sha256):
            raise ValueError("The approved fixed peer listener is absent, shared or changed")
    return {"host_pid": pid, "cmdline_sha256": command_sha256, "runtime_sha256": identity["runtime_sha256"],
            "netns": netns, "listener": listeners[0]}


def _check_tap_directory(proxy, init):
    from .pd_site_gateway_observer import GATEWAY_UID

    for process in (proxy, init):
        status = _read(process / "status", 65536)
        uids = re.findall(rb"^Uid:[ \t]+(\d+)[ \t]+(\d+)[ \t]+(\d+)[ \t]+(\d+)$", status, re.M)
        if len(uids) == 1 and all(int(uid) == GATEWAY_UID for uid in uids[0]):
            descriptor = os.open(process / "root/dev/shm", os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.stat(".", dir_fd=descriptor)
            finally:
                os.close(descriptor)
            return
    raise ValueError("Neither the fixed proxy nor the relay init provides a process under the gateway UID")


def observe(backend, scope, profile, holder, pid, command_sha256):
    from .pd_site_docker import _inspect

    if holder != profile["relay_container_id"]:
        raise ValueError("Expected the enrolled relay container")
    init = _inspect(backend.docker, "container", holder)["State"]["Pid"]
    expected = fixed_listener(scope["role"], profile["recipe"]["peers"])
    return _observe_proxy(init, holder, pid, command_sha256, expected)


def verify_visibility(scope, material, pin):
    from .pd_site_gateway_control import gateway_profile_sha256
    from .pd_site_gateway_observer import GATEWAY_UID

    if (type(material) is not dict or set(material) != {"holder_init_pid", "observer_uid", "dp_fixed_gateway",
            "relay_container_id", "relay_image_digest", "relay_command_digest"} or not hasattr(os, "O_PATH")
            or type(material["observer_uid"]) is not int or material["observer_uid"] in (0, GATEWAY_UID)
            or material["observer_uid"] != os.geteuid() or gateway_profile_sha256(scope, material) != pin):
        raise ValueError("Gateway visibility requires the original local enrollment and its independent observer UID")
    registered = material["dp_fixed_gateway"]
    entry = registered.get("listener") if type(registered) is dict else None
    peer = "decode" if scope["role"] == "prefill" else "prefill"
    if type(entry) is not dict or type(entry.get("port")) is not int or not 1024 <= entry["port"] <= 65535:
        raise ValueError("Invalid enrolled gateway listener")
    expected = ROLES[peer], entry["port"]
    if not valid_observation(registered, expected):
        raise ValueError("Invalid enrolled fixed proxy observation")
    actual = _observe_proxy(material["holder_init_pid"], material["relay_container_id"], registered["host_pid"],
                            registered["cmdline_sha256"], expected, check_shm=True)
    if actual != registered:
        raise ValueError("Independent observer found a different fixed gateway generation or listener")


def check_live(backend, scope, profile, holder):
    from .pd_site_protocol import AdmissionIssue

    registered = profile["dp_fixed_gateway"]
    try:
        actual = observe(backend, scope, profile, holder, registered["host_pid"], registered["cmdline_sha256"])
    except (OSError, ValueError) as error:
        raise AdmissionIssue("dp_gateway", str(error)) from error
    if actual != registered:
        raise AdmissionIssue("dp_gateway", "The fixed peer gateway process, namespace or listening socket was replaced")


def enrollment(backend, task_id, pid, command_sha256, deadline):
    from .pd_site_docker import _holder, _inspect, _local_path, _node_lock
    from .pd_site_gateway_control import gateway_profile_sha256

    profile, scope = backend._admin_scope(task_id, allow_gateway_enrollment=True)
    if profile["recipe"].get("pd_dp_protocol") != PROTOCOL:
        raise ValueError("Fixed gateway registration requires the managed two-group protocol")
    if any(not profile.get(k) for k in ("relay_container_id", "relay_image_digest", "relay_command_digest")):
        raise ValueError("Register the prepared relay before checking its fixed gateway")
    with _node_lock(_local_path(profile["executor_root"]), scope["executor_epoch"]):
        backend._daemon(profile["daemon_id"])
        holder = _holder(backend.docker, profile, scope, deadline)
        init = _inspect(backend.docker, "container", holder)["State"]["Pid"]
        observed = _observe_proxy(init, holder, pid, command_sha256, fixed_listener(scope["role"], profile["recipe"]["peers"]))
        visibility = {k: profile[k] for k in ("relay_container_id", "relay_image_digest", "relay_command_digest")}
        visibility.update(holder_init_pid=init, observer_uid=profile["capture"]["observer_uid"], dp_fixed_gateway=observed)
        digest = gateway_profile_sha256(scope, visibility)
    return {"dp_fixed_gateway": observed, "dp_gateway_profile_sha256": digest,
            "gateway_visibility": visibility, "evidence_scope": "local_peer_listener", "model_launch_authorized": False}
