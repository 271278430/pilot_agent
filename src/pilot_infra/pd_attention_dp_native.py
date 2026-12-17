"""Observe native listeners created by the pinned SGLang DP transfer-engine initializer."""

import hashlib
import inspect
import textwrap

from . import pd_model_transport_ports as ports
from .pd_attention_dp_sources import CANDIDATE_ENGINE, ENGINE, ORIGINAL_ENGINE

_INIT = "        self.initialize(\n"
_SESSION = "        ).to_host_port_str()\n"
_BEFORE = """        self._pilot_dp2_native = None
        try:
            capture = _pilot_dp2_endpoint_tools()
            tcp = os.environ.get("MC_FORCE_TCP") == "1" and envs.MOONCAKE_PROTOCOL.get() == "tcp"
            before = capture[0](os.getpid()) if tcp and self.hostname in ("127.0.0.2", "127.0.0.3") else None
        except Exception:
            before = None
"""
_AFTER = """        if before is not None:
            try:
                self._pilot_dp2_native = _pilot_dp2_endpoints(self, before, *capture)
            except Exception:
                pass
"""


def _pilot_dp2_endpoints(engine, before, snapshot, identify):
    import os
    import threading

    after = snapshot(os.getpid())
    address = engine.hostname
    role = {"127.0.0.2": "prefill", "127.0.0.3": "decode"}[address]
    rpc = engine.engine.get_rpc_port()
    ends = identify(before, after, rpc, role)
    if (engine.session_id != f"{address}:{rpc}" or type(engine.gpu_id) is not int or engine.gpu_id not in (0, 1)
            or after["pid"] != os.getpid()):
        raise ValueError("Native session or device differs from its initialization")
    return {"role": role, "gpu_id": engine.gpu_id, "session_id": engine.session_id,
            "initializer_tid": threading.get_native_id(), "pid": after["pid"], "start_ticks": after["start_ticks"],
            "pid_ns": after["pid_ns"], "net_ns": after["net_ns"], "rpc": ends["rpc"], "data_candidate": ends["data"]}


def _endpoint_tools():
    functions = (ports._integer, ports._read, ports._identity, ports._socket_inodes,
                 ports.listen_snapshot, ports._endpoint, ports.identify_listeners)
    body = "\n".join(inspect.getsource(function) for function in functions)
    imports = "import ipaddress, os, re, sys\nfrom pathlib import Path\n"
    constants = f"ROLES = {ports.ROLES!r}\nPROCESS_KEYS = {ports.PROCESS_KEYS!r}\n"
    return "def _pilot_dp2_endpoint_tools():\n" + textwrap.indent(
        imports + constants + body + "\nreturn listen_snapshot, identify_listeners\n", "    ")


def instrument_native_engine(original):
    if type(original) is not bytes or hashlib.sha256(original).hexdigest() != ORIGINAL_ENGINE:
        raise ValueError("The DP native transfer engine must match the original release")
    source = original.decode("utf-8")
    entry = "class MooncakeTransferEngine:"
    if any(source.count(point) != 1 for point in (_INIT, _SESSION, entry)):
        raise ValueError("Unexpected DP transfer engine initializer")
    helpers = _endpoint_tools() + "\n" + inspect.getsource(_pilot_dp2_endpoints) + "\n\n"
    candidate = source.replace(entry, helpers + entry).replace(_INIT, _BEFORE + _INIT).replace(_SESSION, _SESSION + _AFTER)
    compile(candidate, ENGINE, "exec")
    encoded = candidate.encode()
    if hashlib.sha256(encoded).hexdigest() != CANDIDATE_ENGINE:
        raise ValueError("The DP native listener candidate differs from review")
    return encoded


def native_listener_identity(facts, role, manager):
    fields = {"role", "gpu_id", "session_id", "initializer_tid", "pid", "start_ticks",
              "pid_ns", "net_ns", "rpc", "data_candidate"}
    if (role not in ports.ROLES or not isinstance(facts, dict) or set(facts) != fields or facts["role"] != role
            or type(facts["gpu_id"]) is not int or facts["gpu_id"] not in (0, 1) or not isinstance(manager, dict)
            or not ports._integer(manager.get("host_pid"), 2, 2**31-1)
            or not ports._integer(facts["initializer_tid"], 1, 2**31-1)
            or any(not ports._integer(facts[k], 1) for k in ports.PROCESS_KEYS)
            or not all(ports._endpoint(facts[k], role) for k in ("rpc", "data_candidate"))):
        raise ValueError("Incomplete native listener or manager identity")
    rpc, data = facts["rpc"], facts["data_candidate"]
    endpoint = manager.get("endpoint")
    if (not isinstance(endpoint, list) or len(endpoint) != 2 or endpoint[0] != ports.ROLES[role]
            or not ports._integer(endpoint[1], 1024, 65535) or not ports._integer(manager.get("socket_inode"), 1)
            or facts["session_id"] != f"{endpoint[0]}:{rpc['port']}"
            or len({rpc["port"], data["port"], endpoint[1]}) != 3
            or len({rpc["inode"], data["inode"], manager["socket_inode"]}) != 3):
        raise ValueError("Manager, RPC and native data sockets must have separate identities")
    return {"session_id": facts["session_id"], "manager": {"address": endpoint[0], "port": endpoint[1], "inode": manager["socket_inode"]},
            "rpc": rpc, "data": data}


def observed_native_listeners(facts, role, manager, native_lines, *, proc_root="/proc"):
    identities = native_listener_identity(facts, role, manager)
    if (type(native_lines) is not list or len(native_lines) > 8192
            or any(type(line) is not str or len(line) > 4096 for line in native_lines)):
        raise ValueError("Incomplete native initialization log")
    current = ports.listen_snapshot(manager["host_pid"], proc_root)
    if (any(current[k] != facts[k] for k in ports.PROCESS_KEYS)
            or any(current["listeners"].count(identities[k]) != 1 for k in ("manager", "rpc", "data"))):
        raise ValueError("The current process no longer owns the reviewed transfer sockets")
    ports.native_data_log(native_lines, {"tid": facts["initializer_tid"], "data": identities["data"]})
    return identities
