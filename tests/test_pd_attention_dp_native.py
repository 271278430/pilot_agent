import ast
import copy
import os
import sys
import threading
import zipfile
from types import ModuleType, SimpleNamespace

import pytest

from pilot_infra import pd_attention_dp_native as native
from pilot_infra import pd_model_transport_ports as ports


def native_state():
    process = {"pid": os.getpid(), "start_ticks": 81, "pid_ns": 83, "net_ns": 85}
    manager, rpc, data = [{"port": 30500+i, "address": "127.0.0.3", "inode": 501+i} for i in range(3)]
    before = {**process, "listeners": [manager]}
    after = {**process, "listeners": [manager, rpc, data]}
    scope = {"host_pid": os.getpid(), "endpoint": [manager["address"], manager["port"]], "socket_inode": manager["inode"]}
    return before, after, scope


def test_official_dp2_native_initializer_binds_session_and_both_new_socket_inodes(monkeypatch):
    import hashlib

    wheel = os.environ.get("PILOT_TEST_SGLANG_0517_WHEEL")
    if not wheel:
        pytest.skip("Set PILOT_TEST_SGLANG_0517_WHEEL to the pinned release artifact")
    with zipfile.ZipFile(wheel) as bundle:
        original = bundle.read("sglang/" + native.ENGINE)
    candidate = native.instrument_native_engine(original)
    assert hashlib.sha256(candidate).hexdigest() == native.CANDIDATE_ENGINE
    with pytest.raises(ValueError, match="original"):
        native.instrument_native_engine(original + b" ")
    module = ast.parse(candidate)
    cls = next(n for n in module.body if getattr(n, "name", "") == "MooncakeTransferEngine")
    cls.body = [n for n in cls.body if getattr(n, "name", "") in {"__init__", "initialize"}]
    funcs = [n for n in module.body if getattr(n, "name", "").startswith("_pilot_dp2_")]
    before, after, _ = native_state()
    snapshots = iter([before, after])
    calls = []
    class Engine:
        def get_rpc_port(self):
            return 30501
        def initialize(self, host, mode, protocol, device):
            calls.append((host, mode, protocol, device))
            return 0
    package = ModuleType("mooncake.engine")
    package.TransferEngine = Engine
    monkeypatch.setitem(sys.modules, "mooncake.engine", package)
    monkeypatch.setenv("MC_FORCE_TCP", "1")
    envs = SimpleNamespace(MOONCAKE_PROTOCOL=SimpleNamespace(get=lambda: "tcp"),
                           ENABLE_ASCEND_TRANSFER_WITH_MOONCAKE=SimpleNamespace(get=lambda: False))
    ns = {"os": os, "envs": envs,
          "NetworkAddress": lambda host, port: SimpleNamespace(to_host_port_str=lambda: f"{host}:{port}")}
    source = ast.Module(body=[*ast.parse("from __future__ import annotations").body, *funcs, cls], type_ignores=[])
    exec(compile(source, native.ENGINE, "exec"), ns)
    ns["_pilot_dp2_endpoint_tools"] = lambda: (lambda pid: next(snapshots), ports.identify_listeners)
    engine = ns["MooncakeTransferEngine"]("127.0.0.3", 1)
    assert calls == [("127.0.0.3", "P2PHANDSHAKE", "tcp", "")]
    assert engine._pilot_dp2_native["rpc"] == after["listeners"][1]
    assert engine._pilot_dp2_native["data_candidate"] == after["listeners"][2]
    assert engine._pilot_dp2_native["session_id"] == engine.session_id == "127.0.0.3:30501"
    assert engine._pilot_dp2_native["initializer_tid"] == threading.get_native_id()
    assert ns["MooncakeTransferEngine"]("127.0.0.3", 0)._pilot_dp2_native is None


@pytest.mark.parametrize("fault", ["none", "restarted", "replaced", "wrong_role", "same_listener", "session", "wrong_log", "reused_tid"])
def test_native_recheck_requires_the_three_live_sockets_and_matching_initializer_log(monkeypatch, fault):
    before, after, manager = native_state()
    wrapper = SimpleNamespace(hostname="127.0.0.3", gpu_id=1, session_id="127.0.0.3:30501",
                              engine=SimpleNamespace(get_rpc_port=lambda: 30501))
    facts = native._pilot_dp2_endpoints(wrapper, before, lambda pid: after, ports.identify_listeners)
    current = copy.deepcopy(after)
    monkeypatch.setattr(ports, "listen_snapshot", lambda pid, root: current)
    line = f"I1207 01:06:55.123456 {facts['initializer_tid']} tcp_transport.cpp:432] TcpTransport: listen on port 30502"
    logs = [line]
    if fault == "restarted":
        current["start_ticks"] += 1
    elif fault == "replaced":
        current["listeners"][-1]["inode"] += 1
    elif fault == "wrong_role":
        facts["role"] = "prefill"
    elif fault == "same_listener":
        manager["socket_inode"] = facts["rpc"]["inode"]
    elif fault == "session":
        facts["session_id"] = "127.0.0.3:30502"
    elif fault == "wrong_log":
        logs = [line.replace("30502", "30500")]
    elif fault == "reused_tid":
        logs *= 2
    if fault == "none":
        observed = native.observed_native_listeners(facts, "decode", manager, logs)
        assert [observed[k] for k in ("manager", "rpc", "data")] == current["listeners"]
        assert observed["session_id"] == wrapper.session_id
    else:
        with pytest.raises(ValueError):
            native.observed_native_listeners(facts, "decode", manager, logs)
