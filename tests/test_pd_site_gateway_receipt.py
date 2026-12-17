import copy
import hashlib
import struct

import pytest

from pilot_infra import pd_attention_dp_runtime as runtime
from pilot_infra.pd_attention_dp import _pilot_dp_wire_ranges
from pilot_infra.pd_attention_dp_sources import attention_dp_candidate_sources
from pilot_infra.pd_site_gateway_control import PROTOCOL, guest_program, route_binding
from pilot_infra.pd_transfer_probe import OK
from tests.test_pd_attention_dp_runtime import facts


def prepared_windows():
    windows = {role: facts(role) for role in ("prefill", "decode")}
    holders, ranks, gateways = {}, {}, {}
    for n, (role, window) in enumerate(windows.items(), 2):
        window["pd_dp_protocol"] = "attention_dp2_gateway_v1"
        window["source_sha256"] = attention_dp_candidate_sources(role, gateway=True)
        ip = f"127.0.0.{n}"
        rows = ranks[role] = window["before"]["ranks"]
        holders[role] = {"profile_sha256": str(n)*64, "holder_id": str(n+1)*64, "holder_runtime_sha256": str(n+2)*64, "netns": [1, 400+n]}
        gateways[role] = {**holders[role], "host_pid": 301+n, "holder_init_pid": 400+n,
                          "process": {"pid": 8, "start_ticks": 35, "pid_ns": 300+n, "net_ns": 400+n},
                          "program_sha256": hashlib.sha256(guest_program().encode()).hexdigest()}
        for i, row in enumerate(rows):
            def endpoint(port, inode, i=i, ip=ip):
                return {"address": ip, "port": port+i, "inode": inode+i}
            manager, rpc, data = endpoint(41000, 1800), endpoint(42000, 1900), endpoint(43000, 2000)
            row["endpoint"] = [ip, manager["port"]]
            row["native_init"] = {"role": role, "gpu_id": i, "pid": 30+i, "start_ticks": 22+i, "pid_ns": 88, "net_ns": 400+n,
                                  "initializer_tid": 4000+i, "rpc": rpc, "data_candidate": data, "session_id": f"{ip}:{rpc['port']}"}
            row["native_listeners"] = {"session_id": row["native_init"]["session_id"], "manager": manager, "rpc": rpc, "data": data}
        window["after"] = copy.deepcopy(window["before"])
    for role, window in windows.items():
        peer = "decode" if role == "prefill" else "prefill"
        row = ranks[role][window["active_group"]]
        target = ranks[peer][windows[peer]["active_group"]]
        for p in window["packets"][1:]:
            e = p["event"]
            e["endpoint"] = row["endpoint"]
            if "peer" in e:
                e["peer"] = target["endpoint"]
            if "session" in e:
                e["session"] = ranks["decode"][windows["decode"]["active_group"]]["native_init"]["session_id"]
            if e["kind"] in ("metadata_sent", "kv_written"):
                e["native_init"] = row["native_init"]
            if e["kind"] == "kv_written":
                e["wire_ranges_sha256"] = _pilot_dp_wire_ranges([[2200, 1100, 2], [2202, 1200, 2]])
    route, ports = route_binding(windows["prefill"]["scope"], {"request_id": windows["prefill"]["request_id"], "holders": holders, "ranks": ranks})
    def sized(size):
        return {"bytes": size, "sha256": hashlib.sha256(bytes(size)).hexdigest()}
    for role, window in windows.items():
        gw = gateways[role]
        streams = []
        for i, (origin, dest, service) in enumerate([("prefill", "decode", "manager"), ("decode", "prefill", "manager"),
                                                    ("prefill", "decode", "rpc"), ("prefill", "decode", "data")], 1):
            group = windows[dest]["active_group"]
            native = ranks[role][window["active_group"]]["native_init"]
            endpoint = ports[dest][group][service]
            ephemeral = ["127.0.0.1", 52000+i]
            writes = [] if service != "data" else [
                {"range_sha256": hashlib.sha256(struct.pack("<QQ", addr, 2)).hexdigest(), "bytes": 2,
                 "payload_sha256": hashlib.sha256(b"xy").hexdigest()} for addr in (1100, 1200)]
            streams.append({"id": f"{i:032x}", "origin": origin, "destination_rank": group, "service": service,
                            "writes": writes, "forward": sized(52 if writes else 32),
                            "reverse": {"bytes": 16, "sha256": hashlib.sha256(OK*2).hexdigest()} if writes else sized(17),
                            "connection": {"rank": window["active_group"], "engine_process": {k: native[k] for k in ("pid", "start_ticks", "pid_ns", "net_ns")},
                                           "gateway_process": gw["process"], "gateway_pid": gw["host_pid"],
                                           "engine_pid": ranks[role][window["active_group"]]["host_pid"],
                                           "gateway_inode": 700+i, "engine_inode": 800+i,
                                           "gateway_endpoint": endpoint if role == origin else ephemeral,
                                           "engine_endpoint": ephemeral if role == origin else endpoint}})
        window["gateway_receipt"] = {"protocol": PROTOCOL, "scope": window["scope"], "request_id": window["request_id"],
                                     "route_sha256": route, "gateway": gw, "streams": streams}
    return windows["prefill"], windows["decode"]


@pytest.mark.parametrize("change", ["none", "missing_peer", "swapped_tokens", "wrong_rank", "same_ports_other_pid", "same_bytes_other_data",
                                    "wrong_range", "wrong_lease", "missing_rpc", "missing_manager", "unacked", "old_protocol", "stale_holder"])
def test_only_request_owned_end_to_end_streams_can_verify_a_model_transfer(change):
    prefill, decode = prepared_windows()
    src = prefill["gateway_receipt"]["streams"]
    dst = decode["gateway_receipt"]["streams"]
    if change == "missing_peer":
        del decode["gateway_receipt"]
    elif change == "swapped_tokens":
        dst[-1]["id"], dst[-2]["id"] = dst[-2]["id"], dst[-1]["id"]
    elif change == "wrong_rank":
        dst[-1]["connection"]["rank"] = 1
    elif change == "same_ports_other_pid":
        src[-1]["connection"]["engine_pid"] += 1
    elif change == "same_bytes_other_data":
        dst[-1]["writes"][0]["payload_sha256"] = "e"*64
    elif change == "wrong_range":
        for role in (src, dst):
            role[-1]["writes"][0]["range_sha256"] = "e"*64
    elif change == "wrong_lease":
        decode["gateway_receipt"]["scope"] = {**decode["scope"], "run_id": "f"*32}
    elif change in ("missing_rpc", "missing_manager"):
        for role in (src, dst):
            del role[2 if change == "missing_rpc" else 1]
    elif change == "unacked":
        for role in (src, dst):
            role[-1]["reverse"]["bytes"] = 8
    elif change == "old_protocol":
        for window in (prefill, decode):
            window["pd_dp_protocol"] = "attention_dp2_tcp_v1"
            window["source_sha256"] = attention_dp_candidate_sources(window["scope"]["role"])
    elif change == "stale_holder":
        decode["gateway_receipt"]["gateway"]["holder_id"] = "f"*64
    result = runtime.compare_attention_dp_windows(prefill, decode)
    assert result["formal_acceptance"] == (change == "none")
    if change in ("none", "missing_peer", "old_protocol"):
        assert result["status"] == "matched"
