"""Join the independent model gateway receipts to one committed pair of DP2 rank windows."""

import hashlib
import json
import re

from .pd_site_gateway import MAX_DATA, MAX_WRITES, _tcp_address
from .pd_site_gateway_control import HOLDER_FIELDS, PROTOCOL, guest_program, route_binding
from .pd_transfer_probe import OK


def _sha(value):
    return type(value) is str and re.fullmatch("[0-9a-f]{64}", value) is not None


def verified_gateway_pair(prefill, decode, send, room):
    def require(ok):
        if not ok:
            raise ValueError("Incomplete request-owned gateway transfer")

    windows = {"prefill": prefill, "decode": decode}
    holders, ranks, receipts = {}, {}, {}
    program = hashlib.sha256(guest_program().encode()).hexdigest()
    process_keys = {"pid", "pid_ns", "net_ns", "start_ticks"}
    for role, window in windows.items():
        receipt = window["gateway_receipt"]
        require(window["pd_dp_protocol"] == "attention_dp2_gateway_v1" and receipt["protocol"] == PROTOCOL
                and set(receipt) == {"protocol", "scope", "request_id", "route_sha256", "gateway", "streams"}
                and receipt["scope"] == window["scope"] and receipt["request_id"] == window["request_id"]
                and type(receipt["streams"]) is list and 1 <= len(receipt["streams"]) <= 256)
        gateway = receipt["gateway"]
        require(set(gateway) == HOLDER_FIELDS | {"holder_init_pid", "host_pid", "process", "program_sha256"}
                and gateway["program_sha256"] == program and gateway["holder_id"] != window["engine_identity"]["container_id"]
                and all(type(gateway[k]) is int and gateway[k] > 1 for k in ("holder_init_pid", "host_pid"))
                and gateway["holder_init_pid"] != gateway["host_pid"] and set(gateway["process"]) == process_keys
                and all(type(v) is int and v > 0 for v in gateway["process"].values())
                and gateway["process"]["net_ns"] == gateway["netns"][1])
        receipts[role] = receipt
        holders[role] = {k: gateway[k] for k in HOLDER_FIELDS}
        ranks[role] = window["before"]["ranks"]
        require(gateway["host_pid"] not in {window["route_pid"], *(r["host_pid"] for r in ranks[role])})
    route, ports = route_binding(prefill["scope"], {"request_id": prefill["request_id"], "holders": holders, "ranks": ranks})
    flows = {}
    for role, receipt in receipts.items():
        require(receipt["route_sha256"] == route and send["room"] == room)
        records, seen_inodes, total, count = {}, set(), 0, 0
        gateway = receipt["gateway"]
        for stream in receipt["streams"]:
            require(set(stream) == {"id", "origin", "destination_rank", "service", "connection", "forward", "reverse", "writes"})
            ident, origin, service = stream["id"], stream["origin"], stream["service"]
            require(type(ident) is str and re.fullmatch("[a-f0-9]{32}", ident) and ident not in records
                    and origin in ("prefill", "decode") and service in ("manager", "rpc", "data"))
            destination = "decode" if origin == "prefill" else "prefill"
            require(type(stream["destination_rank"]) is int and stream["destination_rank"] == windows[destination]["active_group"])
            conn = stream["connection"]
            require(set(conn) == {"rank", "gateway_pid", "gateway_process", "gateway_inode", "gateway_endpoint",
                                  "engine_pid", "engine_process", "engine_inode", "engine_endpoint"})
            rank = ranks[role][windows[role]["active_group"]]
            require(type(conn["rank"]) is int and conn["rank"] == rank["rank"] and conn["gateway_pid"] == gateway["host_pid"]
                    and conn["gateway_process"] == gateway["process"] and conn["engine_pid"] == rank["host_pid"]
                    and conn["engine_process"] == {k: rank["native_init"][k] for k in process_keys}
                    and conn["gateway_endpoint"] != conn["engine_endpoint"] and _tcp_address(conn["engine_endpoint"])
                    and _tcp_address(conn["gateway_endpoint"])
                    and (conn["gateway_endpoint"] if role == origin else conn["engine_endpoint"]) == ports[destination][stream["destination_rank"]][service])
            inodes = [conn["gateway_inode"], conn["engine_inode"]]
            require(all(type(i) is int and i > 0 for i in inodes) and len(set(inodes)) == 2 and not seen_inodes.intersection(inodes))
            seen_inodes.update(inodes)
            for side in ("forward", "reverse"):
                sample = stream[side]
                require(set(sample) == {"bytes", "sha256"} and type(sample["bytes"]) is int and 0 <= sample["bytes"] <= MAX_DATA+8*1024**2
                        and _sha(sample["sha256"]) and (sample["bytes"] != 0 or sample["sha256"] == hashlib.sha256(b"").hexdigest()))
                total += sample["bytes"]
            writes = stream["writes"]
            require(type(writes) is list and len(writes) <= MAX_WRITES-count and total <= MAX_DATA+8*1024**2
                    and stream["forward"]["bytes"] + stream["reverse"]["bytes"] > 0)
            if service == "data":
                require(origin == "prefill" and writes and all(set(w) == {"range_sha256", "bytes", "payload_sha256"}
                        and _sha(w["range_sha256"]) and _sha(w["payload_sha256"]) and type(w["bytes"]) is int
                        and 0 < w["bytes"] <= MAX_DATA for w in writes)
                        and stream["forward"]["bytes"] == sum(w["bytes"]+24 for w in writes)
                        and stream["reverse"]["bytes"] == len(writes)*len(OK)
                        and stream["reverse"]["sha256"] == hashlib.sha256(OK*len(writes)).hexdigest())
            else:
                require(not writes)
            count += len(writes)
            records[ident] = {k: stream[k] for k in stream if k != "connection"}
        require(list(records) == sorted(records))
        flows[role] = records
    require(flows["prefill"] == flows["decode"])
    streams = list(flows["prefill"].values())
    require({s["service"] for s in streams} == {"manager", "rpc", "data"}
            and {s["origin"] for s in streams if s["service"] == "manager" and s["forward"]["bytes"]} == {"prefill", "decode"}
            and any(s["service"] == "rpc" and s["origin"] == "prefill" and s["forward"]["bytes"] and s["reverse"]["bytes"] for s in streams))
    writes = [w for s in streams for w in s["writes"]]
    ranges = sorted(w["range_sha256"] for w in writes)
    require(len(ranges) == len(set(ranges)) and sum(w["bytes"] for w in writes) == send["bytes"] <= MAX_DATA
            and hashlib.sha256(json.dumps(ranges, separators=(",", ":")).encode()).hexdigest() == send["wire_ranges_sha256"])
    return True
