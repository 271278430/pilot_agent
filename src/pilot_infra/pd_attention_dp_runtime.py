"""Inspect the physical owners of both attention DP2 transport endpoints."""

import ipaddress
import re
import sys
import time
from pathlib import Path

from .fleet_worker import calibration_process_memory
from .pd_attention_dp_native import native_listener_identity, observed_native_listeners
from .pd_attention_dp_sources import attention_dp_candidate_sources
from .pd_site_capture import _SiteCapture, _write_once
from .pd_site_content import valid_content
from .pd_site_decode import verify_sender_watermarks
from .pd_site_mtml import (
    MTML_VERSION,
    PCI_SBDF,
    musa_pci_sbdf,
    physical_device_uuids,
    valid_device_uuid,
)
from .pd_site_runtime import _role_holds_socket, runtime_watch, validate_watch


def _listener(proc, pid, endpoint):
    if type(endpoint) is not list or len(endpoint) != 2:
        raise ValueError("A DP2 manager needs its bound IPv4 endpoint")
    ip, port = endpoint
    address = ipaddress.IPv4Address(ip)
    if type(ip) is not str or str(address) != ip or address.is_unspecified or type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("Invalid DP2 manager endpoint")
    ipv4 = address.packed
    tables = {"tcp": ipv4, "tcp6": bytes(10) + b"\xff\xff" + ipv4}
    inodes = []
    for table, packed in tables.items():
        local = "".join(f"{int.from_bytes(packed[i:i+4], sys.byteorder):08X}" for i in range(0, len(packed), 4)) + f":{port:04X}"
        try:
            with (proc / str(pid) / "net" / table).open("rb") as stream:
                raw = stream.read(2 * 1024**2 + 1)
        except FileNotFoundError:
            if table == "tcp6":
                continue
            raise
        lines = raw.splitlines()
        if len(raw) > 2 * 1024**2 or not lines or b"local_address" not in lines[0] or b"inode" not in lines[0]:
            raise ValueError("Incomplete engine TCP listener observation")
        for line in lines[1:]:
            row = line.decode("ascii").split()
            if len(row) < 10:
                raise ValueError("Invalid engine TCP listener table")
            if row[1] == local and row[3] == "0A":
                if not row[9].isdecimal() or int(row[9]) <= 0:
                    raise ValueError("Missing listener inode")
                inodes.append(row[9])
    if len(inodes) != 1:
        raise ValueError("Endpoint does not have a unique listening socket in the engine namespace")
    return inodes[0]


def observe_attention_dp_processes(binding, endpoints):
    watch, pids, gpus = binding["engine_watch"], binding["rank_pids"], binding["gpu_ids"]
    validate_watch(watch)
    if (type(pids) is not list or type(gpus) is not list or type(endpoints) is not list
            or len(pids) != 2 or len(gpus) != 2 or len(endpoints) != 2 or endpoints[0] == endpoints[1]
            or any(type(g) is not int or not 0 <= g <= 127 for g in gpus) or gpus[0] == gpus[1]
            or any(type(p) is not int or p <= 1 for p in [binding["route_pid"], *pids])
            or len({binding["route_pid"], *pids}) != 3 or set(watch["role_pids"]) != {binding["route_pid"], *pids}):
        raise ValueError("DP2 requires two different worker processes, devices and endpoints")
    proc = Path("/proc")

    def sample():
        devices, memory = calibration_process_memory("musa")
        selected = [devices[gpu] for gpu in gpus]
        addresses = {gpu: musa_pci_sbdf(identity) for gpu, identity in devices.items()}
        if len(set(addresses.values())) != len(addresses):
            raise ValueError("MUSA driver inventory has duplicate PCI devices")
        uuids = physical_device_uuids([addresses[gpu] for gpu in gpus])
        if {pid for pid, allocations in memory.items() if allocations.keys() & set(selected)} != set(pids):
            raise ValueError("One GPU process per reviewed DP2 device is required")
        ranks = []
        for rank, (pid, gpu, allocation, endpoint) in enumerate(zip(pids, gpus, selected, endpoints, strict=True)):
            if set(memory[pid]) != {allocation}:
                raise ValueError("Worker is not resident exclusively on its assigned physical device")
            inode = _listener(proc, pid, endpoint)
            if [p for p in watch["role_pids"] if _role_holds_socket(proc, [p], inode)] != [pid]:
                raise ValueError("DP2 manager endpoint belongs to a different process")
            row = {"rank": rank, "gpu_id": gpu, "pci_sbdf": addresses[gpu], "gpu_uuid": uuids[rank], "host_pid": pid,
                   "endpoint": list(endpoint), "socket_inode": int(inode)}
            if "rank_native" in binding:
                native = binding["rank_native"]
                if (type(native) is not list or len(native) != 2 or type(native[rank]) is not dict
                        or set(native[rank]) != {"initialization", "native_lines"}
                        or native[rank]["initialization"].get("gpu_id") != rank):
                    raise ValueError("Incomplete per-process native engine enrollment")
                row["native_listeners"] = observed_native_listeners(native[rank]["initialization"], binding["scope"]["role"], row,
                                                                     native[rank]["native_lines"])
                row["native_init"] = native[rank]["initialization"]
            ranks.append(row)
        return ranks

    with runtime_watch(watch, binding["engine_netns"]) as generation:
        identity = generation()
        if identity != binding["engine_identity"] or time.time() >= binding["lease_deadline"]:
            raise ValueError("The enrolled DP2 engine is unavailable")
        ranks = sample()
        if ranks != sample() or generation() != identity or time.time() >= binding["lease_deadline"]:
            raise ValueError("DP2 engine, physical device or listener changed during observation")
    return {"engine_identity": identity, "ranks": ranks, "mtml_version": MTML_VERSION, "request_transport_verified": False}


class AttentionDPDiagnosticCapture(_SiteCapture):
    counters = True

    def __init__(self, root, scope, marker, lease_deadline, *, protocol="attention_dp2_tcp_v1", **options):
        self.role = scope["role"]
        if protocol not in ("attention_dp2_tcp_v1", "attention_dp2_gateway_v1"):
            raise ValueError("Unknown DP2 observation protocol")
        self.protocol = protocol
        self.audit = None
        self.sources = attention_dp_candidate_sources(self.role, gateway=True) if protocol == "attention_dp2_gateway_v1" else attention_dp_candidate_sources(self.role)
        super().__init__(root, scope, marker, lease_deadline, **options)

    def arm(self, frozen):
        with self.lock:
            if (self.closed or self.frozen is not None or self.failed or frozen.get("scope") != self.scope
                    or frozen.get("pd_dp_protocol") != self.protocol or frozen.get("loaded_sources") != self.sources
                    or type(frozen.get("engine_uid")) is not int or frozen["engine_uid"] <= 0):
                raise ValueError("A fresh, independently enrolled DP2 engine is required")
            self.generation = self.resources.enter_context(runtime_watch(frozen["engine_watch"], frozen["engine_netns"]))
            try:
                self.before = observe_attention_dp_processes(frozen, frozen["rank_endpoints"])
                if self.generation() != self.before["engine_identity"]:
                    raise ValueError("DP2 generation changed before arming")
                super().arm(frozen)
            except BaseException:
                self.close()
                raise

    def collect(self, request):
        with self.lock:
            if self.closed or self.failed or self.thread is None:
                raise ValueError("Original DP2 capture is unavailable")
            identity = self.frozen["engine_identity"]
            until = request.get("expires_at")
            if (request.get("protocol") != "pilot-pd-site-v1" or request.get("action") != "collect"
                    or request.get("scope") != self.scope or request.get("body") != {"request_id": self.marker, "engine_identity": identity}
                    or type(request.get("nonce")) is not str or not re.fullmatch("[0-9a-f]{32}", request["nonce"])
                    or type(until) not in (int, float) or not time.time() < until <= self.lease):
                raise ValueError("Foreign or expired DP2 request cannot seal a capture")
            try:
                window = self._seal(self.frozen, self.marker)
                after = observe_attention_dp_processes(self.frozen, self.frozen["rank_endpoints"])
                if after != self.before or self.generation() != identity or time.time() >= until:
                    raise ValueError("DP2 rank generation, device or endpoint changed across the request")
                pids = {p["pid"] for p in window["packets"] if p["pid"] != self.frozen["route_pid"]}
                if len(pids) != 1 or not pids.issubset(self.frozen["rank_pids"]):
                    raise ValueError("Missing or competing attention DP2 request participants")
                group = self.frozen["rank_pids"].index(pids.pop())
                result = {**window, "packets": list(window["packets"]), "pd_dp_protocol": self.protocol, "before": self.before, "after": after,
                          "source_sha256": self.sources, "active_group": group, "formal_acceptance": False,
                          "route_pid": self.frozen["route_pid"], "engine_uid": self.frozen["engine_uid"]}
                if self.audit and self.audit.finished.wait(1) and self.audit.sealed:
                    result["gateway_receipt"] = self.audit.receipt
                _role_events(result, self.role)
                _write_once(self.folder, "dp2-window.json", result)
                return result
            finally:
                self.close()


def _role_events(window, role):
    def require(value):
        if not value:
            raise ValueError("Incomplete DP2 request evidence")
    protocol = window["pd_dp_protocol"]
    require(protocol in ("attention_dp2_tcp_v1", "attention_dp2_gateway_v1"))
    pins = attention_dp_candidate_sources(role, gateway=True) if protocol == "attention_dp2_gateway_v1" else attention_dp_candidate_sources(role)
    require(window["scope"]["role"] == role and window["formal_acceptance"] is False
            and type(window["request_id"]) is str and re.fullmatch("[0-9a-f]{32}", window["request_id"])
            and window["source_sha256"] == pins
            and window["complete"] is True and window["before"] == window["after"]
            and window["before"]["engine_identity"] == window["engine_identity"] and window["before"]["mtml_version"] == MTML_VERSION
            and window["before"]["request_transport_verified"] is False)
    packets = window["packets"]
    group = window["active_group"]
    require(type(group) is int and group in (0, 1) and type(packets) is list and 1 <= len(packets) <= 3 * 512)
    ranks = window["before"]["ranks"]
    rank = ranks[group]
    rank_pids = [r["host_pid"] for r in ranks]
    require(len(ranks) == 2 and len({window["route_pid"], *rank_pids}) == 3
            and all(type(i) is int and i > 1 for i in [window["route_pid"], *rank_pids])
            and type(window["engine_uid"]) is int and window["engine_uid"] > 0
            and all(type(r["rank"]) is int and r["rank"] == i and type(r["gpu_id"]) is int and 0 <= r["gpu_id"] <= 127
                    and type(r["pci_sbdf"]) is str and PCI_SBDF.fullmatch(r["pci_sbdf"]) and valid_device_uuid(r["gpu_uuid"])
                    and type(r["socket_inode"]) is int and r["socket_inode"] > 0
                    and type(r["endpoint"]) is list and len(r["endpoint"]) == 2 and str(ipaddress.IPv4Address(r["endpoint"][0])) == r["endpoint"][0]
                    and type(r["endpoint"][1]) is int and 1 <= r["endpoint"][1] < 65536 for i, r in enumerate(ranks))
            and all(ranks[0][k] != ranks[1][k] for k in ("gpu_uuid", "pci_sbdf", "gpu_id", "endpoint", "socket_inode")))
    enrolled_native = "native_listeners" in rank
    for row in ranks:
        require(("native_listeners" in row) == ("native_init" in row) == enrolled_native)
        if enrolled_native:
            require(row["native_init"]["gpu_id"] == row["rank"]
                    and row["native_listeners"] == native_listener_identity(row["native_init"], role, row))
    verify_sender_watermarks({"rank_pids": rank_pids, "route_pid": window["route_pid"], "engine_uid": window["engine_uid"]},
                             packets, window["watermarks"], allow_empty=True)
    events = [p["event"] for p in packets if p["pid"] == rank["host_pid"]]
    route, = [p["event"] for p in packets if p["pid"] == window["route_pid"]]
    require(route["kind"] == "route" and route["marker"] == window["request_id"] and route["path"] == "/v1/chat/completions"
            and type(route["room"]) is int and 0 < route["room"] < 2**64 and len(events) == len(packets) - 1
            and all(all(type(e.get(k)) is int for k in ("group", "logical_gpu", "engine_rank", "attention_tp_rank", "room"))
                    and (e["group"], e["logical_gpu"], e["engine_rank"], e["attention_tp_rank"], e["room"]) ==
                    (group, group, group if role == "prefill" else 0, 0, route["room"]) and e["endpoint"] == rank["endpoint"] for e in events)
            and (route["routed_group"] is None or type(route["routed_group"]) is int and route["routed_group"] == group))
    by_kind = {e["kind"]: e for e in events}
    aux_kind = "aux_sent" if role == "prefill" else "aux_received"
    aux = [e for e in events if e["kind"] == aux_kind]
    require(1 <= len(aux) <= 128 and len(aux) == len({e["index"] for e in aux})
            and all(type(e["index"]) is int and 0 <= e["index"] < len(aux) and type(e["count"]) is int and e["count"] == len(aux)
                    and type(e["bytes"]) is int and 0 < e["bytes"] <= 16 * 1024**2 and type(e["aux"]) is int and e["aux"] >= 0
                    and type(e["sha256"]) is str and re.fullmatch("[0-9a-f]{64}", e["sha256"]) for e in aux))
    distinct = [e["kind"] for e in events if e["kind"] != aux_kind]
    if role == "prefill":
        require(distinct == ["prefill_bound", "send_content", "kv_written"])
        bound, content, transfer = (by_kind[k] for k in distinct)
        require(bound["fake"] is False and bound["scheduler_group"] == group and bound["tp_rank"] == group
                and bound["rid"] == content["rid"] and content["tp_rank"] == group and content["final"] is True
                and type(content["start"]) is int and content["start"] == 0 and content["stop"] == content["content"]["pages"]
                and content["pages_sha256"] == transfer["pages_sha256"] and content["content"]["kv_bytes"] == transfer["bytes"]
                and all(e["peer"] == transfer["peer"] for e in aux) and events.index(transfer) < min(events.index(e) for e in aux))
    else:
        require(distinct == ["receive_before", "metadata_sent", "decode_committed", "received_content"])
        before, transfer, commit, content = (by_kind[k] for k in distinct)
        require(commit["rid"] == before["rid"] == content["rid"] and before["tp_rank"] == group == commit["tp_rank"] == content["tp_rank"]
                and before["target_sha256"] == transfer["target_sha256"] == content["target_sha256"]
                and before["session"] == commit["session"] == content["session"] == transfer["session"]
                and commit["prefill_group"] == transfer["prefill_group"] and before["pages_sha256"] == content["pages_sha256"]
                and valid_content(before["content"]) and before["content"]["payload_sha256"] != content["content"]["payload_sha256"]
                and all(before["content"][k] == v for k, v in content["content"].items() if k != "payload_sha256")
                and all(e["aux"] == commit["aux"] for e in aux)
                and all(events.index(before) < events.index(e) < events.index(commit) for e in aux))
    require(valid_content(content["content"]) and content["content"]["state_buffers"] == 0
            and type(content["rid"]) is str and 0 < len(content["rid"].strip()) <= 128
            and type(transfer["session"]) is str and 0 < len(transfer["session"].strip()) <= 256
            and type(transfer["target_sha256"]) is str and re.fullmatch("[0-9a-f]{64}", transfer["target_sha256"]))
    if enrolled_native:
        require(transfer.get("native_init") == rank["native_init"] and rank["native_init"]["session_id"] == rank["native_listeners"]["session_id"]
                and (role == "prefill" or transfer["session"] == rank["native_listeners"]["session_id"]))
    return route, content["content"], transfer, sorted((e["index"], e["aux"], e["bytes"], e["sha256"]) for e in aux)


def compare_attention_dp_windows(prefill, decode):
    try:
        a, src, send, sent = _role_events(prefill, "prefill")
        b, dst, recv, received = _role_events(decode, "decode")
        if (a["marker"] != b["marker"] or a["room"] != b["room"] or prefill["request_id"] != decode["request_id"]
                or prefill["pd_dp_protocol"] != decode["pd_dp_protocol"]
                or any(prefill["scope"][k] != decode["scope"][k] for k in ("task_id", "run_id", "plan_digest", "review_digest"))
                or any(prefill["scope"][k] == decode["scope"][k] for k in ("node_identity", "server_id"))
                or {r["gpu_uuid"] for r in prefill["before"]["ranks"]} & {r["gpu_uuid"] for r in decode["before"]["ranks"]}
                or any(route["prefill_group"] is not None and (type(route["prefill_group"]) is not int
                       or route["prefill_group"] != prefill["active_group"]) for route in (a, b))
                or recv["prefill_group"] != prefill["active_group"] or send["peer"] != recv["endpoint"] or recv["peer"] != send["endpoint"]
                or send["session"] != recv["session"] or send["target_sha256"] != recv["target_sha256"] or src != dst or sent != received):
            raise ValueError("DP2 role windows do not describe the same transfer")
        confirmed = False
        if prefill["pd_dp_protocol"] == "attention_dp2_gateway_v1" and all("gateway_receipt" in w for w in (prefill, decode)):
            from .pd_site_gateway_receipt import verified_gateway_pair

            confirmed = verified_gateway_pair(prefill, decode, send, a["room"])
        return {"status": "matched", "request_id": a["marker"], "room": a["room"], "prefill_group": prefill["active_group"],
                "decode_group": decode["active_group"], "kv_bytes": src["kv_bytes"], "aux_buffers": len(sent), "formal_acceptance": confirmed}
    except (AttributeError, IndexError, KeyError, TypeError, ValueError):
        return {"status": "unconfirmed", "formal_acceptance": False}
