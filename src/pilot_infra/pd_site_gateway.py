"""Observe an established model-to-gateway TCP pair and the classic Mooncake WRITE stream."""

import base64
import hashlib
import ipaddress
import re
import struct
from pathlib import Path

from .pd_model_transport_ports import _identity
from .pd_relay import FRAME_BYTES
from .pd_site_runtime import _accepted_inode, _loopback_endpoints, _role_holds_socket
from .pd_transfer_probe import HEADER_SIZE, OK

MAX_DATA = 64 * 1024**2
MAX_WRITES = 4096


def _tcp_address(value):
    if type(value) is not list or len(value) != 2 or type(value[1]) is not int or not 1 <= value[1] <= 65535:
        raise ValueError("Invalid gateway TCP endpoint")
    address = ipaddress.IPv4Address(value[0])
    if value[0] != str(address) or not address.is_loopback:
        raise ValueError("A gateway endpoint must be in the enrolled loopback namespace")
    return _loopback_endpoints(value[1], address.packed)


def gateway_socket_pair(gateway_pid, engine_pids, local, peer, *, proc=Path("/proc")):
    if (type(engine_pids) is not list or len(engine_pids) != 2 or len({gateway_pid, *engine_pids}) != 3
            or any(type(p) is not int or p <= 1 for p in [gateway_pid, *engine_pids]) or local == peer):
        raise ValueError("Invalid gateway and model process enrollment")
    local_keys, peer_keys = _tcp_address(local), _tcp_address(peer)
    pids = [gateway_pid, *engine_pids]

    def sample():
        identities = [_identity(proc / str(pid)) for pid in pids]
        if len({v["net_ns"] for v in identities}) != 1:
            raise ValueError("Gateway and models use different network namespaces")
        gateway = _accepted_inode(proc, local_keys, peer_keys, pid=gateway_pid)
        engine = _accepted_inode(proc, peer_keys, local_keys, pid=gateway_pid)
        if not gateway or not engine or gateway == engine:
            raise ValueError("Incomplete established gateway socket pair")
        if [p for p in pids if _role_holds_socket(proc, [p], gateway)] != [gateway_pid]:
            raise ValueError("Gateway does not exclusively own its enrolled side")
        owners = [i for i, pid in enumerate(engine_pids) if _role_holds_socket(proc, [pid], engine)]
        if len(owners) != 1 or _role_holds_socket(proc, [gateway_pid], engine):
            raise ValueError("Model side lacks a unique enrolled rank")
        rank = owners[0]
        return {"rank": rank, "gateway_pid": gateway_pid, "gateway_process": identities[0], "gateway_inode": int(gateway),
                "gateway_endpoint": local, "engine_pid": engine_pids[rank], "engine_process": identities[rank+1],
                "engine_inode": int(engine), "engine_endpoint": peer}

    first = sample()
    if first != sample():
        raise ValueError("Connected gateway or model socket changed during observation")
    return first


class NativeWriteStream:
    def __init__(self):
        self.header = bytearray()
        self.ack = bytearray()
        self.remaining = 0
        self.length = 0
        self.total = 0
        self.target = None
        self.payload = hashlib.sha256()
        self.writes = []
        self.acknowledged = 0
        self.failed = False

    def feed(self, data, *, reply):
        try:
            if self.failed or type(data) is not bytes or not 0 < len(data) <= 65536:
                raise ValueError("Invalid native gateway input")
            chunk = memoryview(data)
            if reply:
                if len(self.ack) + len(chunk) > (len(self.writes) - self.acknowledged) * len(OK):
                    raise ValueError("Native status precedes the forwarded WRITE")
                self.ack.extend(chunk)
                while len(self.ack) >= len(OK):
                    if self.acknowledged == len(self.writes) or self.ack[:len(OK)] != OK:
                        raise ValueError("Native acknowledgement does not match a completed WRITE")
                    del self.ack[:len(OK)]
                    self.acknowledged += 1
                return
            while chunk:
                if not self.remaining:
                    needed = HEADER_SIZE - len(self.header)
                    self.header.extend(chunk[:needed])
                    chunk = chunk[needed:]
                    if len(self.header) < HEADER_SIZE:
                        break
                    size, address, opcode = struct.unpack_from("<QQB", self.header)
                    if (opcode != 0x81 or not 0 < size <= MAX_DATA - self.total or not 0 < address <= 2**64-size
                            or len(self.writes) >= MAX_WRITES):
                        raise ValueError("Unreviewed Mooncake TCP WRITE header")
                    self.target = hashlib.sha256(struct.pack("<QQ", address, size)).hexdigest()
                    self.remaining = self.length = size
                    self.total += size
                    self.payload = hashlib.sha256()
                    self.header.clear()
                take = min(len(chunk), self.remaining)
                self.payload.update(chunk[:take])
                self.remaining -= take
                chunk = chunk[take:]
                if not self.remaining:
                    self.writes.append({"range_sha256": self.target, "bytes": self.length, "payload_sha256": self.payload.hexdigest()})
        except ValueError:
            self.failed = True
            raise

    def receipt(self):
        if self.failed or self.header or self.remaining or self.ack or not self.writes or self.acknowledged != len(self.writes):
            raise ValueError("Incomplete native TCP WRITE or acknowledgement")
        return [dict(write) for write in self.writes]


class GatewayMeasurements:
    def __init__(self, role):
        if role not in ("prefill", "decode"):
            raise ValueError("Invalid gateway role")
        self.role = role
        self.flows = {}
        self.total_bytes = 0
        self.native_bytes = 0
        self.failed = False

    def register(self, ident, origin, destination_rank, service, connection):
        if (self.failed or type(ident) is not str or not re.fullmatch("[a-f0-9]{32}", ident) or ident in self.flows
                or len(self.flows) >= 256 or origin not in ("prefill", "decode")
                or type(destination_rank) is not int or destination_rank not in (0, 1) or service not in ("manager", "rpc", "data")
                or origin != self.role and connection["rank"] != destination_rank):
            self.failed = True
            raise ValueError("Invalid or repeated model gateway stream")
        record = {"id": ident, "origin": origin, "destination_rank": destination_rank, "service": service, "connection": connection}
        self.flows[ident] = {"record": record, "hashes": [hashlib.sha256(), hashlib.sha256()], "sizes": [0, 0],
                             "data": [0, 0], "ack": [0, 0], "eof": [False, False],
                             "native": NativeWriteStream() if service == "data" else None}

    def observe(self, frame, *, outbound):
        try:
            state = self.flows[frame["id"]]
            direction = int(outbound != (self.role == state["record"]["origin"]))
            kind = frame["type"]
            if self.failed or kind not in ("data", "ack", "eof"):
                raise ValueError("Gateway flow aborted")
            if kind == "data":
                if (state["eof"][direction] or type(frame["seq"]) is not int or frame["seq"] != state["data"][direction]
                        or state["ack"][direction] != frame["seq"] or type(frame["data"]) is not str
                        or len(frame["data"]) > 4*((FRAME_BYTES+2)//3)):
                    raise ValueError("Uncredited, missing or repeated gateway data")
                block = base64.b64decode(frame["data"], validate=True)
                if not 1 <= len(block) <= FRAME_BYTES or self.total_bytes + len(block) > MAX_DATA + 8*1024**2:
                    raise ValueError("Gateway byte limit exceeded")
                state["hashes"][direction].update(block)
                state["sizes"][direction] += len(block)
                state["data"][direction] += 1
                self.total_bytes += len(block)
                if state["native"] is not None:
                    original = state["native"].total
                    state["native"].feed(block, reply=bool(direction))
                    self.native_bytes += state["native"].total - original
                    if self.native_bytes > MAX_DATA:
                        raise ValueError("Gateway native WRITE budget exceeded")
            elif kind == "ack":
                side = 1-direction
                if (type(frame["seq"]) is not int or frame["seq"] != state["ack"][side]
                        or frame["seq"] + 1 != state["data"][side]):
                    raise ValueError("Gateway credit lacks its original delivered frame")
                state["ack"][side] += 1
            else:
                if state["eof"][direction] or state["data"][direction] != state["ack"][direction]:
                    raise ValueError("Gateway EOF before delivery")
                state["eof"][direction] = True
        except (KeyError, TypeError, ValueError):
            self.failed = True
            raise

    def streams(self):
        if self.failed or not self.flows:
            raise ValueError("No complete gateway interval")
        result = []
        writes = 0
        for _, state in sorted(self.flows.items()):
            if state["ack"] != state["data"] or not any(state["sizes"]):
                raise ValueError("Gateway interval has undelivered or empty streams")
            native = state["native"].receipt() if state["native"] else []
            writes += len(native)
            if writes > MAX_WRITES:
                raise ValueError("Gateway WRITE count exceeded")
            sides = {key: {"bytes": state["sizes"][i], "sha256": state["hashes"][i].hexdigest()}
                     for i, key in enumerate(("forward", "reverse"))}
            result.append({**state["record"], **sides, "writes": native})
        return result
