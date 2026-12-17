"""Observe an established model-to-gateway TCP pair and the classic Mooncake WRITE stream."""

import hashlib
import ipaddress
import struct
from pathlib import Path

from .pd_model_transport_ports import _identity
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
