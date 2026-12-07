"""Bounded forwarding on one experimental, already-authenticated SSH lane.

The caller owns channel authentication, reviewed endpoint identity, task
leases and recovery. This bridge is not a distributed executor.
"""

import base64
import binascii
import json
import math
import re
import socket
import threading
import time
from collections import deque

from .pd_lanes import RelayLanePolicy
from .pd_relay import FRAME_BYTES

MAX_FRAME_BYTES = 65536
MAX_DATA_BYTES = FRAME_BYTES
FATAL_EVENTS = frozenset({"gateway_error", "relay_error", "channel_closed", "engine_exited", "engine_timeout",
                          "router_exited", "router_timeout", "proxy_bind_failed", "proxy_accept_failed"})


class RelayBridge:
    """Forward complete frames without retrying a failed channel write."""

    def __init__(self, channels, lane, policy, *, io_timeout=5, max_streams=4096, max_events=256):
        if (not isinstance(channels, dict) or len(channels) != 2
                or any(not isinstance(node, str) or not node for node in channels)
                or len({id(channel) for channel in channels.values()}) != 2
                or lane not in {"control", "data"} or not isinstance(policy, RelayLanePolicy)
                or type(io_timeout) not in (int, float) or not math.isfinite(io_timeout)
                or not 0 < io_timeout <= 30 or type(max_streams) is not int or not 1 <= max_streams <= 65536
                or type(max_events) is not int or not 1 <= max_events <= 4096):
            raise ValueError("Invalid relay bridge configuration")
        self.channels = dict(channels)
        self.lane, self.policy = lane, policy
        self.max_streams, self.max_events = max_streams, max_events
        self.closed = threading.Event()
        self.condition = threading.Condition()
        self.events = deque()
        self.used_ids = set()
        self.error_type = None
        self.started = False
        self.locks = {node: threading.Lock() for node in channels}
        self.counts = {"connections": 0, "bytes": 0}
        for channel in self.channels.values():
            if any(not callable(getattr(channel, name, None)) for name in ("recv", "sendall", "settimeout", "close")):
                raise ValueError("Relay channel lacks bounded I/O")
            channel.settimeout(io_timeout)

    @staticmethod
    def _identity(value):
        if not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{32}", value):
            raise ValueError("Invalid relay connection identity")
        return value

    def _close_channels(self):
        for channel in self.channels.values():
            try:
                shutdown = getattr(channel, "shutdown", None)
                if callable(shutdown):
                    shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                channel.close()
            except Exception:
                pass

    def _fail(self, exc):
        with self.condition:
            if self.closed.is_set():
                return
            self.error_type = type(exc).__name__
            self.closed.set()
            self.condition.notify_all()
        self._close_channels()

    def send(self, node, frame):
        if node not in self.channels or not isinstance(frame, dict):
            raise ValueError("Invalid relay destination or frame")
        if frame.get("type") == "expose":
            ports = frame.get("ports")
            if not isinstance(ports, list) or self.policy.filter_observed(self.lane, ports) != sorted(ports):
                raise ValueError("Unreviewed relay endpoint")
        elif frame.get("type") == "dial" and self.policy.lane_for(frame.get("port")) != self.lane:
            raise ValueError("Unreviewed relay endpoint")
        try:
            raw = (json.dumps(frame, separators=(",", ":"), allow_nan=False) + "\n").encode("utf-8")
        except (TypeError, ValueError, OverflowError, RecursionError) as exc:
            raise ValueError("Invalid relay frame") from exc
        if len(raw) > MAX_FRAME_BYTES:
            raise ValueError("Relay frame exceeds budget")
        with self.locks[node]:
            if self.closed.is_set():
                raise ValueError("Relay channel is closed")
            try:
                self.channels[node].sendall(raw)
            except Exception as exc:
                self._fail(exc)
                raise

    def _forward(self, node, frame):
        if not isinstance(frame, dict) or not isinstance(frame.get("type"), str):
            raise ValueError("Invalid relay frame")
        peer = next(other for other in self.channels if other != node)
        kind = frame["type"]
        if kind == "listen":
            if set(frame) != {"type", "ports"}:
                raise ValueError("Invalid listener frame")
            ports = self.policy.filter_observed(self.lane, frame["ports"])
            if ports:
                self.send(peer, {"type": "expose", "ports": ports})
            return
        if kind == "event":
            if not isinstance(frame.get("name"), str) or not 1 <= len(frame["name"]) <= 128:
                raise ValueError("Invalid relay event")
            if frame["name"] in FATAL_EVENTS:
                raise RuntimeError("Remote relay reported a fatal event")
            with self.condition:
                if len(self.events) >= self.max_events:
                    raise ValueError("Relay event budget exceeded")
                self.events.append((node, frame))
                self.condition.notify_all()
            return
        identity = self._identity(frame.get("id"))
        if kind == "open":
            if set(frame) != {"type", "id", "port"} or self.policy.lane_for(frame["port"]) != self.lane:
                raise ValueError("Unreviewed relay endpoint")
            with self.condition:
                if identity in self.used_ids or len(self.used_ids) >= self.max_streams:
                    raise ValueError("Relay connection identity reused or budget exceeded")
                self.used_ids.add(identity)
                self.counts["connections"] += 1
            self.send(peer, {"type": "dial", "id": identity, "port": frame["port"]})
            return
        expected = ({"type", "id", "seq", "data"} if kind == "data" else
                    {"type", "id", "seq"} if kind == "ack" else {"type", "id"})
        if kind not in {"data", "ack", "eof", "close"} or set(frame) != expected:
            raise ValueError("Invalid relay frame fields")
        with self.condition:
            if identity not in self.used_ids:
                raise ValueError("Unknown relay connection")
        if kind in {"data", "ack"} and (type(frame["seq"]) is not int or frame["seq"] < 0):
            raise ValueError("Invalid relay sequence")
        if kind == "data":
            encoded = frame["data"]
            if not isinstance(encoded, str) or len(encoded) > 4 * ((MAX_DATA_BYTES + 2) // 3):
                raise ValueError("Invalid relay data")
            try:
                data = base64.b64decode(encoded, validate=True)
            except (ValueError, binascii.Error) as exc:
                raise ValueError("Invalid relay data") from exc
            if not 1 <= len(data) <= MAX_DATA_BYTES:
                raise ValueError("Invalid relay data length")
            with self.condition:
                self.counts["bytes"] += len(data)
        self.send(peer, frame)

    def _reader(self, node):
        buffer = b""
        try:
            while not self.closed.is_set():
                try:
                    data = self.channels[node].recv(MAX_FRAME_BYTES)
                except TimeoutError:
                    continue
                if not data:
                    raise EOFError("Relay channel closed")
                buffer += data
                while b"\n" in buffer:
                    raw, buffer = buffer.split(b"\n", 1)
                    if len(raw) + 1 > MAX_FRAME_BYTES:
                        raise ValueError("Relay frame exceeds budget")
                    self._forward(node, json.loads(raw))
                if len(buffer) >= MAX_FRAME_BYTES:
                    raise ValueError("Relay frame exceeds budget")
        except Exception as exc:
            self._fail(exc)

    def start(self):
        with self.condition:
            if self.started or self.closed.is_set():
                raise ValueError("Relay bridge already started or closed")
            self.started = True
        try:
            for node in self.channels:
                threading.Thread(target=self._reader, args=(node,), daemon=True).start()
        except Exception as exc:
            self._fail(exc)
            raise

    def wait_for(self, expected, timeout):
        """Wait for events; timeout leaves the remote operation outcome unknown."""
        if (not isinstance(expected, set) or not expected or type(timeout) not in (int, float)
                or not math.isfinite(timeout) or not 0 < timeout <= 3600):
            raise ValueError("Invalid relay event wait")
        pending, result = set(expected), {}
        deadline = time.monotonic() + timeout
        with self.condition:
            while pending:
                if self.error_type:
                    raise RuntimeError("Relay channel failed: " + self.error_type)
                if self.closed.is_set():
                    raise RuntimeError("Relay bridge closed")
                for node, event in list(self.events):
                    key = (node, event.get("name"))
                    if key in pending:
                        self.events.remove((node, event))
                        pending.remove(key)
                        result[key] = event
                if not pending:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("Relay event wait timed out")
                self.condition.wait(remaining)
        return result

    def close(self):
        with self.condition:
            if self.closed.is_set():
                return
            self.closed.set()
            self.condition.notify_all()
        self._close_channels()
