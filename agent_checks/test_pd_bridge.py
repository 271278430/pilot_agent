"""Frame routing and control-channel isolation using real socket pairs."""

import base64
import json
import socket
import threading

import pytest

from pilot_infra.pd_bridge import MAX_FRAME_BYTES, RelayBridge
from pilot_infra.pd_lanes import RelayLanePolicy


def frame(sock, value):
    sock.sendall((json.dumps(value, separators=(",", ":")) + "\n").encode())


def receive(sock):
    data = bytearray()
    while not data.endswith(b"\n"):
        data.extend(sock.recv(1))
    return json.loads(data)


def pair():
    client, channel = socket.socketpair()
    client.settimeout(3)
    return client, channel


def test_bridge_filters_endpoints_and_preserves_frames_and_events():
    a, ca = pair()
    b, cb = pair()
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001, 33001])
    bridge = RelayBridge({"a": ca, "b": cb}, "data", policy, io_timeout=1)
    identity = "a" * 32
    try:
        bridge.start()
        with pytest.raises(ValueError, match="Unreviewed"):
            bridge.send("b", {"type": "expose", "ports": [32002]})
        frame(a, {"type": "listen", "ports": [32001, 32002, 45000]})
        assert receive(b) == {"type": "expose", "ports": [32001]}
        frame(a, {"type": "open", "id": identity, "port": 32001})
        assert receive(b) == {"type": "dial", "id": identity, "port": 32001}
        data = {"type": "data", "id": identity, "seq": 0, "data": base64.b64encode(b"kv").decode()}
        frame(a, data)
        assert receive(b) == data
        frame(b, {"type": "ack", "id": identity, "seq": 0})
        assert receive(a) == {"type": "ack", "id": identity, "seq": 0}
        frame(a, {"type": "event", "name": "early"})
        frame(a, {"type": "event", "name": "ready"})
        assert bridge.wait_for({("a", "ready")}, 2)["a", "ready"]["name"] == "ready"
        assert bridge.wait_for({("a", "early")}, 2)["a", "early"]["name"] == "early"
        assert bridge.counts == {"connections": 1, "bytes": 2}
    finally:
        bridge.close()
        a.close()
        b.close()


def test_bridge_rejects_unreviewed_port_and_closes_both_channels():
    a, ca = pair()
    b, cb = pair()
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001])
    bridge = RelayBridge({"a": ca, "b": cb}, "data", policy, io_timeout=1)
    try:
        bridge.start()
        frame(a, {"type": "open", "id": "b" * 32, "port": 32002})
        assert bridge.closed.wait(2)
        with pytest.raises(RuntimeError, match="failed"):
            bridge.wait_for({("a", "ready")}, 1)
        assert b.recv(1) == b""
    finally:
        bridge.close()
        a.close()
        b.close()


def test_bridge_rejects_the_same_channel_for_both_peers():
    client, channel = pair()
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001])
    try:
        with pytest.raises(ValueError, match="configuration"):
            RelayBridge({"a": channel, "b": channel}, "data", policy)
    finally:
        client.close()
        channel.close()


def test_gateway_failure_closes_the_lane_and_wakes_waiters():
    a, ca = pair()
    b, cb = pair()
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001])
    bridge = RelayBridge({"a": ca, "b": cb}, "data", policy, io_timeout=1)
    try:
        bridge.start()
        frame(a, {"type": "event", "name": "gateway_error", "message": "internal detail"})
        with pytest.raises(RuntimeError, match="Relay channel failed"):
            bridge.wait_for({("b", "ready")}, 2)
        assert bridge.closed.is_set() and b.recv(1) == b""
    finally:
        bridge.close()
        a.close()
        b.close()


def test_wait_timeout_does_not_replay_or_discard_a_later_event():
    a, ca = pair()
    b, cb = pair()
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001])
    bridge = RelayBridge({"a": ca, "b": cb}, "data", policy, io_timeout=1)
    try:
        bridge.start()
        with pytest.raises(TimeoutError):
            bridge.wait_for({("a", "ready")}, 0.05)
        assert not bridge.closed.is_set()
        frame(a, {"type": "event", "name": "ready"})
        assert bridge.wait_for({("a", "ready")}, 2)["a", "ready"]["name"] == "ready"
    finally:
        bridge.close()
        a.close()
        b.close()


def test_reader_thread_start_failure_closes_channels(monkeypatch):
    a, ca = pair()
    b, cb = pair()
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001])
    bridge = RelayBridge({"a": ca, "b": cb}, "data", policy, io_timeout=1)

    class FailedThread:
        def __init__(self, *args, **kwargs):
            pass

        def start(self):
            raise RuntimeError("thread limit reached")

    monkeypatch.setattr("pilot_infra.pd_bridge.threading.Thread", FailedThread)
    try:
        with pytest.raises(RuntimeError, match="thread limit"):
            bridge.start()
        assert bridge.closed.is_set() and a.recv(1) == b"" and b.recv(1) == b""
    finally:
        bridge.close()
        a.close()
        b.close()


@pytest.mark.parametrize("bad", [
    {"type": "data", "id": "c" * 32, "seq": 0, "data": "aw=="},
    {"type": "open", "id": "not-an-id", "port": 32001},
])
def test_bridge_rejects_foreign_streams(bad):
    a, ca = pair()
    b, cb = pair()
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001])
    bridge = RelayBridge({"a": ca, "b": cb}, "data", policy, io_timeout=1)
    try:
        bridge.start()
        frame(a, bad)
        assert bridge.closed.wait(2) and b.recv(1) == b""
    finally:
        bridge.close()
        a.close()
        b.close()


def test_oversized_unterminated_frame_fails_closed():
    a, ca = pair()
    b, cb = pair()
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001])
    bridge = RelayBridge({"a": ca, "b": cb}, "data", policy, io_timeout=1)
    try:
        bridge.start()
        a.sendall(b"x" * MAX_FRAME_BYTES)
        assert bridge.closed.wait(2) and b.recv(1) == b""
    finally:
        bridge.close()
        a.close()
        b.close()


class PausingChannel:
    def __init__(self, channel):
        self.channel = channel
        self.paused = threading.Event()
        self.release = threading.Event()

    def settimeout(self, timeout):
        self.channel.settimeout(timeout)

    def recv(self, size):
        return self.channel.recv(size)

    def sendall(self, data):
        if json.loads(data).get("type") == "data":
            self.paused.set()
            if not self.release.wait(3):
                raise TimeoutError("fixture data lane stalled")
        self.channel.sendall(data)

    def shutdown(self, how):
        self.release.set()
        self.channel.shutdown(how)

    def close(self):
        self.channel.close()


def test_separate_control_lane_remains_available_while_data_lane_waits():
    da, dca = pair()
    db, dcb = pair()
    ha, hca = pair()
    hb, hcb = pair()
    blocked = PausingChannel(dcb)
    policy = RelayLanePolicy(control_ports=[32002], data_ports=[32001])
    data = RelayBridge({"a": dca, "b": blocked}, "data", policy, io_timeout=1)
    control = RelayBridge({"a": hca, "b": hcb}, "control", policy, io_timeout=1)
    try:
        data.start()
        control.start()
        frame(da, {"type": "open", "id": "d" * 32, "port": 32001})
        assert receive(db)["type"] == "dial"
        frame(da, {"type": "data", "id": "d" * 32, "seq": 0, "data": "aw=="})
        assert blocked.paused.wait(2)
        frame(ha, {"type": "open", "id": "e" * 32, "port": 32002})
        assert receive(hb) == {"type": "dial", "id": "e" * 32, "port": 32002}
        blocked.release.set()
        assert receive(db)["data"] == "aw=="
    finally:
        blocked.release.set()
        data.close()
        control.close()
        for endpoint in (da, db, ha, hb):
            endpoint.close()
