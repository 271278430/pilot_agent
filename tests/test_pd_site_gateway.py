import hashlib
import os
import socket
import struct
import subprocess
import sys
from contextlib import ExitStack

import pytest

from pilot_infra import pd_site_gateway as gateway


def write(address, body):
    return struct.pack("<QQB7x", len(body), address, 0x81) + body


@pytest.mark.parametrize("fault", ["none", "missing_header", "partial_body", "v1", "read", "too_large", "wrong_ack", "early_ack", "extra_ack", "truncated_ack"])
def test_native_gateway_binds_each_write_on_reused_connections(fault):
    stream = gateway.NativeWriteStream()
    first = write(0x8180, b"abcd")
    second = write(0x8200, b"abcdefgh")
    frames = [(False, first[:3]), (False, first[3:25]), (False, first[25:]), (True, gateway.OK),
              (False, second[:8]), (False, second[8:]), (True, gateway.OK[:4]), (True, gateway.OK[4:])]
    if fault == "missing_header":
        frames = [(False, first[:5])]
    elif fault == "partial_body":
        frames = [(False, first[:-1])]
    elif fault in ("v1", "read"):
        frames = [(False, first[:16] + bytes([1 if fault == "v1" else 0x80]) + first[17:])]
    elif fault == "too_large":
        frames = [(False, struct.pack("<QQB7x", gateway.MAX_DATA+1, 0x1000, 0x81))]
    elif fault == "wrong_ack":
        frames[3] = (True, b"x"*8)
    elif fault == "early_ack":
        frames.insert(0, (True, gateway.OK))
    elif fault == "extra_ack":
        frames.append((True, gateway.OK))
    elif fault == "truncated_ack":
        frames.pop()

    def observe():
        for reply, part in frames:
            stream.feed(part, reply=reply)
        return stream.receipt()

    if fault != "none":
        with pytest.raises(ValueError):
            observe()
        with pytest.raises(ValueError):
            stream.receipt()
        return
    assert observe() == [{"range_sha256": hashlib.sha256(struct.pack("<QQ", address, len(body))).hexdigest(),
                          "bytes": len(body), "payload_sha256": hashlib.sha256(body).hexdigest()}
                         for address, body in [(0x8180, b"abcd"), (0x8200, b"abcdefgh")]]


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="requires kernel TCP and process descriptor tables")
def test_gateway_and_one_real_worker_own_the_reversed_connected_socket_pair():
    with ExitStack() as stack:
        listener = stack.enter_context(socket.socket())
        listener.bind(("127.0.0.2", 0))
        listener.listen()
        listener.settimeout(3)
        code = ("import socket,sys;s=socket.create_connection(('127.0.0.2',int(sys.argv[1])));"
                "print(s.getsockname()[1],flush=True);sys.stdin.buffer.read(1)")
        active = stack.enter_context(subprocess.Popen([sys.executable, "-c", code, str(listener.getsockname()[1])],
                                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE))
        stack.callback(active.kill)
        quiet = stack.enter_context(subprocess.Popen([sys.executable, "-c", "import sys;sys.stdin.buffer.read(1)"], stdin=subprocess.PIPE))
        stack.callback(quiet.kill)
        connected, peer = listener.accept()
        stack.enter_context(connected)
        local = list(connected.getsockname())
        assert int(active.stdout.readline()) == peer[1]
        proof = gateway.gateway_socket_pair(os.getpid(), [quiet.pid, active.pid], local, list(peer))
        assert proof["rank"] == 1 and proof["gateway_pid"] == os.getpid() and proof["engine_pid"] == active.pid
        assert proof["gateway_inode"] != proof["engine_inode"] and proof["gateway_process"]["net_ns"] == proof["engine_process"]["net_ns"]
        with pytest.raises(ValueError):
            gateway.gateway_socket_pair(os.getpid(), [quiet.pid, active.pid], list(peer), local)
        active.stdin.close()
        active.wait(timeout=3)
        with pytest.raises((OSError, ValueError)):
            gateway.gateway_socket_pair(os.getpid(), [quiet.pid, active.pid], local, list(peer))
