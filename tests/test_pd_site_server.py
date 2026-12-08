"""Exercise the node daemon's authenticated single-frame protocol and socket ownership."""

import json
import os
import socket
import struct
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from pilot_infra import pd_site_server as site
from pilot_infra.pd_site_adapter import _exchange_frame


def envelope():
    return {"protocol": site.PROTOCOL, "action": "inventory", "nonce": "a" * 32, "scope": {"role": "decode"},
            "body": {}, "expires_at": time.time() + 15}


class Handler:
    def __init__(self):
        self.calls = []

    def handle(self, request):
        self.calls.append(request)
        if request["action"] == "close_observation":
            return {"closed": True}
        if request["action"] == "lane_probe":
            return {"step": request["body"]["step"]}
        return {"inventory_count": 0}


@pytest.mark.parametrize("defect", ["valid", "close", "close_body", "close_on_control", "lane", "lane_on_observer", "handler_error", "admission_issue",
                                    "wrong_uid", "second_frame", "expired",
                                    "wrong_role", "invalid_nonce", "duplicate_key", "oversize", "empty"])
def test_single_bound_request_with_actual_stream(monkeypatch, defect):
    request, handler = envelope(), Handler()
    def peer(_, uid):
        if uid != 7:
            raise ValueError("Wrong peer")
    monkeypatch.setattr(site, "check_peer_uid", peer)
    if defect == "admission_issue":
        request["action"] = "admit"
        def missing(request):
            handler.calls.append(request)
            raise site.AdmissionIssue("runtime_packages", "sensitive local path")
        monkeypatch.setattr(handler, "handle", missing)
    elif defect == "handler_error":
        def fail(request):
            handler.calls.append(request)
            raise RuntimeError("sensitive local path")
        monkeypatch.setattr(handler, "handle", fail)
    elif defect == "wrong_role":
        request["action"] = "launch"
    elif defect == "invalid_nonce":
        request["nonce"] = "foreign"
    elif defect == "expired":
        request["expires_at"] = time.time() - 1
    elif defect in {"close", "close_body", "close_on_control"}:
        request["action"] = "close_observation"
        if defect == "close_body":
            request["body"] = {"restored": True}
    elif defect in {"lane", "lane_on_observer"}:
        request.update(action="lane_probe", body={"step": "offer", "challenge": "b" * 32, "deadline": int(time.time()) + 10})
    raw = json.dumps(request).encode()
    if defect == "duplicate_key":
        raw = raw.replace(b'"action":', b'"action":"probe","action":')
    prefix = site.MAX_REQUEST + 1 if defect == "oversize" else len(raw)
    client, server = socket.socketpair()
    with client, server, ThreadPoolExecutor(max_workers=1) as pool:
        if defect != "empty":
            client.sendall(struct.pack("!I", prefix) + raw + (b"!" if defect == "second_frame" else b""))
        client.shutdown(socket.SHUT_WR)
        role = "control" if defect in {"close_on_control", "lane", "admission_issue"} else "observer"
        work = pool.submit(site.handle_connection, server, role, 8 if defect == "wrong_uid" else 7, handler)
        if defect not in {"valid", "close", "lane", "handler_error", "admission_issue"}:
            with pytest.raises((ValueError, TimeoutError, EOFError)):
                work.result(timeout=3)
            assert not handler.calls
            return
        work.result(timeout=3)
        client.settimeout(2)
        with client.makefile("rb") as stream:
            size, = struct.unpack("!I", stream.read(4))
            reply = json.loads(stream.read(size))
        assert len(handler.calls) == 1
        assert {key: reply[key] for key in ("action", "scope", "protocol", "nonce")} == {
            key: request[key] for key in ("action", "scope", "protocol", "nonce")}
        if defect == "valid":
            assert reply["result"] == {"inventory_count": 0}
        elif defect == "close":
            assert reply["result"] == {"closed": True}
        elif defect == "lane":
            assert reply["result"] == {"step": "offer"}
        elif defect == "admission_issue":
            assert reply["error"] == {"code": "admission_pending", "reason": "runtime_packages"}
            assert "sensitive" not in json.dumps(reply) and "result" not in reply
        else:
            assert reply["error"] == {"code": "operation_unconfirmed"}
            assert "sensitive" not in json.dumps(reply) and "result" not in reply


@pytest.mark.skipif(sys.platform != "linux" or not hasattr(os, "getuid"), reason="Linux service flock and SO_PEERCRED")
def test_listener_restart_live_exclusion_and_replacement(monkeypatch):
    if not os.getuid():
        pytest.skip("The service runs under a non-root account")
    unix_uid = os.geteuid()
    with tempfile.TemporaryDirectory(prefix="pd-svc-") as work:
        path = Path(work) / "agent.sock"
        monkeypatch.setattr(site, "checked_socket_directory", lambda *_: (work, unix_uid))
        monkeypatch.setattr(site, "checked_socket_path", lambda *_: str(path))
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stale:
            stale.bind(str(path))
        with site.site_listener("observer") as actual:
            with pytest.raises(BlockingIOError), site.site_listener("observer"):
                pass
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.connect(str(path))
                connection, _ = actual.accept()
                with connection:
                    worker = threading.Thread(target=site.handle_connection,
                                              args=(connection, "observer", unix_uid, Handler()))
                    worker.start()
                    result = _exchange_frame(client, unix_uid, envelope(), time.monotonic() + 3)
                    worker.join(3)
                    assert not worker.is_alive() and "result" in result
            path.rename(Path(work) / "old")
            path.write_text("replacement", encoding="ascii")
        assert path.read_text(encoding="ascii") == "replacement"
