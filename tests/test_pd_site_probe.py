"""Run the observer probe against a real loopback HTTP server with a fixture ownership record."""

import copy
import hashlib
import json
import os
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from pilot_infra.pd_site_probe import MAX_RESPONSE, PATH, probe_body, probe_site_http
from pilot_infra.pd_site_runtime import (
    _accepted_inode,
    _loopback_endpoints,
    verify_router_connection,
)


@pytest.fixture
def router(monkeypatch):
    calls, claims = [], []
    mode = {"value": "ok"}
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            calls.append((self.path, dict(self.headers), None))
            self.send_error(405)

        def do_POST(self):
            raw = self.rfile.read(int(self.headers["Content-Length"]))
            mode["wire_sha256"] = hashlib.sha256(raw).hexdigest()
            data = json.loads(raw)
            calls.append((self.path, dict(self.headers), data))
            reply = {"model": data["model"], "choices": [
                {"index": 0, "message": {"role": "assistant", "content": "GREEN"}, "finish_reason": "stop"}
            ]}
            case = mode["value"]
            if case == "model":
                reply["model"] = "different"
            if case == "answer":
                reply["choices"][0]["message"]["content"] = "BLUE"
            raw = json.dumps(reply).encode()
            if case == "oversize":
                raw += b" " * MAX_RESPONSE
            self.send_response(302 if case == "redirect" else 200)
            if case == "redirect":
                self.send_header("Location", "/other")
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw) + (5 if case == "short" else 0)))
            self.end_headers()
            if case == "slow":
                time.sleep(0.25)
            try:
                self.wfile.write(raw)
            except OSError:
                pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
    thread.start()
    try:
        probe_id = "a" * 32
        scope = {"task_id": "b"*32, "run_id": "c"*32, "role": "prefill", "server_id": "example-a",
                 "plan_digest": "d"*64, "review_digest": "e"*64, "node_identity": "f"*64, "executor_epoch": "a"*32,
                 "model_digest": "a"*64, "image_digest": "sha256:" + "b"*64}
        router_id = {"container_id": "e"*64, "runtime_sha256": "7"*64}
        request = {"action": "probe", "protocol": "pilot-pd-site-v1", "nonce": "b"*32, "scope": scope,
                   "body": probe_body(probe_id, "fixture", server.server_port, router_id), "expires_at": time.time()+2}
        frozen = {"scope": copy.deepcopy(scope), "router_port": server.server_port, "served_model_name": "fixture",
                  "router_identity": router_id, "router_watch": {"init_pid": 151, "role_pids": [172]},
                  "acceptance_probe_id": probe_id, "router_netns": [4, 200], "site_netns": [4, 100],
                  "lease_deadline": time.time()+3}
        # This platform-neutral fixture simulates Linux ownership. The HTTP exchange uses real TCP.
        monkeypatch.setattr("pilot_infra.pd_site_probe.verify_router_connection", lambda *_: None)
        monkeypatch.setattr("pilot_infra.pd_site_probe._current_netns", lambda: [4, 200])
        monkeypatch.setattr("pilot_infra.pd_site_probe.observe_router", lambda row: dict(router_id))
        def lookup(task_id, run_id):
            return frozen if (task_id, run_id) == (scope["task_id"], scope["run_id"]) else None
        def claim(identity, marker):
            if identity != frozen["scope"] or claims or marker != probe_id:
                return False
            claims.append(marker)
            return True
        yield request, frozen, lookup, claim, mode, calls, claims
    finally:
        server.shutdown()
        server.server_close()
        thread.join(2)


def test_real_short_answer_http_has_both_markers_and_single_claim(router):
    request, _, lookup, claim, _, calls, claims = router
    result = probe_site_http(request, lookup, claim)
    marker = request["body"]["request_id"]
    assert result == {"request_id": marker, "path": PATH, "status": 200, "model": "fixture", "output": "GREEN"}
    assert len(calls) == 1 and claims == [marker]
    path, headers, payload = calls[0]
    assert path == PATH and headers["X-Request-Id"] == payload["user"] == marker
    assert headers["Host"].startswith("127.0.0.1:")
    assert payload == {key: value for key, value in request["body"].items()
                       if key not in {"request_id", "path", "port", "router_identity"}}
    assert payload["stream"] is False and payload["temperature"] == 0 and payload["max_tokens"] == 8
    with pytest.raises(ValueError, match="claimed"):
        probe_site_http(request, lookup, claim)
    assert len(calls) == 1


def test_reviewed_short_answer_protocol_matches_the_received_bytes(router):
    request, _, lookup, claim, mode, calls, _ = router
    request["body"]["generation_protocol_version"] = "pd-sse-v2"
    result = probe_site_http(request, lookup, claim)
    _, _, payload = calls[0]
    proof = result["generation_protocol"]
    assert "generation_protocol_version" not in payload and result["output"] == "GREEN"
    assert payload["chat_template_kwargs"] == {"enable_thinking": False} and payload["stream"] is False
    assert proof["wire_sha256"] == mode["wire_sha256"]
    assert proof["request_sha256"] == hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    assert proof["max_tokens"] == 8 and proof["version"] == "pd-sse-v2"


@pytest.mark.parametrize("change", ["scope", "namespace", "host_network", "model", "port", "path", "prompt", "flag",
                                     "marker", "header", "expired"])
def test_original_freeze_precedes_any_claim_or_request(router, change):
    request, frozen, lookup, claim, _, calls, claims = router
    if change == "scope":
        request["scope"]["review_digest"] = "0"*64
    elif change == "namespace":
        frozen["router_netns"] = [4, 201]
    elif change == "host_network":
        frozen["site_netns"] = frozen["router_netns"]
    elif change == "prompt":
        request["body"]["messages"][0]["content"] = "unrelated"
    elif change == "marker":
        request["body"]["user"] = "another"
    elif change == "header":
        request["body"]["headers"] = {"authorization": "unexpected"}
    elif change == "flag":
        request["body"]["stream"] = 0
    elif change == "expired":
        frozen["lease_deadline"] = time.time()-1
    else:
        request["body"][change] = {"model": "other", "port": 1234, "path": "/other"}[change]
    with pytest.raises((ValueError, TimeoutError)):
        probe_site_http(request, lookup, claim)
    assert not calls and not claims


@pytest.mark.parametrize("response", ["redirect", "oversize", "short", "model", "answer", "slow"])
def test_unverified_http_result_and_lost_reply_never_trigger_second_request(router, response):
    request, _, lookup, claim, mode, calls, claims = router
    mode["value"] = response
    if response == "slow":
        request["expires_at"] = time.time() + 0.10
    with pytest.raises((ValueError, OSError)):
        probe_site_http(request, lookup, claim)
    assert len(calls) == len(claims) == 1
    request["expires_at"] = time.time() + 1
    with pytest.raises(ValueError, match="claimed"):
        probe_site_http(request, lookup, claim)
    assert len(calls) == 1


@pytest.mark.parametrize("changed_after", [False, True])
def test_changed_router_generation_before_or_after_the_real_request(router, changed_after):
    request, frozen, lookup, claim, _, calls, claims = router
    def observe(_):
        if changed_after and not calls:
            return frozen["router_identity"]
        return {**frozen["router_identity"], "runtime_sha256": "c"*64}
    with pytest.raises(ValueError, match="generation changed"):
        probe_site_http(request, lookup, claim, observe_router_now=observe)
    assert len(calls) == len(claims) == int(changed_after)


def test_wrong_tcp_owner_receives_no_http_and_cannot_trigger_a_retry(router, monkeypatch):
    request, _, lookup, claim, _, calls, claims = router
    def wrong_owner(*_):
        raise ValueError("wrong TCP owner")
    monkeypatch.setattr("pilot_infra.pd_site_probe.verify_router_connection", wrong_owner)
    with pytest.raises(ValueError, match="TCP owner"):
        probe_site_http(request, lookup, claim)
    with pytest.raises(ValueError, match="claimed"):
        probe_site_http(request, lookup, claim)
    assert len(claims) == 1 and not calls


def test_accepted_tcp_socket_uses_exact_four_tuple_and_rejects_ambiguity(tmp_path):
    table = tmp_path / "self/net/tcp"
    table.parent.mkdir(parents=True)
    server, client = _loopback_endpoints(12000), _loopback_endpoints(13000)
    def endpoint(addresses):
        return min(addresses, key=len)
    def row(local, remote, state, inode):
        return f" 1: {endpoint(local)} {endpoint(remote)} {state} 0 0 0 0 0 {inode}\n"
    others = row(client, server, "01", 7) + row(server, client, "0A", 8) + row(server, _loopback_endpoints(13001), "01", 9)
    header = "sl local_address rem_address st tx_queue tr retrnsmt uid timeout inode\n"
    table.write_text(header + others)
    assert _accepted_inode(tmp_path, server, client) is None
    table.write_text(header + others + row(server, client, "01", 123))
    assert _accepted_inode(tmp_path, server, client) == "123"
    table.with_name("tcp6").write_text(header + row(server, client, "01", 456))
    with pytest.raises(ValueError, match="Ambiguous"):
        _accepted_inode(tmp_path, server, client)


@pytest.mark.skipif(sys.platform != "linux", reason="Linux procfs TCP and process file descriptors")
def test_linux_process_holds_the_accepted_loopback_connection(monkeypatch):
    frozen = {"router_watch": {"init_pid": os.getpid(), "role_pids": [os.getpid()]},
              "router_netns": [1, 2], "router_identity": {"container_id": "linux-test"}}
    monkeypatch.setattr("pilot_infra.pd_site_runtime.observe_runtime", lambda *_: frozen["router_identity"])
    with socket.socket() as listener, socket.socket() as client:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        frozen["router_port"] = listener.getsockname()[1]
        client.connect(listener.getsockname())
        with listener.accept()[0]:
            verify_router_connection(frozen, client, time.time()+2)
