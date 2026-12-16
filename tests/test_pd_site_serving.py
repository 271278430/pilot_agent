import copy
import hashlib
import json
import os
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest

from pilot_host.bridge import HostDomain
from pilot_infra import pd_site_serving
from pilot_infra.pd_site_adapter import PDSiteAdapter
from pilot_infra.pd_site_collection import collection_digest
from pilot_infra.pd_site_observer import PDSiteObserver
from pilot_infra.pd_site_observer_store import PDObserverStore
from pilot_infra.pd_site_serving import PDOnlineRequests
from pilot_infra.store import digest
from tests.test_distributed_planning import plan
from tests.test_pd_host_lifecycle import prepare_host_site


class Router(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        encoded = self.rfile.read(int(self.headers["Content-Length"]))
        body = json.loads(encoded)
        router = self.server
        router.wire_sha256 = hashlib.sha256(encoded).hexdigest()
        router.sent.append((self.path, self.headers["X-Request-ID"], body))
        if hasattr(router, "capture_request"):
            router.capture_request(body["user"])
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        def frame(text, *, finish=None, usage=None, model=None):
            data = {"id": "router-response", "model": model or body["model"], "usage": usage,
                    "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": finish}]}
            self.wfile.write(("data: " + json.dumps(data) + "\n\n").encode())
            self.wfile.flush()

        try:
            if body.get("chat_template_kwargs") != {"enable_thinking": False}:
                frame("", finish="length", usage={"prompt_tokens": 4, "completion_tokens": body["max_tokens"]})
                self.wfile.write(b"data: [DONE]\n\n")
                return
            frame("春", usage={"prompt_tokens": 4, "completion_tokens": 0})
            router.first.set()
            router.proceed.wait(8)
            frame("天", finish="stop", usage={"prompt_tokens": 4, "completion_tokens": 2},
                  model="different-model" if router.mode == "wrong-model" else None)
            if router.mode != "truncated":
                self.wfile.write(b"data: [DONE]\n\n")
        except (OSError, ValueError):
            pass


@pytest.fixture
def router():
    server = ThreadingHTTPServer(("127.0.0.1", 0), Router)
    server.sent = []
    server.mode = "ok"
    server.first, server.proceed = threading.Event(), threading.Event()
    server.proceed.set()
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .02}, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.proceed.set()
        server.shutdown()
        server.server_close()
        thread.join(2)


def topology():
    value = {**plan(), "pd_transport": "ssh_tcp", "pd_online_serving": True, "max_concurrency": 1}
    for node in value["nodes"]:
        node["rdma_device"] = None
    return value


@pytest.fixture
def online_site(tmp_path, monkeypatch, router, request):
    call, data, runtime, _ = prepare_host_site(tmp_path, monkeypatch)
    value = topology()
    session = getattr(request, "param", None)
    if isinstance(session, tuple):
        session, protocol = session
        value.update(pd_online_protocol=protocol, max_concurrency=2)
    value["nodes"][0]["ports"]["router"] = router.server_port
    data.registry.get("node-0")["policy"]["network_ports"].append(router.server_port)
    tid = (data.create(value, session_id=session) if session else call("create", **value))["id"]
    review = call("review", task_id=tid)
    assert review["review_digest"], review["preflight"]
    task = call("start", task_id=tid, expected_digest=review["review_digest"])
    assert data.verified_evidence(task, task["evidence"])
    assert task["status"] == "running"
    sites, scopes = {}, {}
    live = copy.deepcopy(task["site_readiness"])
    for node in task["plan"]["nodes"]:
        role, server = node["role"], node["server_id"]
        scope = next(req["scope"] for _, action, req in runtime.calls if action == "collect" and req["scope"]["role"] == role)
        scopes[role] = scope
        folder = tmp_path / role
        folder.mkdir(mode=0o700)
        PDObserverStore(folder, initialize=True)
        obs = sites[role] = PDSiteObserver(folder)
        obs.store.boot_id = lambda: "fixture-boot"
        frozen = {"boot_id": obs.store.boot_id(), "lease_deadline": task["deadline"], "served_model_name": value["served_model_name"],
                  "acceptance_probe_id": task["acceptance_probe_id"]}
        if role == "prefill":
            frozen.update(router_netns=[1, 2], site_netns=[1, 3], router_port=router.server_port, router_watch={"role_pids": [9]},
                          router_identity={k: live[server]["router"][k] for k in ("container_id", "runtime_sha256")})
        with obs.store._db(write=True) as db:
            db.execute("INSERT INTO runs(run_id,scope,frozen,lifecycle,probe_state,result) VALUES(?,?,?,?,?,?)",
                       (task["run_id"], json.dumps(scope, sort_keys=True, separators=(",", ":")), json.dumps(frozen),
                        "active" if role == "prefill" else "baselined", "completed" if role == "prefill" else "unclaimed",
                        json.dumps(task["evidence"]["http"]) if role == "prefill" else None))
            obs.store._event(db, task["run_id"], "baseline_recorded")
        monkeypatch.setattr(obs, "_readiness", lambda scope, *, arm=True: live[scope["server_id"]])
        monkeypatch.setattr(obs, "_sealed_" + role, lambda scope, *_: task["site_collection"][scope["role"]]["receipt"])
    monkeypatch.setattr(pd_site_serving, "_current_netns", lambda: [1, 2])
    monkeypatch.setattr(pd_site_serving, "observe_runtime", lambda *args: {"container_id": "e"*64, "runtime_sha256": "7"*64})
    monkeypatch.setattr(pd_site_serving, "verify_router_connection", lambda frozen, sock, end: (
        sock.getpeername() == ("127.0.0.1", router.server_port) or pytest.fail("Unexpected socket destination")))
    state = SimpleNamespace(call=call, task=task, adapter=PDSiteAdapter(tmp_path), data=data, router=router, live=live,
                            sites=sites, scopes=scopes, lost=None, requests=[], samples=[])
    state.baselines = {req["scope"]["role"]: req for _, action, req in runtime.calls if action == "baseline"}
    exchange = runtime.observe_files

    def transport(server, command, arguments, timeout):
        req = arguments["request"]
        if not req["action"].startswith("serving_"):
            return exchange(server, command, arguments, timeout)
        state.requests.append(copy.deepcopy(req))
        response = sites[req["scope"]["role"]].handle(req)
        if req["action"] == state.lost:
            state.lost = None
            raise ConnectionResetError()
        return {**{k: req[k] for k in ("protocol", "action", "nonce", "scope")}, "result": response}

    runtime.observe_files = transport
    state.request = SimpleNamespace(service_id="live-pd", request_id="first", prompt="private prompt fixture", max_tokens=8)
    state.attempt = "a" * 32

    def generate(*, cancelled=lambda: False, progress=None, deadline=None):
        return state.adapter.online_generate(task, state.request, state.attempt, deadline or time.time() + 10, cancelled,
                                             progress or state.samples.append, time.perf_counter())

    state.generate = generate
    try:
        yield state
    finally:
        router.proceed.set()
        for site in sites.values():
            site.close()
        assert data.get(tid)["restored"] or call("stop", task_id=tid)["restored"]


@pytest.mark.pilot_scenario("cross_node")
def test_original_pd_request_stream_lost_submit_restart_and_redacted_receipt(online_site):
    s = online_site
    s.lost = "serving_begin"
    s.request.prompt = "请回答：哪个季节？"
    s.request.max_tokens = 5
    text, sample = s.generate()
    assert text == "春天" and sample["output_chars"] == 2 and sample["content_chunks"] == 2
    assert sample["completion_tokens"] == 2 and sample["prompt_tokens"] == 4
    assert sample["output_sha256"] == hashlib.sha256(text.encode()).hexdigest() and sample["ttft_ms"] > 0
    proof = sample["generation_protocol"]
    assert s.samples[0] == {"identity_before_send": True, "pd_dispatch_intent": True, "pd_expected_protocol_sha256": digest(proof)}
    assert [(path, attempt, body["messages"]) for path, attempt, body in s.router.sent] == [
        ("/v1/chat/completions", s.attempt, [{"role": "user", "content": s.request.prompt}])]
    body = s.router.sent[0][2]
    assert body["user"] == s.attempt != s.task["acceptance_probe_id"]
    assert body["stream_options"] == {"include_usage": True} and body["chat_template_kwargs"] == {"enable_thinking": False}
    assert proof == {"version": "pd-sse-v2", "model": s.task["plan"]["served_model_name"], "method": "POST", "path": "/v1/chat/completions",
                     "stream": True, "temperature": 0, "max_tokens": 5, "enable_thinking": False,
                     "request_sha256": digest(body), "wire_sha256": s.router.wire_sha256}
    formal = s.task["evidence"]["http"]["generation_protocol"]
    assert formal["max_tokens"] == 8 and formal["stream"] is False and formal["enable_thinking"] is False
    assert formal["model"] == proof["model"] and formal["wire_sha256"] != proof["wire_sha256"]
    assert s.call("inspect", task_id=s.task["id"], run_id=s.task["run_id"])["formal_run"]["generation_protocol"] == formal
    begin, = [req for req in s.requests if req["action"] == "serving_begin"]
    assert s.sites["prefill"].handle(begin) == {"status": "succeeded"}
    s.sites["prefill"].close()
    s.sites["prefill"].online = PDOnlineRequests(s.sites["prefill"])
    result = s.adapter.online_attempt(s.task, s.request.service_id, s.request.request_id, s.attempt)
    assert set(result) == {"status", "sample"} and result["status"] == "succeeded"
    assert result["sample"]["output_sha256"] == sample["output_sha256"]
    assert result["sample"]["generation_protocol"] == proof
    with s.sites["prefill"].store._db() as db:
        row, = db.execute("SELECT * FROM online_requests")
        stored = str(tuple(row))
        assert s.request.prompt not in stored and text not in stored
    assert len(s.router.sent) == 1


def test_versioned_acceptance_rechecks_protocol_even_when_both_archives_agree(online_site):
    s = online_site
    for change in ("missing", "thinking", "wire"):
        task = copy.deepcopy(s.task)
        http = task["site_collection"]["http"]
        if change == "missing":
            del http["generation_protocol"]
        elif change == "thinking":
            http["generation_protocol"]["enable_thinking"] = 0
        else:
            http["generation_protocol"]["wire_sha256"] = "0" * 64
        task["evidence"]["http"] = copy.deepcopy(http)
        task["evidence"]["site_collection_sha256"] = collection_digest(task["site_collection"])
        assert not s.data.verified_evidence(task, task["evidence"])


@pytest.mark.parametrize("change", ["wire", "missing", "thinking", "type"])
def test_success_receipt_must_match_the_actual_requested_protocol(online_site, monkeypatch, change):
    s = online_site
    site = s.sites["prefill"]
    handle = site.handle

    def changed(request):
        result = copy.deepcopy(handle(request))
        sample = result.get("sample") or {}
        if "generation_protocol" in sample:
            proof = sample["generation_protocol"]
            if change == "wire":
                proof["wire_sha256"] = "f" * 64
            elif change == "missing":
                del sample["generation_protocol"]
            elif change == "thinking":
                proof["enable_thinking"] = True
            else:
                proof["temperature"] = False
        return result

    monkeypatch.setattr(site, "handle", changed)
    with pytest.raises(ValueError):
        s.generate()
    assert len(s.router.sent) == 1
    assert all("generation_protocol" not in row for row in s.samples)


@pytest.mark.parametrize("defect", ["wrong-model", "truncated", "socket-owner"])
def test_pd_request_does_not_confirm_unowned_or_incomplete_stream(online_site, monkeypatch, defect):
    s = online_site
    s.router.mode = defect
    if defect == "socket-owner":
        def changed(*_):
            raise ValueError("socket peer changed")
        monkeypatch.setattr(pd_site_serving, "verify_router_connection", changed)
    with pytest.raises(ValueError):
        s.generate()
    result = s.adapter.online_attempt(s.task, s.request.service_id, s.request.request_id, s.attempt)
    assert result["status"] == "failed" and len(s.router.sent) == int(defect != "socket-owner")
    if defect != "socket-owner":
        assert max(sample.get("output_chars", 0) for sample in s.samples) >= 1
    else:
        assert all("generation_protocol" not in row for row in s.samples)
    s.request.request_id, s.attempt = "later", "b"*32
    with pytest.raises(ValueError):
        s.generate()
    assert len(s.router.sent) == int(defect != "socket-owner")


@pytest.mark.parametrize("defect", ["opt-out", "changed-plan", "decode", "prefill", "revocation", "policy-replaced", "sealed", "token-budget", "old-short-answer"])
def test_original_plan_both_engines_and_current_node_policy_required(online_site, defect):
    s = online_site
    if defect == "opt-out":
        s.task["plan"].pop("pd_online_serving")
    if defect == "changed-plan":
        s.task["plan"]["max_new_tokens"] += 1
    if defect in {"decode", "prefill"}:
        server = "node-0" if defect == "prefill" else "node-1"
        s.live[server]["router" if defect == "prefill" else "engine"]["runtime_sha256"] = "d"*64
    if defect == "revocation":
        s.data.registry.get("node-1")["policy"]["operations"].remove("inference")
    if defect == "policy-replaced":
        s.data.registry.get("node-1")["policy_revision"] += 1
    if defect == "sealed":
        s.task["site_collection"]["decode"]["receipt"]["ranks"][0].pop("received_content")
    if defect == "token-budget":
        s.request.max_tokens = s.task["plan"]["max_new_tokens"] + 1
    if defect == "old-short-answer":
        with s.sites["prefill"].store._db(write=True) as db:
            db.execute("UPDATE runs SET result=json_remove(result,'$.generation_protocol') WHERE run_id=?", (s.task["run_id"],))
    with pytest.raises(ValueError):
        s.generate()
    assert not s.samples and not s.router.sent
    assert not any(req["action"] == "serving_begin" for req in s.requests)


def test_original_observer_fencing_closes_an_in_flight_stream(online_site):
    s = online_site
    site = s.sites["prefill"]
    s.router.proceed.clear()
    closed = threading.Event()

    def progress(sample):
        if sample.get("output_chars") and not closed.is_set():
            closed.set()
            assert site._close_observation(s.scopes["prefill"]) == {"closed": True}
            assert not site.online.live

    with pytest.raises(ValueError):
        s.generate(progress=progress)
    assert closed.is_set() and len(s.router.sent) == 1


def test_bounded_prompt_with_escaped_and_multibyte_text_uses_the_original_wire_budget(online_site):
    s = online_site
    s.request.prompt = "\x02\n" * 32000 + "推" * 512
    assert len(s.request.prompt.encode()) == 65536
    assert s.generate()[0] == "春天"
    assert s.router.sent[0][2]["messages"][0]["content"] == s.request.prompt
    begin, = [req for req in s.requests if req["action"] == "serving_begin"]
    assert len(json.dumps(begin, separators=(",", ":")).encode()) < 128 * 1024


def test_refuse_unknown_submission_and_cancel_does_not_replay(online_site):
    s = online_site
    s.router.proceed.clear()
    called = threading.Event()

    def progress(sample):
        s.samples.append(sample)
        if sample.get("output_chars"):
            called.set()

    with pytest.raises(InterruptedError):
        s.generate(progress=progress, cancelled=called.is_set)
    assert s.router.first.is_set() and called.is_set()
    assert s.adapter.online_attempt(s.task, s.request.service_id, s.request.request_id, s.attempt)["status"] == "cancelled"
    site = s.sites["prefill"]
    other = PDOnlineRequests(site)
    try:
        begin = next(req for req in s.requests if req["action"] == "serving_begin")
        key = {k: begin["body"][k] for k in ("attempt", "service_id", "request_id")}
        assert other.handle({**begin, "action": "serving_read", "body": key})["status"] == "cancelled"
        with pytest.raises(ValueError):
            other.handle({**begin, "body": {**begin["body"], "request_id": "another", "attempt": "b"*32}})
        assert len(s.router.sent) == 1
    finally:
        other.close()


def test_cancel_before_begin_and_no_arbitrary_http_destination(online_site):
    s = online_site
    assert s.adapter.online_attempt(s.task, s.request.service_id, s.request.request_id, s.attempt, cancel=True)["status"] == "cancelled"
    with pytest.raises(ValueError):
        s.generate()
    begin = next(req for req in s.requests if req["action"] == "serving_begin")
    for extra in ({"url": "http://outside.invalid/"}, {"port": 443}, {"path": "/different"}, {"headers": {}}):
        with pytest.raises(ValueError):
            s.sites["prefill"].handle({**begin, "body": {**begin["body"], **extra}})
    with pytest.raises(ValueError, match="approved"):
        s.sites["prefill"].handle({**begin, "body": {**begin["body"], "plan": {**begin["body"]["plan"], "max_concurrency": 8}}})
    assert not s.router.sent


@pytest.mark.parametrize("previous", ["missing", "pd-sse-v1"])
def test_old_observer_blocks_review_before_any_device_is_started(tmp_path, monkeypatch, previous):
    call, _, runtime, _ = prepare_host_site(tmp_path, monkeypatch)
    value = topology()
    tid = call("create", **value)["id"]
    if previous == "missing":
        runtime.fail = "serving_capability"
    else:
        def older(action, reply):
            if action == "serving_capability" and reply["scope"]["role"] == "decode":
                reply["result"]["online_protocol"] = previous
        runtime.mutate = older
    review = call("review", task_id=tid)
    assert not review["review_digest"] and not review["preflight"]["ready_for_execution"]
    assert any("在线 PD" in reason for reason in review["preflight"]["execution_blockers"])
    assert not any(action == "launch" for _, action, _ in runtime.calls)


def test_concurrent_generation_keeps_unsettled_attempts_in_their_original_slots(online_site):
    from pilot_infra.pd_site_probe import CONCURRENT_PROTOCOL, ONLINE_PROTOCOL

    online = online_site.sites["prefill"].online
    run = online_site.task["run_id"]
    with online.store._db(write=True) as db:
        def insert(name, status, binding):
            db.execute("INSERT INTO online_requests VALUES(?,?,?,?,?,?,?,NULL)",
                       (run, "service", name, name, binding, time.time() + 60, status))
        insert("never-dispatched", "cancelled", None)
        insert("interrupted", "cancelled", "approved")
        online.capacity(db, run, 2, protocol=CONCURRENT_PROTOCOL)
        with pytest.raises(ValueError, match="no confirmed completion"):
            online.capacity(db, run, 2, protocol=ONLINE_PROTOCOL)
        insert("sibling", "running", "approved")
        with pytest.raises(ValueError, match="no confirmed free slot"):
            online.capacity(db, run, 2, protocol=CONCURRENT_PROTOCOL)
        db.execute("UPDATE online_requests SET status='succeeded' WHERE run_id=? AND request='sibling'", (run,))
        online.capacity(db, run, 2, protocol=CONCURRENT_PROTOCOL)
        insert("unsettled", "failed", "approved")
        with pytest.raises(ValueError, match="no confirmed free slot"):
            online.capacity(db, run, 2, protocol=CONCURRENT_PROTOCOL)


def test_unversioned_online_run_retains_its_original_review_history_and_can_retire(tmp_path, monkeypatch):
    call, data, runtime, _ = prepare_host_site(tmp_path, monkeypatch)
    value = topology()
    new = call("create", **value)
    assert new["plan"]["pd_online_protocol"] == "pd-sse-v2" and call("create", **value)["plan_digest"] == new["plan_digest"]
    tid = new["id"]
    del new["plan"]["pd_online_protocol"]
    new["plan_digest"] = digest(new["plan"])
    with data.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(new), tid))
    assert call("create", **value) == new
    with pytest.raises(ValueError):
        call("create", **value, pd_online_protocol="pd-sse-v2")
    assert not call("review", task_id=tid)["review_digest"]
    with monkeypatch.context() as legacy:
        def allow_previous(adapter, task, checked):
            assert checked["ready_for_review"] and "pd_online_protocol" not in task["plan"]
            for node in task["plan"]["nodes"]:
                assert adapter._call(task, node, "serving_capability") == {"online_protocol": "pd-sse-v1"}
                assert all(adapter._call(task, node, "admit", with_recipe=True).values())
        def older(action, reply):
            if action == "serving_capability":
                reply["result"]["online_protocol"] = "pd-sse-v1"
        legacy.setattr(runtime, "mutate", older)
        legacy.setattr(PDSiteAdapter, "preflight", allow_previous)
        review = call("review", task_id=tid)
        assert review["review_digest"], review["preflight"]["execution_blockers"]
        old = call("start", task_id=tid, expected_digest=review["review_digest"])
    assert old["status"] == "running" and old["plan_digest"] == new["plan_digest"]
    assert "generation_protocol" not in old["evidence"]["http"] and data.verified_evidence(old, old["evidence"])
    with pytest.raises(ValueError):
        call("online-target", task_id=tid)
    assert call("stop", task_id=tid)["restored"] and data.get(tid)["plan_digest"] == new["plan_digest"]



@pytest.mark.pilot_scenario("cross_node", workflow="pd_online_retirement")
def test_owner_attaches_generates_reopens_and_retires_the_original_two_nodes(online_site, tmp_path):
    s = online_site
    def owner(action, **values):
        return HostDomain(tmp_path).call("infra-serving-" + action, role="owner", arguments={"service_id": "live-pd", **values})

    installed = owner("create", task_id=s.task["id"])
    assert installed["members"][0]["phase"] == "ready"
    try:
        payload = {"request_id": "route", "prompt": s.request.prompt, "expected_output": "春天", "max_tokens": 8}
        s.lost = "serving_read"
        result = owner("generate", **payload)
        assert result["status"] == "succeeded" and result["text"] == "春天"
        assert result["identity_before_send"] and result["identity_after_stream"] and result["pd_attempt_settled"]
        assert result["deployment"]["run_id"] == s.task["run_id"] and result["output_chars"] == result["completion_tokens"] == 2
        saved = owner("view", request_id="route")["receipt"]
        assert saved["output_sha256"] == result["output_sha256"] and "text" not in saved and "pd_transfer" not in saved
        assert saved["generation_protocol"]["wire_sha256"] == s.router.wire_sha256
        assert owner("generate", **payload)["attempt_id"] == result["attempt_id"]
        assert len(s.router.sent) == 1 and s.request.prompt not in json.dumps(saved)
    finally:
        owner("retire", request_id="retire", expected_revision=installed["revision"])
        retired = owner("reconcile")
    assert retired["lifecycle"] == "retired" and retired["members"][0]["phase"] == "released"
    restored = s.call("inspect", task_id=s.task["id"], run_id=s.task["run_id"])["formal_run"]
    assert restored["request_verified"] and restored["restored_roles"] == {"prefill": True, "decode": True}


def attach_online_channels(s, monkeypatch):
    from pilot_infra import pd_site_capture, pd_site_decode, pd_site_prefill
    from pilot_infra.pd_site_prefill_capture import SitePrefillCapture
    from tests.pd_prefill_cpu_scenario import prefill_content_packets
    from tests.test_pd_site_content import decode_content_packets

    task = s.task
    captures = {}
    def bind(path, gid):
        path.touch()
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.bind(("127.0.0.1", 0))
        receiver.setblocking(False)
        return receiver

    monkeypatch.setattr(pd_site_capture, "_bind", bind)
    monkeypatch.setattr(pd_site_capture._SiteCapture, "_packet", lambda c: json.loads(c.receiver.recv(16384)))
    if os.name != "posix":
        monkeypatch.setattr(pd_site_capture, "_private_root", lambda root: root)
        monkeypatch.setattr(pd_site_capture, "_sync_directory", lambda folder: None)
    for module in (pd_site_capture, pd_site_decode, pd_site_prefill):
        monkeypatch.setattr(module, "observe_runtime", lambda *_: {"container_id": "e"*64, "runtime_sha256": "7"*64})
    for role, site in s.sites.items():
        scope = s.scopes[role]
        pid = 100 if role == "prefill" else 200
        node = next(n for n in task["plan"]["nodes"] if n["role"] == role)
        reviewed = next(n for n in task["review"]["scope"]["nodes"] if n["role"] == role)
        frozen = {"scope": scope, "acceptance_probe_id": task["acceptance_probe_id"], "engine_identity": {"container_id": "e"*64, "runtime_sha256": "7"*64},
                  "gpu_ids": node["gpu_ids"], "engine_watch": {"init_pid": pid, "role_pids": [pid + 1, pid + 2]},
                  "engine_uid": pid + 10, "engine_netns": [4, pid], "route_pid": pid + 1, "rank_pids": [pid + 2],
                  "lease_deadline": task["deadline"], "parallel": {"tp": 1, "dp": 1, "pp": 1}}
        frozen["loaded_sources"] = pd_site_decode.AUX_SOURCES
        capture_type = pd_site_capture.SiteDecodeCapture
        if role == "prefill":
            capture_type = SitePrefillCapture
            frozen.update(pd_state_manifest=reviewed["pd_state_manifest"], loaded_sources=pd_site_prefill.PREFILL_CANDIDATE,
                          loaded_connector_sha256=pd_site_prefill.CANDIDATE_SHA256)
        folder = site.root / "captures"
        folder.mkdir(mode=0o700, exist_ok=True)
        cap = captures[role] = site._captures[task["run_id"]] = capture_type(folder, scope, task["acceptance_probe_id"], task["deadline"])
        baseline = s.baselines[role]
        assert baseline["body"]["online_capture_plan"] == task["plan"]
        with monkeypatch.context() as enrolled:
            enrolled.setattr(site.store, "baseline", lambda *a, **kw: {"state_sha256": "f"*64})
            enrolled.setattr(site, "_capture_required", lambda *_: True)
            with pytest.raises(ValueError, match="reviewed plan"):
                site.handle({**baseline, "body": {**baseline["body"], "online_capture_plan": {**task["plan"], "max_concurrency": 8}}})
            site.handle(baseline)
        assert cap.keep_channel
        cap.arm(frozen)
        sealed = getattr(PDSiteObserver, "_sealed_" + role)
        def read(scope, body, enrollment, key=None, *, owner=site, archive=sealed):
            if key:
                return archive(owner, scope, body, enrollment, key)
            return task["site_collection"][scope["role"]]["receipt"]
        monkeypatch.setattr(site, "_sealed_" + role, read)

    room = 63
    def emit(marker):
        nonlocal room
        room += 1
        src, dst = captures["prefill"], captures["decode"]
        decoder = {**dst.frozen, "acceptance_probe_id": marker}
        target, summaries, locations = decode_content_packets(monkeypatch, decoder, room, "decode-" + marker)
        rank = dst.frozen["rank_pids"][0]
        aux = {"rank": 0, "room": room, "buffer_index": 0, "buffer_count": 1, "aux_index": 7, "payload_bytes": 8, "payload_sha256": "b"*64}
        target.insert(2, {"pid": rank, "uid": decoder["engine_uid"], "event": {"kind": "aux_tcp_written", **aux}})
        for seq, packet in enumerate(target[1:], 1):
            packet["sequence"] = seq
        source = prefill_content_packets({**src.frozen, "acceptance_probe_id": marker}, room, "prefill-" + marker, summaries, locations, aux_sends=[[aux]])
        if getattr(s.router, "wrong_marker", False):
            target[0]["event"]["marker"] = task["acceptance_probe_id"]
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as producer:
            for cap, packets in ((src, source), (dst, target)):
                for packet in packets:
                    slot = "route" if packet["pid"] == cap.frozen["route_pid"] else "rank-0"
                    watermark = cap.pages[slot]
                    assert watermark[0] == 1
                    if task["plan"]["pd_online_protocol"] == "pd-sse-v2":
                        assert packet["sequence"] == int.from_bytes(watermark[8:16], "big") + 1
                    packet["sequence"] = int.from_bytes(watermark[8:16], "big") + 1
                    watermark[8:16] = packet["sequence"].to_bytes(8, "big")
                    producer.sendto(json.dumps(packet).encode(), cap.receiver.getsockname())

    emit(task["acceptance_probe_id"])
    for role, cap in captures.items():
        collect = {"scope": cap.scope, "protocol": "pilot-pd-site-v1", "action": "collect", "nonce": "9"*32,
                   "expires_at": time.time() + 10, "body": {"engine_identity": cap.frozen["engine_identity"], "request_id": cap.marker}}
        (cap.collect_diagnostic if role == "prefill" else cap.collect)(collect)
        assert not cap.closed and cap.thread is None
    s.router.capture_request = emit


@pytest.mark.pilot_scenario("cross_node", workflow="pd_online_retirement")
@pytest.mark.parametrize("online_site", ["rank-evidence-session"], indirect=True)
def test_online_requests_rearm_original_channels_and_reopen_only_their_own_rank_receipts(online_site, tmp_path, monkeypatch):
    from pilot_infra.serving_control import ServingControl
    from pilot_infra.serving_pd import PDReplica, archive_online_transfer

    s = online_site
    task = s.task
    attach_online_channels(s, monkeypatch)
    collect_transfer = PDReplica.collect_transfer
    def collect_settled(replica, sid, rid, attempt, deadline):
        with s.data.store.db() as db:
            row = db.execute("SELECT status,ended,quality FROM serving_requests WHERE service_id=? AND request_id=?", (sid, rid)).fetchone()
        assert tuple(row) == ("succeeded", row["ended"], 1) and row["ended"] < deadline
        if rid == "observation-timeout":
            raise TimeoutError
        return collect_transfer(replica, sid, rid, attempt, deadline)
    monkeypatch.setattr(PDReplica, "collect_transfer", collect_settled)
    def owner(action, **values):
        return HostDomain(tmp_path).call("infra-serving-" + action, role="owner", arguments={"service_id": "live-pd", **values})
    installed = owner("create", task_id=task["id"])
    def generate(rid):
        return owner("generate", request_id=rid, prompt="private online payload", expected_output="春天", max_tokens=8)
    try:
        s.lost = "serving_collect_transfer"
        accepted = generate("separate")
        assert accepted["status"] == "succeeded"
        assert set(accepted["pd_transfer"]) == {"attempt_id", "run_id", "collection_sha256", "decision"}
        proof = owner("view", request_id="separate")["receipt"]["pd_transfer"]
        assert proof["decision"] == {"status": "verified", "verified_ranks": 1}
        first = proof["collection"]
        assert first["prefill"]["receipt"]["diagnostic"]["request_id"] == first["decode"]["receipt"]["ranks"][0]["request_id"] == accepted["attempt_id"]
        assert first["decode"]["receipt"]["ranks"][0]["received_content"]["kv_bytes"] > 0 and first["request_id"] != task["acceptance_probe_id"]
        assert digest(first) == proof["collection_sha256"] and "private online payload" not in json.dumps(first)
        s.router.wrong_marker = True
        second = generate("wrong-marker")
        assert second["status"] == "succeeded" and second["pd_transfer"]["decision"]["status"] == "unconfirmed"
        partial = owner("view", request_id="wrong-marker")["receipt"]["pd_transfer"]["collection"]
        assert partial["prefill"]["status"] == "collected" and partial["decode"]["status"] == "unconfirmed"
        s.router.wrong_marker = False
        assert generate("next")["pd_transfer"]["decision"] == proof["decision"]
        assert generate("separate")["attempt_id"] == accepted["attempt_id"] and len(s.router.sent) == 3
        recent = owner("view")["recent_requests"]
        assert all(set(r["pd_transfer"]) == {"attempt_id", "run_id", "collection_sha256"} for r in recent)
        scoped = s.data.infra.call_tool("serving_status", "rank-evidence-session", "infra-lead", {"service_id": "live-pd", "request_id": "separate"})
        assert scoped["services"][0]["receipt"]["pd_transfer"] == accepted["pd_transfer"]
        control = ServingControl(s.data.infra)
        cache, sql = {}, []
        with s.data.store.db() as db:
            db.set_trace_callback(sql.append)
            for rid in ("separate", "wrong-marker", "next"):
                brief = control.requests.receipt(control.requests.lookup(db, "live-pd", rid), db=db, transfer_cache=cache)
                assert "collection" not in brief["pd_transfer"]
        assert sum("SELECT data FROM pd_tasks" in statement for statement in sql) == 1
        timed = generate("observation-timeout")
        assert timed["status"] == "succeeded" and timed["quality_passed"] and timed["pd_transfer"]["decision"]["status"] == "unconfirmed"
    finally:
        owner("retire", request_id="retire", expected_revision=installed["revision"])
        owner("reconcile")
    assert owner("view", request_id="separate")["receipt"]["pd_transfer"] == proof
    with s.data.store.db() as db:
        db.execute("DELETE FROM serving_pd_transfers WHERE service_id=? AND request_id=?", ("live-pd", "separate"))
    assert owner("view", request_id="separate")["receipt"]["pd_transfer"]["decision"]["status"] == "unconfirmed"
    scoped = s.data.infra.call_tool("serving_status", "rank-evidence-session", "infra-lead", {"service_id": "live-pd", "request_id": "separate"})
    assert scoped["services"][0]["receipt"]["pd_transfer"] == {"decision": {"status": "unconfirmed", "reason": "observation_missing"}}
    assert "decision" not in next(r for r in owner("view")["recent_requests"] if r["request_id"] == "separate")["pd_transfer"]
    with s.data.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        for missing in ("decode", "prefill"):
            one = {**first, missing: {"status": "unconfirmed"}}
            index = archive_online_transfer(db, task, "live-pd", "separate", accepted["attempt_id"],
                                            {"collection": one, "collection_sha256": digest(one)})
            assert index["decision"]["status"] == ("unconfirmed" if missing == "decode" else "verified")
        assert index == accepted["pd_transfer"]
        with pytest.raises(ValueError, match="original request"):
            archive_online_transfer(db, task, "live-pd", "wrong-marker", second["attempt_id"], proof)
        original = json.loads(db.execute("SELECT evidence FROM serving_requests WHERE service_id=? AND request_id=?", ("live-pd", "separate")).fetchone()[0])
        original["pd_transfer"]["decision"] = {"status": "unconfirmed"}
        db.execute("UPDATE serving_requests SET evidence=? WHERE service_id=? AND request_id=?",
                   (json.dumps(original), "live-pd", "separate"))
    assert owner("view", request_id="separate")["receipt"]["pd_transfer"] == proof
    damaged = copy.deepcopy(first)
    damaged["decode"]["receipt"]["ranks"][0]["received_location_sha256"] = "8"*64
    with s.data.store.db() as db:
        db.execute("UPDATE serving_pd_transfers SET collection=? WHERE service_id=? AND request_id=?", (json.dumps(damaged), "live-pd", "separate"))
    assert owner("view", request_id="separate")["receipt"]["pd_transfer"] == {"decision": {"status": "unconfirmed", "reason": "observation_missing"}}


@pytest.mark.pilot_scenario("cross_node", workflow="pd_online_retirement")
@pytest.mark.parametrize("online_site", [("concurrent-scope", "pd-sse-v3")], indirect=True)
def test_two_online_requests_reopen_their_own_overlapping_capture_windows(online_site, tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from pilot_infra.pd_site_collection import transfer_verification

    s = online_site
    attach_online_channels(s, monkeypatch)
    arrivals = threading.Barrier(2)
    published = threading.Barrier(2)
    posting = threading.Lock()
    emit = s.router.capture_request

    def overlap(marker):
        arrivals.wait(12)
        with posting:
            emit(marker)
        published.wait(12)

    s.router.capture_request = overlap
    def owner(op, **args):
        return HostDomain(tmp_path).call("infra-serving-" + op, role="owner", arguments={"service_id": "together", **args})

    installed = owner("create", task_id=s.task["id"], policy={"per_replica": 2, "max_concurrency": 2})
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(owner, "generate", request_id=rid, prompt=rid, expected_output="春天", max_tokens=8, timeout_seconds=45)
                       for rid in ("first", "second")]
            replies = [future.result(timeout=55) for future in futures]
        records = []
        for rid, reply in zip(("first", "second"), replies, strict=True):
            assert reply["status"] == "succeeded" and reply["generation_protocol"]["version"] == "pd-sse-v3", reply
            proof = owner("view", request_id=rid)["receipt"]["pd_transfer"]
            assert proof["decision"] == {"status": "verified", "verified_ranks": 1}, proof
            collection = proof["collection"]
            for role in ("prefill", "decode"):
                window = collection[role]["capture_window"]
                assert window["attempt"] == reply["attempt_id"] and window["role"] == role and window["start"] == [0, 0]
                assert all(end > 0 for end in window["end"])
            assert collection["prefill"]["capture_window"]["room"] == collection["decode"]["capture_window"]["room"]
            records.append(collection)
        left, right = records
        for role in ("prefill", "decode"):
            a, b = left[role]["capture_window"], right[role]["capture_window"]
            assert a["epoch"] == b["epoch"] and a["room"] != b["room"] and a["attempt"] != b["attempt"]
        for damaged in (None, right["decode"]["capture_window"], {**left["decode"]["capture_window"], "start": [True, 0]},
                        {**left["decode"]["capture_window"], "end": [1, 513]}):
            changed = {**left, "decode": {**left["decode"], "capture_window": damaged}}
            assert transfer_verification(s.task, changed, online_attempt=left["request_id"])["status"] == "unconfirmed"
    finally:
        owner("retire", request_id="finish", expected_revision=installed["revision"])
        owner("reconcile")
    assert s.data.get(s.task["id"])["restored"]
    assert owner("view", request_id="second")["receipt"]["pd_transfer"]["collection"] == right


def test_expiry_preserves_confirmed_prefix_and_original_binding(online_site):
    s = online_site
    s.router.proceed.clear()
    deadline = time.time() + 2
    with pytest.raises((InterruptedError, ValueError, TimeoutError)):
        s.generate(deadline=deadline)
    assert s.router.first.is_set()
    assert any(sample.get("output_sha256") == hashlib.sha256("春".encode()).hexdigest() for sample in s.samples)
    begin, = [req for req in s.requests if req["action"] == "serving_begin"]
    assert begin["expires_at"] <= deadline
    assert len(s.router.sent) == 1 and s.adapter.online_attempt(s.task, s.request.service_id, s.request.request_id, s.attempt)["status"] != "succeeded"


def test_restart_while_original_dispatcher_owns_a_request_cannot_claim_a_slot_or_renew(online_site):
    s = online_site
    s.router.proceed.clear()
    checked = threading.Event()
    def inspect(sample):
        if not sample.get("output_chars") or checked.is_set():
            return
        checked.set()
        site = s.sites["prefill"]
        restarted = PDOnlineRequests(site)
        begin = next(req for req in s.requests if req["action"] == "serving_begin")
        key = {k: begin["body"][k] for k in ("attempt", "service_id", "request_id")}
        stream, = site.online.live.values()
        heartbeat = stream.heartbeat
        recovered = site.handle({**begin, "action": "serving_read", "body": key})
        assert "text" not in recovered and stream.heartbeat == heartbeat
        assert restarted.handle({**begin, "action": "serving_read", "body": key}) == {"status": "unknown"}
        with pytest.raises(ValueError):
            restarted.handle({**begin, "body": {**begin["body"], "request_id": "other", "attempt": "c"*32}})
        restarted.close()
        s.router.proceed.set()
    assert s.generate(progress=inspect)[0] == "春天" and checked.is_set()
    assert len(s.router.sent) == 1


def test_frozen_decode_archive_change_blocks_delivery_even_when_engine_ids_match(online_site, monkeypatch):
    s = online_site
    receipt = copy.deepcopy(s.task["site_collection"]["decode"]["receipt"])
    receipt["ranks"][0]["engine_request_id"] = "different-original"
    monkeypatch.setattr(s.sites["decode"], "_sealed_decode", lambda *_: receipt)
    with pytest.raises(ValueError):
        s.generate()
    assert not s.samples and not s.router.sent
