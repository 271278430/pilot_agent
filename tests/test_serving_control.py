import hashlib
import json
import math
import multiprocessing
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import pairwise
from types import SimpleNamespace

import pytest

from pilot_infra.service import InfraService
from pilot_infra.serving_control import ServingControl
from pilot_infra.serving_transport import CHECKPOINT_INTERVAL_SECONDS
from pilot_infra.store import digest
from pilot_infra.worker import run
from tests.test_pilot_infra import FakeEngine, create, plan, setup, start


def serving_engine(endpoint_url, stopped, generations, failing):
    class Engine(FakeEngine):
        def __init__(self, registry, task, candidate):
            super().__init__(registry, task, candidate)
            self.tid = task["id"]
            self.model = {"id": self.tid}

        def verify_identity(self, ready=True):
            return {"passed": True, "container_id": self.tid, "started_at": generations.get(self.tid, "original"),
                    "config_digest": self.candidate["digest"], "model_manifest": self.candidate["model_manifest_digest"]}

        def endpoint(self):
            return endpoint_url

        def test(self, adapter, cancelled, plan):
            if self.tid in failing:
                raise ValueError("candidate failed acceptance")
            return {**super().test(adapter, cancelled, plan), "adapter_digest": digest(adapter),
                    "chat_generation": {"model": self.model["id"], "adapter_options": adapter}}

        def stop(self):
            stopped.append(self.tid)

    return Engine


@pytest.fixture
def stream_handlers():
    return {}


@pytest.fixture
def serving(tmp_path, monkeypatch, stream_handlers):
    infra = setup(tmp_path, gpu_ids=[0, 1, 2, 3])
    with serving_lifecycle(tmp_path, monkeypatch, stream_handlers, infra) as runtime:
        yield runtime


@contextmanager
def serving_lifecycle(tmp_path, monkeypatch, stream_handlers, infra):
    output, requests, stopped, generations, failing = {}, [], [], {}, set()
    first, resume = threading.Event(), threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200 if self.path == "/health" else 404)
            self.end_headers()

        def do_POST(self):
            content = self.rfile.read(int(self.headers["Content-Length"]))
            body = json.loads(content)
            assert self.path == "/v1/chat/completions" and self.headers["X-Request-ID"] == body["user"]
            prompt = body["messages"][0]["content"]
            if observer := stream_handlers.get(None):
                observer(content)
            requests.append((body["user"], body["model"], prompt))
            self.send_response(200)
            self.end_headers()
            partial = {"choices": [{"delta": {"content": output.get(body["model"], "ok")}}]}
            self.wfile.write(b"data: " + json.dumps(partial).encode() + b"\n\n")
            self.wfile.flush()
            if prompt == "interrupt":
                return
            if prompt == "wait":
                first.set()
                resume.wait(10)
            if prompt in stream_handlers:
                stream_handlers[prompt](self.wfile)
            final = {"choices": [{"finish_reason": "stop"}], "usage": {"prompt_tokens": 2, "completion_tokens": 1}}
            try:
                self.wfile.write(b"data: " + json.dumps(final).encode() + b"\n\ndata: [DONE]\n\n")
            except OSError:
                pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    runner = threading.Thread(target=server.serve_forever, daemon=True)
    runner.start()

    Engine = serving_engine("http://127.0.0.1:" + str(server.server_port), stopped, generations, failing)
    monkeypatch.setattr("pilot_infra.worker.machine_probe", lambda: {})
    infra.engine_factory = Engine

    def job(job_id, adapter=None):
        run(tmp_path, job_id, Engine, lambda *args: adapter or {})

    def deploy(gpu, cold=False, *, serving=None, adapter=None, source=None):
        t = start(infra, create(infra, plan=plan(gpu_ids=[gpu], serving=serving or {})))
        if source is not None:
            (infra.workspace(t) / "adapter.py").write_bytes(source.encode())
        candidate = infra.candidate(t, {"request_id": uuid.uuid4().hex, "serving": t["plan"]["serving"],
                                        "reason": "exercise serving acceptance"})
        if not cold:
            for action in ("launch", "test"):
                job(infra.submit(t, action, candidate["id"])["job_id"], adapter)
        return t["id"]

    control = ServingControl(infra)
    try:
        yield control, deploy, job, output, requests, stopped, first, resume, generations, failing
    finally:
        resume.set()
        server.shutdown()
        server.server_close()
        runner.join(5)


def call(control, action, **args):
    return control.call(action, {"service_id": "chat", **args})


def route_ids(prefix="r"):
    buckets = {}
    for i in range(20):
        rid = f"{prefix}-{i}"
        bucket = int.from_bytes(hashlib.sha256(("chat/" + rid).encode()).digest()[:8], "big") % 100
        buckets.setdefault("canary" if bucket < 50 else "baseline", rid)
    return buckets


def dispatch_checkpoint_stream(root, endpoint):
    infra = InfraService(root, engine_factory=serving_engine(endpoint, [], {}, set()), spawn_jobs=False)
    call(ServingControl(infra), "generate", request_id="checkpoint", prompt="private checkpoint prompt", timeout_seconds=45.0)


def require_legacy_profile(control, task):
    with control.infra.store.db() as db:
        db.execute("UPDATE tasks SET plan=json_set(plan,'$.workload.operator_profile',json('true')) WHERE id=?", (task,))


def test_old_profile_cannot_admit_new_traffic_or_elastic_scale_but_drains_inflight(serving, monkeypatch):
    control, deploy, _, _, arrivals, stopped, started, resume, _, _ = serving
    baseline, standby = deploy(0), deploy(1, cold=True)
    call(control, "create", task_id=baseline, policy={"queue_threshold": 1, "max_concurrency": 2, "per_replica": 1,
                                                     "max_queue": 0, "cooldown_seconds": 30})
    call(control, "scale", expected_revision=1, request_id="standby", task_ids=[baseline], standby_task_ids=[standby])
    reviewed = []

    def deny(task):
        reviewed.append(task["id"])
        raise ValueError("compute_kernels_missing")

    monkeypatch.setattr(control.infra, "verified_acceptance", deny)
    with ThreadPoolExecutor(max_workers=1) as pool:
        inflight = pool.submit(call, control, "generate", request_id="before-upgrade", prompt="wait")
        try:
            assert started.wait(5)
            assert call(control, "generate", request_id="overloaded", prompt="overload")["reason"] == "queue_full"
            with control.infra.store.db() as db:
                db.execute("UPDATE serving_services SET last_scale=0 WHERE service_id='chat'")
            require_legacy_profile(control, baseline)
            statements = []
            connect = control.infra.store.db
            reader = threading.get_ident()

            @contextmanager
            def traced():
                with connect() as db:
                    if threading.get_ident() == reader:
                        db.set_trace_callback(statements.append)
                    yield db

            with monkeypatch.context() as tracing:
                tracing.setattr(control.infra.store, "db", traced)
                upgraded = ServingControl(control.infra)
                view = call(upgraded, "view")
            assert not any(s.lstrip().upper().startswith(("UPDATE ", "INSERT ", "CREATE ", "BEGIN IMMEDIATE")) for s in statements)
            with connect() as db:
                assert db.execute("SELECT phase FROM serving_members WHERE task_id=?", (baseline,)).fetchone()[0] == "ready"
            assert view["ready_replicas"] == 0 and view["members"][0]["reason"] == "profile_review_required"
            rejected = call(upgraded, "generate", request_id="after-upgrade", prompt="must not run")
            assert rejected["status"] == "rejected" and rejected.get("attempt_id") is None
            for _ in range(2):
                view = call(upgraded, "reconcile")
                assert view["members"][0]["reason"] == "profile_retest_required" and view["members"][1]["phase"] == "cold"
            with pytest.raises(ValueError, match="recovery"):
                call(upgraded, "scale", expected_revision=view["revision"], request_id="reselect", task_ids=[baseline], standby_task_ids=[standby])
        finally:
            resume.set()
        assert inflight.result(5)["status"] == "succeeded"
    assert len(arrivals) == 1 and not stopped and reviewed == [baseline]


@pytest.mark.parametrize("coverage", ["compute_kernels_missing", "verified"])
def test_old_profile_canary_waits_for_review_of_its_own_generation(serving, monkeypatch, coverage):
    control, deploy, _, _, arrivals, stopped, _, _, _, _ = serving
    baseline, candidate = deploy(0), deploy(1)
    call(control, "create", task_id=baseline)
    call(control, "release", expected_revision=1, request_id="canary", candidate_task_id=candidate,
         steps=[50, 100], min_samples=1, min_quality_rate=1.0, max_p95_ms=20000.0)
    original = control.infra.verified_acceptance(control.infra.store.get(candidate))
    require_legacy_profile(control, candidate)
    with control.infra.store.db() as db:
        db.execute("DROP VIEW serving_unreviewed_profiles_v1")
    migrations = []
    hold = ServingControl.hold_unreviewed_profiles

    def observe(db, service_id=None):
        if service_id is None:
            migrations.append(True)
        hold(db, service_id)

    monkeypatch.setattr(ServingControl, "hold_unreviewed_profiles", staticmethod(observe))
    with ThreadPoolExecutor(max_workers=2) as pool:
        upgraded, _ = pool.map(ServingControl, [control.infra, control.infra])
    assert migrations == [True]
    checked = []

    def review(task):
        checked.append(task["id"])
        if coverage != "verified":
            raise ValueError(coverage)
        return original

    monkeypatch.setattr(control.infra, "verified_acceptance", review)
    rid = route_ids("unchecked")["canary"]
    assert call(upgraded, "generate", request_id=rid, prompt="route")["task_id"] == baseline
    view = call(upgraded, "reconcile")
    assert view["release"]["state"] == "active" and view["release"]["percent"] == 50
    assert checked == [candidate] and not stopped
    verified = coverage == "verified"
    assert view["members"][1]["phase"] == ("ready" if verified else "unhealthy")
    rid = route_ids("checked")["canary"]
    assert call(upgraded, "generate", request_id=rid, prompt="route")["task_id"] == (candidate if verified else baseline)
    assert checked == [candidate] and len(arrivals) == 2
    if verified:
        with control.infra.store.db() as db:
            row = db.execute("SELECT snapshot FROM serving_members WHERE task_id=?", (candidate,)).fetchone()
            snapshot = json.loads(row[0])
            assert snapshot["compute_profile_v1"] == original[2]["evidence_sha256"]
            db.execute("UPDATE serving_members SET snapshot=json_set(snapshot,'$.compute_profile_v1',?) WHERE task_id=?", ("0"*64, candidate))
        assert call(upgraded, "generate", request_id=route_ids("changed")["canary"], prompt="route")["task_id"] == baseline
        assert not stopped


@pytest.mark.parametrize("adapter,request_limit,effective,stop", [
    ({}, 20, 20, ["候选结束"]), ({"max_tokens": 12, "stop": ["适配结束"]}, 20, 12, ["适配结束"]),
    ({"max_tokens": 64, "stop": []}, 32, 32, []), ({"max_tokens": 12}, 3, 3, ["候选结束"]),
])
def test_original_accepted_recipe_reaches_http_and_retains_both_quality_outcomes(serving, stream_handlers, adapter, request_limit, effective, stop):
    ctl, deploy, _, output, *_ = serving
    source = "def build_options():\n    return " + repr(adapter) + "\n"
    task = deploy(0, serving={"max_new_tokens": 32, "stop": ["候选结束"]}, adapter=adapter, source=source)
    call(ctl, "create", task_id=task)
    sent = []
    stream_handlers[None] = sent.append
    request = {"request_id": "original", "prompt": "只输出答案，三加四？", "max_tokens": request_limit, "expected_output": "7"}
    original = call(ctl, "generate", **request)
    assert original["text"] == "ok" and original["quality_passed"] is False
    wire, = sent
    body = json.loads(wire)
    assert body == {"model": task, "messages": [{"role": "user", "content": request["prompt"]}],
                    "temperature": 0, "max_tokens": effective, "stop": stop, "chat_template_kwargs": {"enable_thinking": False},
                    "stream_options": {"include_usage": True}, "stream": True, "user": original["attempt_id"]}
    assert original["generation_protocol"] == {
        "model": task, "method": "POST", "path": "/v1/chat/completions", "temperature": 0, "stream": True, "enable_thinking": False,
        "max_tokens": effective, "requested_max_tokens": request_limit, "adapter_sha256": digest(adapter), "stop_count": len(stop),
        "stop_sha256": digest(stop), "request_sha256": digest(body), "wire_sha256": hashlib.sha256(wire).hexdigest()}
    output[task] = "7"
    retry = call(ctl, "generate", **{**request, "request_id": "independent", "prompt": "三加四等于几？"})
    assert retry["text"] == "7" and retry["quality_passed"] is True and retry["generation_protocol"]["request_sha256"] == digest(json.loads(sent[1]))
    receipt = call(ServingControl(ctl.infra), "generate", **request)
    assert receipt == {k: v for k, v in original.items() if k != "text"}
    assert len(sent) == 2
    with ctl.infra.store.db() as db:
        assert dict(db.execute("SELECT request_id,quality FROM serving_requests")) == {"original": 0, "independent": 1}
        stored = [json.loads(row[0]) for row in db.execute("SELECT evidence FROM serving_requests")]
    retained = json.dumps([*stored, receipt], ensure_ascii=False)
    assert all(private not in retained for private in [request["prompt"], "三加四等于几？", *stop])
    for option in ("model", "messages", "stop", "stream", "endpoint", "chat_template_kwargs"):
        with pytest.raises(ValueError, match="Extra inputs"):
            call(ctl, "generate", **request, **{option: "caller override"})
    assert len(sent) == 2
    with ctl.infra.store.db() as db:
        db.execute("UPDATE serving_requests SET evidence='{}' WHERE request_id='original'")
    old = call(ctl, "view", request_id="original")["receipt"]
    assert old["quality_passed"] is False and "generation_protocol" not in old


@pytest.mark.parametrize("defect", ["candidate", "adapter", "usage"])
def test_serving_rejects_changed_recipe_and_output_past_effective_limit(serving, stream_handlers, defect):
    ctl, deploy, _, _, arrivals, *_ = serving
    adapter = {"max_tokens": 8}
    task = deploy(0, adapter=adapter, source="def build_options():\n    return {'max_tokens': 8}\n")
    call(ctl, "create", task_id=task)
    with ctl.infra.store.db() as db:
        if defect == "candidate":
            db.execute("UPDATE tasks SET state=json_set(state,'$.candidates[0].serving.stop',json(?)) WHERE id=?", ('["changed"]', task))
        if defect == "adapter":
            db.execute("UPDATE serving_members SET snapshot=json_set(snapshot,'$.chat_generation.adapter_options.max_tokens',16)")

    def report_overrun(wire):
        wire.write(b'data: {"choices":[{"finish_reason":"length"}],"usage":{"prompt_tokens":3,"completion_tokens":9}}\n\ndata: [DONE]\n\n')
        wire.flush()

    stream_handlers["check"] = report_overrun
    receipt = call(ctl, "generate", request_id="attempt", prompt="check", max_tokens=16)
    assert receipt["status"] == "failed" and receipt["quality_passed"] is None
    if defect == "usage":
        assert len(arrivals) == 1 and receipt["reason"] == "stream_interrupted"
        assert receipt["generation_protocol"]["max_tokens"] == 8 and receipt["completion_tokens"] == 9
    else:
        assert not arrivals and receipt["reason"] == "acceptance_denied" and "generation_protocol" not in receipt


@pytest.mark.parametrize("archive", ["default", "literal", "checked", "dynamic", "altered", "digest_mismatch", "over_budget"])
def test_serving_recovers_old_accepted_options_only_from_matching_original_evidence(serving, stream_handlers, archive):
    ctl, deploy, job, *_ = serving
    options = {} if archive == "default" else {"max_tokens": 12, "stop": ["saved"]}
    if archive == "over_budget":
        options["max_tokens"] = 128
    source = ("def build_options():\n    return " + repr(options) + "\n" if archive not in {"checked", "dynamic"} else
              "def build_options():\n    n = 6 + 6\n    return {'max_tokens': n, 'stop': ['saved']}\n")
    task = deploy(0, adapter=options, source=source)
    frozen = ctl.replicas.freeze(task)
    cid, jid = frozen["candidate_id"], frozen["test_id"]
    if archive == "checked":
        job(ctl.infra.submit(ctl.infra.store.get(task), "adapter_check", cid)["job_id"], options)
    call(ctl, "create", task_id=task)
    path = ctl.infra.store.path(task, f"jobs/{jid}/result.json")
    result = json.loads(path.read_bytes())
    del result["chat_generation"]
    if archive == "default":
        del result["adapter_digest"]
    if archive == "digest_mismatch":
        result["adapter_digest"] = digest({"max_tokens": 24})
    path.write_bytes(json.dumps(result).encode())
    with ctl.infra.store.db() as db:
        db.execute("UPDATE operations SET data=json_set(json_remove(data,'$.result.chat_generation'),'$.result.evidence_sha256',?) WHERE id=?",
                   (hashlib.sha256(path.read_bytes()).hexdigest(), jid))
        db.execute("UPDATE serving_members SET snapshot=json_remove(snapshot,'$.chat_generation') WHERE task_id=?", (task,))
    if archive == "altered":
        path.write_bytes(path.read_bytes() + b" ")
    sent = []
    stream_handlers[None] = sent.append
    receipt = call(ctl, "generate", request_id="archived", prompt="test archived recipe")
    if archive in {"dynamic", "altered", "digest_mismatch", "over_budget"}:
        assert receipt["status"] == "failed" and receipt["reason"] == "acceptance_denied"
        assert not sent and "identity_before_send" not in receipt
        assert call(ctl, "view")["members"][0]["phase"] == "unhealthy"
        return
    assert receipt["status"] == "succeeded" and receipt["quality_passed"] is None
    assert receipt["generation_protocol"]["adapter_sha256"] == digest(options)
    wire, = sent
    body = json.loads(wire)
    assert body["chat_template_kwargs"] == {"enable_thinking": False}
    assert body["stop"] == options.get("stop", []) and body["max_tokens"] == options.get("max_tokens", 32)
    with ctl.infra.store.db() as db:
        member = json.loads(db.execute("SELECT snapshot FROM serving_members WHERE task_id=?", (task,)).fetchone()[0])
    assert member["chat_generation"] == {"model": task, "adapter_options": options, "adapter_sha256": digest(options)}


@pytest.mark.parametrize("defect", ["id", "model", "choice", "text_completion", "text_choice"])
def test_interleaved_generation_is_failed_without_replaying_or_counting_foreign_content(serving, stream_handlers, defect):
    ctl, deploy, _, _, arrivals, *_ = serving
    task = deploy(0)
    call(ctl, "create", task_id=task)

    def interleave(wire):
        original = {"id": "engine-generated", "model": task, "choices": []}
        other = {**original, "choices": [{"index": 1 if defect == "choice" else 0, "delta": {"content": "foreign"}}]}
        if defect in {"id", "model"}:
            other[defect] = "other-generation"
        if defect == "text_completion":
            other["object"] = "text_completion"
        if defect == "text_choice":
            other["choices"] = [{"index": 0, "text": "foreign"}]
        for frame in (original, other):
            wire.write(b"data: " + json.dumps(frame).encode() + b"\n\n")
        wire.flush()

    stream_handlers["interleaved"] = interleave
    inputs = {"request_id": "one-attempt", "prompt": "interleaved", "expected_output": "ok"}
    receipt = call(ctl, "generate", **inputs)
    assert receipt["status"] == "failed" and receipt["reason"] == "stream_interrupted"
    assert receipt["output_chars"] == 2 and receipt["output_sha256"] == hashlib.sha256(b"ok").hexdigest()
    assert "text" not in receipt
    assert call(ctl, "generate", **inputs)["attempt_id"] == receipt["attempt_id"] and len(arrivals) == 1


def test_crashed_dispatcher_preserves_last_confirmed_stream_prefix_without_replay(serving, stream_handlers):
    ctl, deploy, _, _, arrivals, _, _, resume, _, _ = serving
    task = deploy(0)
    call(ctl, "create", task_id=task)
    with ctl.replicas.engine(ctl.replicas.freeze(task)) as engine:
        endpoint = engine.endpoint()
    suffix = "测" * 128
    prefix = "ok" + suffix

    def burst(wire):
        frames = [{"choices": [{"delta": {"content": char}}]} for char in suffix]
        wire.write(b"".join(b"data: " + json.dumps(frame).encode() + b"\n\n" for frame in frames))
        wire.flush()
        resume.wait(45)

    stream_handlers["private checkpoint prompt"] = burst
    with ctl.infra.store.db() as db:
        db.executescript("""CREATE TABLE checkpoint_sizes(size INTEGER, observed REAL);
            CREATE TRIGGER count_checkpoints AFTER UPDATE OF evidence ON serving_requests
            WHEN json_type(NEW.evidence,'$.output_chars')='integer' BEGIN
                INSERT INTO checkpoint_sizes VALUES(json_extract(NEW.evidence,'$.output_chars'),julianday('now')*86400);
            END;""")
    dispatcher = multiprocessing.get_context("spawn").Process(target=dispatch_checkpoint_stream, args=(ctl.infra.root, endpoint))
    dispatcher.start()
    try:
        end = time.monotonic() + 20
        checkpoints = []
        while time.monotonic() < end and dispatcher.is_alive():
            with ctl.infra.store.db() as db:
                checkpoints = db.execute("SELECT size,observed FROM checkpoint_sizes ORDER BY rowid").fetchall()
            if checkpoints and checkpoints[-1][0] == len(prefix):
                break
            time.sleep(.05)
        assert checkpoints and checkpoints[0][0] == 2 and checkpoints[-1][0] == len(prefix) and dispatcher.is_alive()
        assert all(b[0] > a[0] and b[1] - a[1] >= CHECKPOINT_INTERVAL_SECONDS - .01 for a, b in pairwise(checkpoints))
    finally:
        dispatcher.terminate()
        dispatcher.join(10)
        resume.set()
    assert not dispatcher.is_alive()
    recovered = call(ServingControl(ctl.infra), "generate", request_id="checkpoint", prompt="private checkpoint prompt", timeout_seconds=45.0)
    assert recovered["status"] == "unknown" and recovered["output_scope"] == "confirmed_prefix"
    assert recovered["deployment"]["allocated_gpu_ids"] == [0] and recovered["identity_before_send"]
    assert "identity_after_stream" not in recovered
    assert recovered["output_chars"] == len(prefix) and recovered["output_sha256"] == hashlib.sha256(prefix.encode()).hexdigest()
    assert "text" not in recovered and len(arrivals) == 1
    with ctl.infra.store.db() as db:
        raw = db.execute("SELECT evidence FROM serving_requests WHERE request_id='checkpoint'").fetchone()[0]
    assert "private checkpoint prompt" not in raw and suffix not in raw


def test_release_uses_real_streams_and_verified_scoped_deployments(serving):
    ctl, deploy, job, output, arrivals, stopped, _, _, _, _ = serving
    baseline, candidate = deploy(0), deploy(1)
    call(ctl, "create", task_id=baseline)
    change = {"expected_revision": 1, "request_id": "release-v1", "candidate_task_id": candidate,
              "steps": [50, 100], "min_samples": 1, "min_quality_rate": 1.0, "max_p95_ms": 20000.0}
    assert set(ctl.scope("release", {"service_id": "chat", **change})) == {baseline, candidate}
    with pytest.raises(ValueError, match="scope"):
        ctl.call("release", {"service_id": "chat", **change}, allowed_tasks=[baseline])
    assert call(ctl, "release", **change)["release"]["percent"] == 50
    assert call(ctl, "release", **change)["revision"] == 2
    with pytest.raises(ValueError, match="conflict"):
        call(ctl, "release", **{**change, "min_samples": 2})
    output[candidate] = "wrong"
    for lane, rid in route_ids().items():
        payload = {"request_id": rid, "prompt": "private content", "expected_output": "ok"}
        result = call(ctl, "generate", **payload)
        assert result["status"] == "succeeded" and result["lane"] == lane
        assert result["task_id"] == (baseline if lane == "baseline" else candidate)
        duplicate = call(ctl, "generate", **payload)
        assert duplicate["attempt_id"] == result["attempt_id"] and "text" not in duplicate
        with pytest.raises(ValueError, match="different generation inputs"):
            call(ctl, "generate", **{**payload, "prompt": "different"})
    view = call(ServingControl(ctl.infra), "reconcile")
    assert view["release"]["state"] == "rolled_back" and view["release"]["reason"] == "quality_rate"
    assert view["release"]["windows"][0]["canary"]["quality_rate"] == 0
    assert view["release"]["windows"][0]["baseline"]["quality_rate"] == 1
    assert len(arrivals) == 2 and "private content" not in json.dumps(view)
    scoped = ctl.call("view", {"task_id": baseline})
    assert candidate not in json.dumps(scoped) and scoped["services"][0]["metrics"]["sample_count"] == 1
    assert scoped["services"][0]["alerts"] == []
    incident, = view["alerts"]
    assert incident["kind"] == "output_mismatch" and incident["occurrences"] == 1
    query = {"service_id": "chat", "request_id": incident["request_id"]}
    def lookup(task):
        session = ctl.infra.store.get(task)["state"]["session_id"]
        return ctl.infra.call_tool("serving_status", session, "infra-lead", query)["services"][0]["receipt"]
    assert lookup(baseline) is None
    receipt = lookup(candidate)
    assert receipt["attempt_id"] == incident["attempt_id"] and receipt["deployment"]["allocated_gpu_ids"] == [1]
    assert receipt["identity_before_send"] and receipt["identity_after_stream"]
    assert "private content" not in json.dumps(receipt) and "wrong" not in json.dumps(receipt)
    assert not ctl.call("view", {"task_id": "c" * 32})["services"]
    draining = call(ctl, "reconcile")["members"][1]
    assert draining["phase"] == "stopping" and draining["task_id"] == candidate
    job(draining["job_id"])
    assert call(ctl, "reconcile")["members"][1]["phase"] == "released" and stopped == [candidate]
    assert call(ctl, "generate", request_id="after", prompt="normal")["task_id"] == baseline


def test_overload_alerts_age_out_but_original_routing_receipt_survives(serving):
    ctl, deploy, *_ = serving
    tid = deploy(2)
    call(ctl, "create", task_id=tid, policy={"metrics_window_seconds": 60, "requests_per_minute": 1})
    call(ctl, "generate", request_id="served", prompt="expected")
    for index in range(22):
        assert call(ctl, "generate", request_id=f"burst-{index}", prompt="busy")["reason"] == "rate_limit"
    owner = call(ctl, "view")
    alert, = owner["alerts"]
    assert alert["kind"] == "rate_limit" and alert["occurrences"] == 22 and alert["request_id"] == "burst-21"
    assert alert["attempt_id"] is None and ctl.call("view", {"task_id": tid})["services"][0]["alerts"] == []
    assert "served" not in [r["request_id"] for r in owner["recent_requests"]]
    with ctl.infra.store.db() as db:
        db.execute("UPDATE serving_requests SET created=created-120,ended=ended-120,started=started-120")
    assert call(ctl, "view")["alerts"] == []
    assert call(ctl, "view", request_id="served")["receipt"]["deployment"]["allocated_gpu_ids"] == [2]
    assert "deployment" not in call(ctl, "view", request_id="burst-0")["receipt"]
    with ctl.infra.store.db() as db:
        db.execute("UPDATE serving_requests SET evidence='{}' WHERE request_id='served'")
        db.execute("UPDATE serving_members SET snapshot=json_remove(snapshot,'$.gpu_ids')")
    assert "deployment" not in call(ctl, "view", request_id="served")["receipt"]
    assert "allocated_gpu_ids" not in call(ctl, "generate", request_id="legacy", prompt="next")["deployment"]


def test_router_and_stream_measure_fast_responses_on_one_precise_clock(serving, monkeypatch):
    ctl, deploy, *_ = serving
    call(ctl, "create", task_id=deploy(0))
    coarse = SimpleNamespace(time=time.time, monotonic=lambda: 100.0, perf_counter=time.perf_counter, sleep=time.sleep)
    monkeypatch.setattr("pilot_infra.serving_transport.time", coarse)
    monkeypatch.setattr("pilot_infra.serving_requests.time", coarse)
    start = time.perf_counter()
    result = call(ctl, "generate", request_id="clock", prompt="trace")
    duration_ms = (time.perf_counter() - start) * 1000
    assert result["status"] == "succeeded"
    assert 0 < result["ttft_ms"] <= result["router_ttft_ms"] <= duration_ms


@pytest.mark.parametrize("scenario", ["over_limit", "old_sample", "quiet_at_full_traffic"])
def test_first_token_release_gate_uses_observed_router_timings(serving, scenario):
    ctl, deploy, *_ = serving
    base, candidate = deploy(0), deploy(1)
    call(ctl, "create", task_id=base)
    command = {"expected_revision": 1, "request_id": "first-token-release", "candidate_task_id": candidate,
               "steps": [50, 100], "min_samples": 1, "max_ttft_p95_ms": .001 if scenario == "over_limit" else 600000.0}
    call(ctl, "release", **command)
    for rid in route_ids().values():
        result = call(ctl, "generate", request_id=rid, prompt="trace")
        assert result["router_ttft_ms"] >= result["ttft_ms"] > 0
        assert result["content_chunks"] == 1 and result["tpot_estimate_ms"] is None
    if scenario == "old_sample":
        with ctl.infra.store.db() as db:
            db.execute("UPDATE serving_requests SET evidence=json_remove(evidence,'$.router_ttft_ms') WHERE task_id=?", (candidate,))
        status = call(ctl, "reconcile")
        assert status["release"]["state"] == "active" and status["release"]["percent"] == 50
        assert status["metrics"]["router_ttft_samples"] == 1 and status["metrics"]["sample_count"] == 2
        return
    status = call(ctl, "reconcile")
    if scenario == "quiet_at_full_traffic":
        assert status["release"]["state"] == "retained"
        with ctl.infra.store.db() as db:
            db.execute("UPDATE serving_services SET release=json_set(release,'$.retain_until',0)")
        status = call(ctl, "reconcile")
    release = status["release"]
    assert release["state"] == "rolled_back" and release["percent"] == 0
    assert release["reason"] == ("ttft_sample_shortfall" if scenario == "quiet_at_full_traffic" else "ttft_p95_ms")


@pytest.mark.parametrize("expected,decision", [("ok", "retained"), ("incorrect", "rolled_back")])
def test_release_settles_fixed_window_while_new_traffic_continues(serving, stream_handlers, expected, decision):
    ctl, deploy, _, _, _, _, entered, resume, _, _ = serving
    base, canary = deploy(0), deploy(1)
    call(ctl, "create", task_id=base)
    call(ctl, "release", expected_revision=1, request_id="canary", candidate_task_id=canary,
         steps=[50, 100], min_samples=1, min_quality_rate=1.)
    for rid in route_ids().values():
        call(ctl, "generate", request_id=rid, prompt="reference", expected_output="ok")
    call(ctl, "generate", request_id=route_ids("unlabelled")["baseline"], prompt="ordinary user input")
    late_entered, late_resume = threading.Event(), threading.Event()

    def hold_later(wire):
        late_entered.set()
        late_resume.wait(30)

    stream_handlers["later traffic"] = hold_later
    with ThreadPoolExecutor(2) as pool:
        try:
            older = pool.submit(call, ctl, "generate", request_id=route_ids("earlier")["canary"], prompt="wait", expected_output=expected)
            assert entered.wait(10)
            closing = call(ctl, "reconcile")["release"]
            assert closing["percent"] == 50 and not closing["windows"]
            closed_at = closing["window_cutoff"]["closed_at"]
            newer = pool.submit(call, ctl, "generate", request_id=route_ids("later")["baseline"], prompt="later traffic", expected_output="ok")
            assert late_entered.wait(10)
            restarted = ServingControl(ctl.infra)
            assert call(restarted, "reconcile")["release"]["window_cutoff"] == closing["window_cutoff"]
            resume.set()
            assert older.result(10)["status"] == "succeeded"
            release = call(restarted, "reconcile")["release"]
            assert release["state"] == decision and not newer.done() and "window_cutoff" not in release
            window, = release["windows"]
            assert window["until"] == closed_at <= window["evaluated_at"] and window["revision"] == 2
            assert window["baseline"]["sample_count"] == window["canary"]["sample_count"] == 2
            assert window["baseline"]["quality_samples"] == 1 and window["canary"]["quality_samples"] == 2
            assert window["canary"]["quality_rate"] == (1 if decision == "retained" else .5)
        finally:
            resume.set()
            late_resume.set()
        late = newer.result(10)
        assert late["status"] == "succeeded" and late["revision"] == 2 and late["task_id"] == base


@pytest.mark.parametrize("scenario,reason", [
    ("no_reference", "quality_sample_shortfall"), ("no_requests", "request_sample_shortfall"),
    ("within_gates", None), ("inflight_failure", "quality_rate"),
])
def test_retention_closes_the_original_full_traffic_window_before_retiring_the_baseline(serving, monkeypatch, scenario, reason):
    ctl, deploy, _, _, _, _, entered, resume, _, _ = serving
    base, candidate = deploy(0), deploy(1)
    call(ctl, "create", task_id=base)
    call(ctl, "release", expected_revision=1, request_id="full-observation", candidate_task_id=candidate,
         steps=[50, 100], rollback_seconds=2, min_samples=1, min_quality_rate=None if scenario == "no_requests" else 1.)
    for rid in route_ids().values():
        call(ctl, "generate", request_id=rid, prompt="reference", expected_output="ok")
    promoted = call(ctl, "reconcile")["release"]
    until = promoted["since"] + 2
    assert promoted["state"] == "retained" and promoted["retain_until"] == until
    now = until
    clock = SimpleNamespace(time=lambda: now, sleep=time.sleep, monotonic=time.monotonic,
                            perf_counter=time.perf_counter, perf_counter_ns=time.perf_counter_ns)
    monkeypatch.setattr("pilot_infra.serving_control.time", clock)
    monkeypatch.setattr("pilot_infra.serving_requests.time", clock)
    if scenario != "no_requests":
        receipt = call(ctl, "generate", request_id="full-traffic", prompt="test",
                       expected_output=None if scenario == "no_reference" else "ok")
        assert receipt["started"] == until
    with ThreadPoolExecutor(1) as pool:
        pending = None
        try:
            if scenario == "inflight_failure":
                pending = pool.submit(call, ctl, "generate", request_id="inflight", prompt="wait", expected_output="incorrect")
                assert entered.wait(10)
            now = math.nextafter(until, math.inf)
            if pending:
                waiting = call(ServingControl(ctl.infra), "reconcile")
                assert waiting["release"]["state"] == "retained" and waiting["members"][0]["role"] == "reserve"
        finally:
            resume.set()
        if pending:
            assert pending.result(10)["status"] == "succeeded"
    outside = call(ctl, "generate", request_id="outside-window", prompt="later reference", expected_output="ok")
    assert outside["status"] == "succeeded" and outside["started"] == now
    final = call(ServingControl(ctl.infra), "reconcile")
    release = final["release"]
    assert release["state"] == ("rolled_back" if reason else "completed")
    assert release.get("reason") == reason and final["desired_task_ids"] == [base if reason else candidate]
    assert release["windows"][-1]["until"] == until and release["windows"][-1]["percent"] == 100
    assert release["windows"][-1]["candidate"]["sample_count"] == {"no_requests": 0, "inflight_failure": 2}.get(scenario, 1)


def test_candidate_gate_breach_can_roll_back_before_the_first_baseline_request(serving):
    ctl, deploy, *_ = serving
    base, candidate = deploy(0), deploy(1)
    call(ctl, "create", task_id=base)
    call(ctl, "release", expected_revision=1, request_id="early-quality", candidate_task_id=candidate,
         steps=[50, 100], min_samples=1, min_quality_rate=1.)
    call(ctl, "generate", request_id=route_ids()["canary"], prompt="reference", expected_output="incorrect")
    release = call(ctl, "reconcile")["release"]
    assert release["state"] == "rolled_back" and release["reason"] == "quality_rate"
    assert release["windows"][0]["baseline"]["sample_count"] == 0


def test_rollback_tracks_inflight_outcomes_and_first_verified_reply_after_cutover(serving, stream_handlers):
    ctl, deploy, _, _, _, _, candidate_entered, resume, _, _ = serving
    base, candidate = deploy(0), deploy(1)
    call(ctl, "create", task_id=base)
    call(ctl, "release", expected_revision=1, request_id="canary", candidate_task_id=candidate,
         steps=[50, 100], min_samples=1, min_quality_rate=1.)
    call(ctl, "generate", request_id=route_ids()["canary"], prompt="first", expected_output="wrong")
    base_rid, candidate_rid = route_ids("held")["baseline"], route_ids("held")["canary"]
    baseline_entered = threading.Event()

    def hold_baseline(wire):
        baseline_entered.set()
        resume.wait(15)

    stream_handlers["hold baseline"] = hold_baseline
    with ThreadPoolExecutor(2) as pool:
        try:
            baseline = pool.submit(call, ctl, "generate", request_id=base_rid, prompt="hold baseline", expected_output="ok")
            canary = pool.submit(call, ctl, "generate", request_id=candidate_rid, prompt="wait", expected_output="wrong")
            assert baseline_entered.wait(5) and candidate_entered.wait(5)
            rollback = call(ctl, "reconcile")
            report = rollback["rollback_recovery"]
            assert report["revision"] == rollback["revision"] == 3
            assert report["status"] == "awaiting_reply" and "recovery_ms" not in report
            assert report["route_switch_ms"] >= 0 and report["trigger"] == "quality_rate" and report["from_percent"] == 50
            inflight = {r["request_id"]: r for r in report["inflight"]}
            assert set(inflight) == {base_rid, candidate_rid}
            assert all(r["status"] == "running" and r["ended"] is None for r in inflight.values())
        finally:
            resume.set()
        for result in (baseline.result(10), canary.result(10)):
            assert result["attempt_id"] == inflight[result["request_id"]]["attempt_id"]
    restarted = ServingControl(ctl.infra)
    for rid, expected in (("unrated", None), ("mismatch", "wrong")):
        receipt = call(restarted, "generate", request_id=rid, prompt="after cutover", expected_output=expected)
        assert receipt["revision"] == 3 and receipt["task_id"] == base
        assert call(restarted, "view")["rollback_recovery"]["status"] == "awaiting_reply"
    confirmed = call(restarted, "generate", request_id="confirmed", prompt="after cutover", expected_output="ok")
    report = call(restarted, "view")["rollback_recovery"]
    assert report["status"] == "observed" and report["first_baseline_reply"] == {
        **{k: confirmed[k] for k in ("request_id", "attempt_id", "task_id", "ended")}, "quality_passed": True}
    assert report["recovery_ms"] == (confirmed["ended"] - report["detected_at"]) * 1000
    assert {r["request_id"]: (r["status"], r["quality_passed"]) for r in report["inflight"]} == {
        base_rid: ("succeeded", True), candidate_rid: ("succeeded", False)}
    assert "rollback_recovery" not in ctl.call("view", {"task_id": base})["services"][0]
    call(restarted, "retire", expected_revision=3, request_id="retire")
    assert call(ServingControl(ctl.infra), "view")["rollback_recovery"] == report


@pytest.mark.parametrize("archive", ["recorded", "old_pending"])
def test_rollback_wait_time_survives_restart_and_preserves_missing_detection_time(serving, monkeypatch, archive):
    ctl, deploy, _, _, _, _, _, _, generations, _ = serving
    base, candidate = deploy(0), deploy(1)
    call(ctl, "create", task_id=base)
    call(ctl, "release", expected_revision=1, request_id="quality", candidate_task_id=candidate,
         steps=[50, 100], min_samples=1, min_quality_rate=1.)
    call(ctl, "generate", request_id=route_ids()["canary"], prompt="test", expected_output="wrong")
    detected = time.time() - 10
    now = detected
    monkeypatch.setattr("pilot_infra.serving_control.time", SimpleNamespace(time=lambda: now))
    generations[base] = "replacement"
    pending = call(ctl, "reconcile")
    assert pending["release"]["rollback_detected_at"] == detected and pending["release"]["rollback_pending"] == "quality_rate"
    assert "rollback_recovery" not in pending
    if archive == "old_pending":
        with ctl.infra.store.db() as db:
            db.execute("UPDATE serving_services SET release=json_remove(release,'$.rollback_detected_at','$.rollback_from_percent')")
    restarted = ServingControl(ctl.infra)
    now = detected + 4
    assert call(restarted, "reconcile")["revision"] == pending["revision"]
    del generations[base]
    report = call(restarted, "reconcile")["rollback_recovery"]
    assert report["routed_at"] == now
    assert report["from_percent"] == (50 if archive == "recorded" else None)
    assert report["route_switch_ms"] == (4000 if archive == "recorded" else None)
    confirmed = call(restarted, "generate", request_id="recovered", prompt="test", expected_output="ok")
    report = call(restarted, "view")["rollback_recovery"]
    assert report["status"] == "observed" and report["first_baseline_reply"]["attempt_id"] == confirmed["attempt_id"]
    assert report["recovery_ms"] == ((confirmed["ended"] - detected) * 1000 if archive == "recorded" else None)


def test_manual_rollback_uses_only_the_same_routing_revision_and_original_launch(serving):
    ctl, deploy, *_ = serving
    base, candidate = deploy(0), deploy(1)
    call(ctl, "create", task_id=base)
    call(ctl, "release", expected_revision=1, request_id="release", candidate_task_id=candidate, steps=[50, 100])
    change = {"expected_revision": 2, "request_id": "restore"}
    report = call(ctl, "rollback", **change)["rollback_recovery"]
    assert report["trigger"] == "owner_rollback" and not report["inflight"] and not report["reference_required"]
    assert call(ctl, "rollback", **change)["rollback_recovery"] == report
    reply = call(ctl, "generate", request_id="unrated", prompt="original")
    observed = call(ctl, "view")["rollback_recovery"]
    assert observed["status"] == "observed" and observed["first_baseline_reply"]["attempt_id"] == reply["attempt_id"]
    assert observed["first_baseline_reply"]["quality_passed"] is None
    with ctl.infra.store.db() as db:
        db.execute("UPDATE serving_requests SET evidence=json_set(evidence,'$.deployment.launch_id','another') WHERE request_id='unrated'")
    assert call(ctl, "view")["rollback_recovery"]["status"] == "awaiting_reply"
    call(ctl, "scale", expected_revision=3, request_id="next", task_ids=[base])
    call(ctl, "generate", request_id="after-scale", prompt="new version", expected_output="ok")
    closed = call(ctl, "view")["rollback_recovery"]
    assert closed["status"] == "closed_without_reply" and "recovery_ms" not in closed
    with ctl.infra.store.db() as db:
        db.execute("UPDATE serving_changes SET detail=json_remove(detail,'$.recovery') WHERE action='rollback'")
    assert call(ServingControl(ctl.infra), "view")["rollback_recovery"] == {"revision": 3, "status": "unrecorded"}


def test_queued_cancel_capacity_partial_output_and_generation_recovery(serving):
    ctl, deploy, _, _, arrivals, _, first, resume, generations, _ = serving
    tid = deploy(0)
    call(ctl, "create", task_id=tid, policy={"max_concurrency": 1, "per_replica": 1, "max_queue": 1})

    def generate(rid, prompt):
        return call(ctl, "generate", request_id=rid, prompt=prompt, timeout_seconds=8.0)

    with ThreadPoolExecutor(2) as pool:
        active = pool.submit(generate, "one", "wait")
        assert first.wait(5)
        queued = pool.submit(generate, "two", "wait")
        for _ in range(70):
            if call(ctl, "view")["metrics"]["counts"].get("queued") == 1:
                break
            time.sleep(.03)
        assert generate("three", "wait")["reason"] == "queue_full"
        assert generate("one", "wait")["status"] == "running"
        assert call(ctl, "cancel", request_id="two")["status"] == "cancelled"
        assert queued.result(3)["status"] == "cancelled"
        call(ctl, "cancel", request_id="one")
        cancelled = active.result(4)
        assert cancelled["status"] == "cancelled" and cancelled["output_chars"] == 2
        resume.set()
    interrupted = generate("broken", "interrupt")
    assert interrupted["status"] == "failed" and interrupted["output_chars"] == 2
    assert generate("later", "hello")["reason"] == "no_healthy_replica" and len(arrivals) == 2
    assert generate("broken", "interrupt")["attempt_id"] == interrupted["attempt_id"]
    generations[tid] = "replacement"
    assert call(ctl, "reconcile")["members"][0]["phase"] == "unhealthy"


def test_cold_replica_reconciliation_and_failure_cleanup(serving):
    ctl, deploy, job, _, _, stopped, _, _, _, failing = serving
    baseline, extra, bad = deploy(0), deploy(1, cold=True), deploy(2, cold=True)
    call(ctl, "create", task_id=baseline)
    change = {"request_id": "with-cold", "expected_revision": 1, "task_ids": [baseline, extra, bad]}
    call(ctl, "scale", **change)
    failing.add(bad)
    for phase in ("launching", "testing"):
        view = call(ctl, "reconcile")
        if phase == "testing":
            view = call(ctl, "reconcile")
        pending = [m for m in view["members"] if m["phase"] == phase]
        assert len(pending) == 2
        same = call(ServingControl(ctl.infra), "reconcile")
        assert [m["job_id"] for m in same["members"] if m["phase"] == phase] == [m["job_id"] for m in pending]
        for m in pending:
            job(m["job_id"])
    view = call(ctl, "reconcile")
    assert [m["phase"] for m in view["members"]] == ["ready", "ready", "cleanup"]
    job(call(ctl, "reconcile")["members"][2]["job_id"])
    view = call(ctl, "reconcile")
    assert view["members"][2]["phase"] == "released" and stopped == [bad]
    assert {call(ctl, "generate", request_id=f"probe-{i}", prompt="test")["task_id"] for i in range(2)} == {baseline, extra}
    with ctl.infra.store.db() as db:
        assert not db.execute("SELECT 1 FROM locks WHERE task_id=?", (bad,)).fetchone()


def test_promotion_retains_baseline_and_original_stop_refuses_new_generation(serving):
    ctl, deploy, job, outputs, _, stopped, _, _, generations, _ = serving
    base, canary = deploy(0), deploy(1)
    call(ctl, "create", task_id=base)
    assert not ctl.maintenance_candidates()
    call(ctl, "release", expected_revision=1, request_id="stage", candidate_task_id=canary, steps=[50, 100],
         min_samples=1, min_quality_rate=1.0)
    ids = route_ids()
    call(ctl, "generate", request_id=ids["canary"], prompt="inference", expected_output="ok")
    assert call(ctl, "reconcile")["release"]["percent"] == 50
    call(ctl, "generate", request_id=ids["baseline"], prompt="inference", expected_output="ok")
    promoted = call(ctl, "reconcile")
    assert promoted["desired_task_ids"] == [canary] and promoted["release"]["state"] == "retained"
    assert promoted["members"][0]["role"] == "reserve" and ctl.maintenance_candidates() == ["chat"]
    outputs[canary] = "regression"
    assert call(ctl, "generate", request_id="after-promotion", prompt="x", expected_output="ok")["task_id"] == canary
    reverted = call(ctl, "reconcile")
    assert reverted["release"]["reason"] == "quality_rate" and reverted["desired_task_ids"] == [base]
    stop = call(ctl, "reconcile")["members"][1]["job_id"]
    generations[canary] = "new external generation"
    job(stop)
    assert not stopped and call(ctl, "reconcile")["members"][1]["phase"] == "uncertain"


def test_queue_pressure_starts_only_reviewed_standby_and_idle_releases_it(serving):
    ctl, deploy, job, _, _, stopped, entered, release, _, _ = serving
    base, standby = deploy(0), deploy(1, cold=True)
    call(ctl, "create", task_id=base, policy={"per_replica": 1, "max_concurrency": 2, "max_queue": 0,
                                             "queue_threshold": 1, "idle_seconds": 1, "cooldown_seconds": 3})
    call(ctl, "scale", expected_revision=1, request_id="pool", task_ids=[base], standby_task_ids=[standby])
    with ctl.infra.store.db() as db:
        db.execute("UPDATE serving_services SET last_scale=last_scale-3")
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(call, ctl, "generate", request_id="hold", prompt="wait")
        assert entered.wait(5)
        assert call(ctl, "generate", request_id="overflow", prompt="burst")["reason"] == "queue_full"
        expanded = call(ctl, "reconcile")
        assert expanded["desired_replicas"] == 2 and expanded["history"][0]["action"] == "elastic_expand"
        release.set()
        assert pending.result(4)["status"] == "succeeded"
    for phase in ("launching", "testing"):
        member = call(ctl, "reconcile")["members"][1]
        if phase == "testing":
            member = call(ctl, "reconcile")["members"][1]
        assert member["phase"] == phase
        job(member["job_id"])
    assert call(ctl, "reconcile")["ready_replicas"] == 2
    time.sleep(3.1)
    assert call(ctl, "reconcile")["history"][0]["action"] == "elastic_drain"
    job(call(ctl, "reconcile")["members"][1]["job_id"])
    retired = call(ctl, "reconcile")["members"][1]
    assert retired["phase"] == "cold" and retired["role"] == "standby" and retired["gpu_seconds"] > 0
    assert stopped == [standby]
    with ctl.infra.store.db() as db:
        assert not db.execute("SELECT 1 FROM locks WHERE task_id=?", (standby,)).fetchone()


def test_orphan_request_is_never_replayed_and_requires_explicit_drain(serving):
    ctl, deploy, job, _, arrivals, stopped, _, _, _, _ = serving
    original, alternate = deploy(0), deploy(1)
    call(ctl, "create", task_id=original)
    assert call(ctl, "generate", request_id="orphan", prompt="test")["status"] == "succeeded"
    with ctl.infra.store.db() as db:
        db.execute("UPDATE serving_requests SET status='running',ended=NULL,process_start='former process generation'")
    recovered = call(ServingControl(ctl.infra), "generate", request_id="orphan", prompt="test")
    assert recovered["status"] == "unknown" and len(arrivals) == 1
    call(ctl, "scale", expected_revision=1, request_id="recover", task_ids=[alternate])
    call(ctl, "reconcile")
    stop = call(ctl, "reconcile")["members"][0]["job_id"]
    job(stop)
    assert call(ctl, "reconcile")["members"][0]["phase"] == "released" and stopped == [original]


def test_retire_last_replica_drains_inflight_and_archives_receipt(serving):
    ctl, deploy, job, _, _, stopped, entered, release, _, _ = serving
    task = deploy(0)
    call(ctl, "create", task_id=task, policy={"max_concurrency": 1})
    args = {"request_id": "retire-original", "expected_revision": 1}
    with ThreadPoolExecutor(2) as pool:
        first = pool.submit(call, ctl, "generate", request_id="inflight", prompt="wait")
        assert entered.wait(5)
        queued = pool.submit(call, ctl, "generate", request_id="waiting", prompt="wait")
        for _ in range(50):
            if call(ctl, "view")["metrics"]["counts"].get("queued"):
                break
            time.sleep(.03)
        assert call(ctl, "retire", **args)["lifecycle"] == "retiring"
        assert queued.result(2)["reason"] == "service_retiring"
        assert call(ctl, "generate", request_id="late", prompt="x")["reason"] == "service_retiring"
        assert call(ctl, "reconcile")["members"][0]["job_id"] is None and not stopped
        release.set()
        assert first.result(3)["status"] == "succeeded"
    stop = call(ctl, "reconcile")["members"][0]["job_id"]
    job(stop)
    retired = call(ServingControl(ctl.infra), "reconcile")
    assert retired["lifecycle"] == "retired" and retired["history"][0]["detail"]["cleanup_confirmed"]
    ledger = retired["members"][0]["task_allocation"]
    assert ledger["status"] == "settled" and ledger["intervals"] == 1
    assert ledger["online_requests"]["assigned"] == ledger["online_requests"]["succeeded"] == 1
    assert ledger["online_requests"]["gpu_seconds_per_success"] == ledger["gpu_seconds"] > 0
    assert ctl.scope("retire", {"service_id": "chat", **args}) == [task]
    assert call(ctl, "retire", **args)["lifecycle"] == "retired" and not ctl.maintenance_candidates()


def test_active_stream_stops_when_registered_machine_permission_changes(serving):
    ctl, deploy, _, _, arrivals, _, entered, release, _, _ = serving
    tid = deploy(0)
    call(ctl, "create", task_id=tid)
    registry = ctl.infra.resources.registry
    server = registry.get(ctl.infra.store.get(tid)["plan"]["machine_id"])
    with ThreadPoolExecutor(1) as pool:
        active = pool.submit(call, ctl, "generate", request_id="access", prompt="wait", timeout_seconds=8.0)
        assert entered.wait(5)
        registry.policy({"server_id":server["id"], "expected_revision":server["revision"],
                         "policy":{**server["policy"], "mode":"observe"}})
        interrupted = active.result(5)
        assert interrupted["status"] == "failed" and interrupted["reason"] == "authorization_changed"
        assert interrupted["output_chars"] == 2
        release.set()
    assert call(ctl, "generate", request_id="fresh", prompt="x")["reason"] == "no_healthy_replica"
    assert len(arrivals) == 1
