"""Durable node control, partial submissions, expiry and the real Host wire contract."""

import base64
import copy
import hashlib
import json
import os
import stat
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from pilot_infra.pd_site_control import PDSiteControl
from pilot_infra.pd_site_lane import PACKET_BYTES, binding, packet, unpack
from pilot_infra.pd_site_protocol import ADMISSION, CONTROL, PROTOCOL
from tests.test_pd_site_adapter import site as site


class Backend:
    """The test backend records effects separately from the control journal."""

    def __init__(self):
        self.launched = set()
        self.fenced = set()
        self.calls = []
        self.allow = True

    def admit(self, scope, recipe):
        self.calls.append("admit")
        return dict.fromkeys(ADMISSION, self.allow)

    def launch(self, scope, recipe, baseline, lease):
        self.calls.append("launch")
        assert scope["run_id"] not in self.fenced | self.launched
        self.launched.add(scope["run_id"])
        return True

    def fence(self, scope):
        self.calls.append("fence")
        self.fenced.add(scope["run_id"])
        return True

    def settle(self, scope):
        self.calls.append("settle")
        assert scope["run_id"] in self.fenced
        return scope["run_id"] in self.launched


@pytest.fixture
def control(tmp_path):
    root = tmp_path / "control"
    root.mkdir(mode=0o700)
    backend = Backend()
    clock = [time.time()]
    ctl = PDSiteControl(root, backend, initialize=True, clock=lambda: clock[0])
    scope = {"server_id": "fixture", "role": "decode", "model_digest": "e" * 64,
             "plan_digest": "d" * 64, "review_digest": "b" * 64, "node_identity": "c" * 64,
             "executor_epoch": "f" * 32, "image_digest": "sha256:" + "f" * 64, "task_id": "a" * 32}
    node = {"server_id": "fixture", "role": "decode", "gpu_ids": [1]}
    recipe = {"node": node, "peers": [], "model_path": "/fixture/model", "served_model_name": "fixture",
              "duration_seconds": 1800, "transport": "rdma", "pd_parallel": None, "pd_runtime": None,
              "material": {"commands": {"decode": ["model", "--fixture"]}, "environment": {}}}
    def request(action):
        bound = copy.deepcopy(scope)
        if action not in {"admit", "lane_probe"}:
            bound["run_id"] = "1" * 32
        body = copy.deepcopy(recipe) if action in ("admit", "launch") else {}
        if action == "launch":
            body.update(baseline_sha256="2" * 64, lease_deadline=clock[0] + 1500)
        return {"action": action, "protocol": PROTOCOL, "nonce": "9" * 32, "scope": bound,
                "body": body, "expires_at": clock[0] + 30}
    return ctl, backend, clock, request


def lane_request(request, clock):
    action = request("lane_probe")
    challenge = "8" * 32
    original = packet("offer", binding(action["scope"], challenge), b"a" * 16, b"")
    action["body"] = {"step": "reply", "challenge": challenge, "deadline": int(clock[0]) + 10,
                      "packet": base64.b64encode(original).decode("ascii")}
    return action


def test_gateway_operations_require_the_original_admission_and_persist_the_launched_holder(control, monkeypatch):
    from pilot_infra.pd_attention_dp_sources import (
        attention_dp_candidate_sources,
        attention_dp_sources,
    )

    service, backend, _, request = control
    holder = {"profile_sha256": "a"*64, "holder_id": "b"*64, "holder_runtime_sha256": "c"*64, "netns": [1, 550]}
    fields = {"pd_dp_protocol": "attention_dp2_gateway_v1", "transport": "ssh_tcp", "dp_gateway_profile_sha256": holder["profile_sha256"],
              "upstream_sources": attention_dp_sources("decode"), "dp_capture_sources": attention_dp_candidate_sources("decode", gateway=True)}
    admit, launch = request("admit"), request("launch")
    for req in (admit, launch):
        req["body"].update(fields)
    with pytest.raises(ValueError, match="Incomplete local site admission"):
        service.handle(admit)
    monkeypatch.setattr(backend, "admit", lambda *_: {**dict.fromkeys(ADMISSION, True), "dp_gateway_profile_sha256": holder["profile_sha256"]})
    assert service.handle(admit)["dp_gateway_profile_sha256"] == holder["profile_sha256"]
    monkeypatch.setattr(backend, "launch", lambda *_: holder)
    actions = []
    monkeypatch.setattr(backend, "gateway_operation", lambda op, scope, body: actions.append(op) or {"op": op}, raising=False)
    kinds = ("dp_gateway_prepare", "dp_gateway_exchange", "dp_gateway_close")
    for kind in kinds:
        with pytest.raises(ValueError, match="original submitted"):
            service.handle(request(kind))
    first = service.handle(launch)
    assert first["dp_gateway_holder"] == holder
    assert PDSiteControl(service.root, backend).handle(launch) == first
    for kind in kinds:
        assert service.handle(request(kind)) == {"op": kind}
    foreign = request(kinds[0])
    foreign["scope"]["run_id"] = "f"*32
    with pytest.raises(ValueError):
        service.handle(foreign)
    service.handle(request("fence"))
    for kind in kinds:
        with pytest.raises(ValueError, match="original submitted"):
            service.handle(request(kind))
    assert actions == list(kinds)


def lane_receipt(scope, body, until):
    bound = binding(scope, body["challenge"])
    request_hash = hashlib.sha256(unpack(body["packet"])).digest()
    response = packet("reply", bound, b"b" * 16, request_hash)
    return {"step": "reply", "carrier_id": "f" * 64, "port": 31002, "binding": bound, "netns": [4, 6],
            "bytes": PACKET_BYTES, "sent": hashlib.sha256(response).hexdigest(), "received": request_hash.hex(),
            "packet": base64.b64encode(response).decode("ascii")}


@pytest.mark.parametrize("change", ["missing", "new_approval", "run_scope", "wrong_node", "early_fence",
                                     "submitted", "settled", "launch_intent", "expired", "long", "wrong_step",
                                     "extra_field", "bad_frame", "short_challenge"])
def test_probe_rejects_wrong_admission_scope_phase_or_deadline_before_dispatch(control, monkeypatch, change):
    ctl, backend, clock, request = control
    action = lane_request(request, clock)
    if change != "missing":
        ctl.handle(request("admit"))
    if change == "new_approval":
        new = request("admit")
        new["scope"]["review_digest"] = "3" * 64
        ctl.handle(new)
    elif change == "run_scope":
        action["scope"]["run_id"] = "1" * 32
    elif change == "wrong_node":
        action["scope"]["server_id"] = "other"
    elif change in {"submitted", "launch_intent"}:
        if change == "launch_intent":
            monkeypatch.setattr(backend, "launch", lambda *_: False)
            with pytest.raises(ValueError, match="submission"):
                ctl.handle(request("launch"))
        else:
            ctl.handle(request("launch"))
    elif change in {"early_fence", "settled"}:
        ctl.handle(request("fence"))
        if change == "settled":
            ctl.handle(request("settle"))
    elif change == "expired":
        action["body"]["deadline"] = int(clock[0])
    elif change == "long":
        action["body"]["deadline"] = int(clock[0]) + 100
    elif change == "wrong_step":
        action["body"]["step"] = "confirm"
    elif change == "extra_field":
        action["body"]["port"] = 4411
    elif change == "bad_frame":
        action["body"]["packet"] = "not-a-frame"
    elif change == "short_challenge":
        action["body"]["challenge"] = "abcd"
    # Backend deliberately has no probe_lane; reaching it would fail the test.
    with pytest.raises((ValueError, TimeoutError)):
        PDSiteControl(ctl.root, backend, clock=ctl.clock).handle(action)


@pytest.mark.parametrize("fault", ["none", "rpc_late", "wall_rollback", "wrong_binding", "extra_receipt"])
def test_control_caps_probe_rpc_to_challenge_and_checks_receipt(control, monkeypatch, fault):
    ctl, backend, clock, request = control
    ticks = [600.0]
    ctl = PDSiteControl(ctl.root, backend, clock=ctl.clock, monotonic=lambda: ticks[0])
    ctl.handle(request("admit"))
    action = lane_request(request, clock)
    calls = []
    def reply(scope, body, until):
        calls.append(scope)
        assert "run_id" not in scope and until == body["deadline"]
        result = lane_receipt(scope, body, until)
        if fault == "rpc_late":
            clock[0] = until
        elif fault == "wall_rollback":
            clock[0] -= 15
            ticks[0] += 15
        elif fault == "wrong_binding":
            result["binding"] = "0" * 64
        elif fault == "extra_receipt":
            result["debug"] = "must stay local"
        return result
    monkeypatch.setattr(backend, "probe_lane", reply, raising=False)
    if fault == "none":
        assert ctl.handle(action)["received"] == hashlib.sha256(unpack(action["body"]["packet"])).hexdigest()
    else:
        with pytest.raises((ValueError, TimeoutError)):
            ctl.handle(action)
    assert calls == [action["scope"]]


def test_active_probe_serializes_task_start_and_fence(control, monkeypatch):
    ctl, backend, clock, request = control
    ctl.handle(request("admit"))
    entered, release = threading.Event(), threading.Event()
    def probe(scope, body, until):
        entered.set()
        assert release.wait(5)
        return lane_receipt(scope, body, until)
    monkeypatch.setattr(backend, "probe_lane", probe, raising=False)
    other = PDSiteControl(ctl.root, backend, clock=ctl.clock)
    with ThreadPoolExecutor(max_workers=1) as pool:
        started = pool.submit(ctl.handle, lane_request(request, clock))
        try:
            assert entered.wait(3)
            for op in ("launch", "fence"):
                pending = request(op)
                pending["expires_at"] = clock[0] + 0.1
                with pytest.raises(TimeoutError):
                    other.handle(pending)
            assert not backend.fenced and not backend.launched
        finally:
            release.set()
        assert started.result(timeout=3)["step"] == "reply"
    assert other.handle(request("launch"))["submitted"]


def test_real_host_dispatches_to_two_durable_control_journals(tmp_path, site):
    adapter, task, transport, _ = site
    operators = {}
    for node in task["plan"]["nodes"]:
        root = tmp_path / node["server_id"]
        root.mkdir(mode=0o700)
        operators[node["server_id"]] = PDSiteControl(root, Backend(), initialize=True)
    site_exchange = transport.observe_files
    def exchange(server, command, arguments, timeout):
        request = arguments["request"]
        if request["action"] not in CONTROL:
            return site_exchange(server, command, arguments, timeout)
        response = {key: request[key] for key in ("action", "nonce", "scope", "protocol")}
        response["result"] = operators[server["id"]].handle(request)
        return response
    transport.observe_files = exchange
    adapter.preflight(task, {"ready_for_review": True, "nodes": task["review"]["scope"]["nodes"]})
    task["site_baselines"] = adapter.capture_baselines(task)
    for node in task["plan"]["nodes"]:
        adapter.launch(task, node)
        adapter.launch(task, node)
        ctl = operators[node["server_id"]]
        operators[node["server_id"]] = PDSiteControl(ctl.root, ctl.backend)
        assert ctl.backend.calls.count("launch") == 1
    task["site_readiness"] = adapter.wait_ready(task, lambda: True)
    for node in task["plan"]["nodes"]:
        receipt = adapter.fence_and_stop(task, node)
        assert receipt["submitted"] is True and receipt["restored"] is True
        history = operators[node["server_id"]].record(task["run_id"])
        assert [event["kind"] for event in history["events"]] == ["launch_intent", "submitted", "fence_intent", "fenced", "settled"]


@pytest.mark.parametrize("change", ["unadmitted", "material", "node", "scope", "unbounded_lease", "expired_rpc", "bad_baseline", "private_op"])
def test_unreviewed_or_mismatched_request_cannot_launch(control, change):
    ctl, backend, clock, request = control
    if change != "unadmitted":
        ctl.handle(request("admit"))
    action = request("launch")
    if change == "material":
        action["body"]["material"]["commands"]["decode"] = ["another", "program"]
    elif change == "node":
        action["body"]["node"]["gpu_ids"] = [7]
    elif change == "scope":
        action["scope"]["image_digest"] = "sha256:" + "1" * 64
    elif change == "unbounded_lease":
        action["body"]["lease_deadline"] = clock[0] + 3600
    elif change == "expired_rpc":
        action["expires_at"] = clock[0]
    elif change == "bad_baseline":
        action["body"]["baseline_sha256"] = "invalid"
    elif change == "private_op":
        action["action"] = "sweep_expired"
    with pytest.raises((ValueError, TimeoutError)):
        ctl.handle(action)
    assert "launch" not in backend.calls
    with pytest.raises(ValueError, match="Unknown"):
        ctl.record(action["scope"]["run_id"])


def test_live_admission_revocation_and_superseded_review(control):
    ctl, backend, _, request = control
    assert all(ctl.handle(request("admit")).values())
    backend.allow = False
    with pytest.raises(ValueError, match="admission"):
        ctl.handle(request("launch"))
    backend.allow = True
    changed = request("admit")
    changed["body"]["model_path"] = "/another-version"
    with pytest.raises(ValueError, match="frozen"):
        ctl.handle(changed)
    changed["scope"]["review_digest"] = "1" * 64
    ctl.handle(changed)
    with pytest.raises(ValueError, match="admission"):
        ctl.handle(request("launch"))
    assert "launch" not in backend.calls


def test_early_fence_blocks_delayed_launch_without_claiming_it_was_submitted(control):
    ctl, backend, _, request = control
    ctl.handle(request("admit"))
    with pytest.raises(ValueError, match="fence"):
        ctl.handle(request("settle"))
    ctl.handle(request("fence"))
    reopened = PDSiteControl(ctl.root, backend, clock=ctl.clock)
    with pytest.raises(ValueError):
        reopened.handle(request("launch"))
    receipt = reopened.handle(request("settle"))
    assert receipt == {"fenced": True, "restored": True, "submitted": False, "baseline_sha256": None}
    receipts = reopened.handle(request("settle")), reopened.handle(request("fence"))
    assert receipts == (receipt, {"fenced": True}) and backend.calls == ["admit", "fence", "settle"]
    alternate = request("launch")
    alternate["scope"]["run_id"] = "6" * 32
    with pytest.raises(ValueError, match="another run"):
        reopened.handle(alternate)
    with pytest.raises(ValueError, match="consumed"):
        reopened.handle(request("admit"))


@pytest.mark.parametrize("failure", ["lost_launch", "contradiction", "early_fence", "lost_fence", "lost_settle"])
def test_unconfirmed_or_inconsistent_backend_keeps_original_for_recovery(control, monkeypatch, failure):
    ctl, backend, _, request = control
    ctl.handle(request("admit"))
    run_id = request("fence")["scope"]["run_id"]
    if failure == "lost_launch":
        def launch_then_disconnect(*args):
            backend.launched.add(run_id)
            raise TimeoutError("connection lost")
        monkeypatch.setattr(backend, "launch", launch_then_disconnect)
        with pytest.raises(TimeoutError):
            ctl.handle(request("launch"))
        assert ctl.record(run_id)["phase"] == "intent"
        with pytest.raises(ValueError, match="outstanding"):
            ctl.handle(request("launch"))
    elif failure != "early_fence":
        ctl.handle(request("launch"))
    if failure == "lost_fence":
        with monkeypatch.context() as m:
            m.setattr(backend, "fence", lambda *_: False)
            with pytest.raises(ValueError, match="unconfirmed"):
                ctl.handle(request("fence"))
            assert ctl.record(run_id)["phase"] == "fencing"
            with pytest.raises(ValueError):
                ctl.handle(request("launch"))
    ctl.handle(request("fence"))
    if failure in ("contradiction", "early_fence", "lost_settle"):
        with monkeypatch.context() as m:
            m.setattr(backend, "settle", lambda *_: {"contradiction": False, "early_fence": True, "lost_settle": None}[failure])
            with pytest.raises(ValueError, match="contradicts"):
                ctl.handle(request("settle"))
            assert ctl.record(run_id)["phase"] == "fenced"
    result = PDSiteControl(ctl.root, backend, clock=ctl.clock).handle(request("settle"))
    assert result["submitted"] is (failure != "early_fence")
    assert backend.calls.count("launch") <= 1


def test_busy_launch_blocks_same_task_fence_until_commit_and_does_not_block_other_task(control, monkeypatch):
    ctl, backend, _, request = control
    ctl.handle(request("admit"))
    other = request("admit")
    other["scope"]["task_id"] = "5" * 32
    ctl.handle(other)
    entered, release = threading.Event(), threading.Event()
    launch = backend.launch
    def pause(*args):
        entered.set()
        assert release.wait(5)
        return launch(*args)
    monkeypatch.setattr(backend, "launch", pause)
    other_process = PDSiteControl(ctl.root, backend, clock=ctl.clock)
    with ThreadPoolExecutor(max_workers=2) as pool:
        started = pool.submit(ctl.handle, request("launch"))
        try:
            assert entered.wait(3)
            fenced = pool.submit(other_process.handle, request("fence"))
            other = request("fence")
            other["scope"].update(task_id="5"*32, run_id="8"*32)
            assert ctl.handle(other) == {"fenced": True}
            assert not fenced.done()
        finally:
            release.set()
        assert started.result(timeout=3)["submitted"]
        assert fenced.result(timeout=3)["fenced"]
    assert ctl.handle(request("settle"))["submitted"]


def test_process_death_after_external_submission_is_never_replayed(control):
    ctl, backend, clock, request = control
    ctl.handle(request("admit"))
    payload = request("launch")
    marker = ctl.root / "external-submission"
    child = """
import json,os,sys
from pathlib import Path
from pilot_infra.pd_site_control import PDSiteControl
from pilot_infra.pd_site_protocol import ADMISSION
root = Path(sys.argv[1])
class Backend:
    def admit(self, scope, recipe):
        return dict.fromkeys(ADMISSION,True)
    def launch(self, scope, recipe, baseline, lease):
        with (root/'external-submission').open('x') as f:
            f.write(scope['run_id'])
            f.flush()
            os.fsync(f.fileno())
        os._exit(23)
PDSiteControl(root,Backend(),clock=lambda:float(sys.argv[2])).handle(json.load(sys.stdin))
"""
    proc = subprocess.run([sys.executable, "-B", "-c", child, str(ctl.root), str(clock[0])],
                          input=json.dumps(payload), text=True, timeout=15, capture_output=True,
                          env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")})
    assert proc.returncode == 23, proc.stderr
    run_id = marker.read_text()
    backend.launched.add(run_id)
    recovered = PDSiteControl(ctl.root, backend, clock=ctl.clock)
    assert recovered.record(run_id)["phase"] == "intent"
    with pytest.raises(ValueError, match="outstanding"):
        recovered.handle(payload)
    recovered.handle(request("fence"))
    assert recovered.handle(request("settle"))["submitted"] is True
    assert "launch" not in backend.calls


def test_site_sweeps_expired_lease_without_host_and_retries_uncertain_cleanup(control, monkeypatch):
    ctl, backend, clock, request = control
    ctl.handle(request("admit"))
    launched = request("launch")
    ctl.handle(launched)
    assert ctl.sweep_expired() == {"checked": 0, "settled": 0, "pending": 0}
    clock[0] = launched["body"]["lease_deadline"]
    recovered = PDSiteControl(ctl.root, backend, clock=ctl.clock)
    with monkeypatch.context() as m:
        m.setattr(backend, "settle", lambda *_: False)
        assert recovered.sweep_expired() == {"checked": 1, "settled": 0, "pending": 1}
    assert recovered.sweep_expired() == {"checked": 1, "settled": 1, "pending": 0}
    assert not recovered.sweep_expired()["checked"]
    assert recovered.record(launched["scope"]["run_id"])["submitted"] is True
    assert backend.calls.count("launch") == 1


@pytest.mark.parametrize("expired", ["kernel_clock", "reboot"])
def test_clock_or_boot_change_cannot_extend_a_lease_after_reopening(control, expired):
    ctl, backend, wall, request = control
    tick = [800.0]
    first = PDSiteControl(ctl.root, backend, clock=ctl.clock, monotonic=lambda: tick[0], boot_id=lambda: "first")
    first.handle(request("admit"))
    original = request("launch")
    first.handle(original)
    wall[0] -= 30
    if expired == "kernel_clock":
        tick[0] += 1501
        boot = "first"
    else:
        tick[0] = 0.0
        boot = "second"
    recovered = PDSiteControl(ctl.root, backend, clock=ctl.clock, monotonic=lambda: tick[0], boot_id=lambda: boot)
    with pytest.raises(ValueError, match="outstanding"):
        recovered.handle(original)
    assert recovered.sweep_expired() == {"checked": 1, "settled": 1, "pending": 0}
    assert backend.calls.count("launch") == 1


def test_late_backend_acknowledgement_is_durable_but_not_reported_as_current(control, monkeypatch):
    ctl, backend, wall, request = control
    launch = backend.launch
    def late_reply(*args):
        result = launch(*args)
        wall[0] += 35
        return result
    monkeypatch.setattr(backend, "launch", late_reply)
    ctl.handle(request("admit"))
    original = request("launch")
    with pytest.raises(TimeoutError):
        ctl.handle(original)
    assert ctl.record(original["scope"]["run_id"])["acknowledged"] is True
    ctl.handle(request("fence"))
    assert ctl.handle(request("settle"))["submitted"]


def test_journal_cannot_reinitialize_a_missing_or_substituted_database(control, tmp_path):
    ctl, backend, _, request = control
    ctl.handle(request("admit"))
    ctl.handle(request("launch"))
    original = ctl.database.rename(ctl.root / "original.db")
    with pytest.raises(FileNotFoundError):
        PDSiteControl(ctl.root, backend, initialize=True)
    assert not ctl.database.exists()
    other = tmp_path / "replacement"
    other.mkdir(mode=0o700)
    PDSiteControl(other, backend, initialize=True).database.rename(ctl.database)
    with pytest.raises(ValueError, match="journal changed"):
        PDSiteControl(ctl.root, backend)
    ctl.database.unlink()
    original.rename(ctl.database)
    assert ctl.handle(request("launch"))["submitted"] and backend.calls.count("launch") == 1


@pytest.mark.skipif(os.name != "posix", reason="Linux control journal ownership and mode")
def test_site_control_rejects_group_access_and_replaced_lock(control):
    ctl, _, _, request = control
    ctl.handle(request("admit"))
    lock = next(ctl.root.glob("task-*.lock"))
    private = stat.S_IMODE(lock.stat().st_mode)
    lock.chmod(private | 0o020)
    with pytest.raises(ValueError, match="private"):
        ctl.handle(request("launch"))
    lock.unlink()
    lock.symlink_to(ctl.database)
    with pytest.raises((OSError, ValueError)):
        ctl.handle(request("launch"))
