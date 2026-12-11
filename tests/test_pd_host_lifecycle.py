"""Owner Host review, admission and restart with two simulated PD site endpoints."""

import copy
import json
import os
import threading
from types import SimpleNamespace

import pytest

from pilot_host.bridge import HostDomain
from pilot_host.business_cli import main as business
from pilot_infra.asset_service import AssetService
from pilot_infra.distributed_service import DistributedService
from pilot_infra.fleet_transport import FleetTransport
from pilot_infra.resource_registry import ResourceRegistry
from tests.test_distributed_planning import lock_count, plan, preflight_fixture
from tests.test_pd_site_adapter import Site, extend_with_tcp_observations, write_config


def prepare_host_site(tmp_path, monkeypatch):
    data, servers, *_ = preflight_fixture(tmp_path, monkeypatch, simulated_state_inspector=False)
    runtime = Site()
    for server in servers.values():
        data.assets.executor(server["id"])["server_id"] = server["id"]
        server["connection"] = {"transport": "ssh", "jumps": [], "target": {
            "host": "fixture.invalid", "port": 22, "username": "pilot",
            "auth": "agent", "fingerprint": "SHA256:" + "a" * 43,
        }}
    site_path = write_config(tmp_path, {key: {"control_uid": 101, "observer_uid": 102} for key in servers})
    # Only the registered observations, assets and SSH exchange are simulated.
    # Each Host action creates its own service and loads the actual site configuration.
    local_preflight = data.preflight
    monkeypatch.setattr(DistributedService, "preflight", lambda self, query: local_preflight(query))
    monkeypatch.setattr(ResourceRegistry, "get", lambda self, key: servers[key])
    monkeypatch.setattr(AssetService, "executor", lambda self, key, cleanup=False: data.assets.executor(key))

    def exchange(self, server, command, arguments, timeout):
        request = arguments["request"]
        if request["action"] in {"launch", "probe", "collect"}:
            runtime.task = data.get(request["scope"]["task_id"])
        return runtime.observe_files(server, command, arguments, timeout)

    monkeypatch.setattr(FleetTransport, "observe_files", exchange)
    def call(action, **payload):
        return HostDomain(tmp_path).call("infra-distributed-" + action, role="owner", arguments=payload)
    return call, data, runtime, site_path


@pytest.fixture
def host_site(tmp_path, monkeypatch):
    return prepare_host_site(tmp_path, monkeypatch)


def test_owner_reviews_both_nodes_and_reopens_the_original_run(host_site):
    call, data, runtime, path = host_site
    draft = call("create", **plan())
    task_id = draft["id"]
    assert not call("preflight", **draft["plan"])["ready_for_execution"]
    assert not runtime.calls
    reviewed = call("review", task_id=task_id)
    assert reviewed["preflight"]["ready_for_execution"] and not reviewed["preflight"]["execution_blockers"]
    assert reviewed["task"]["review"]["scope"]["auxiliary_transport"] == "tcp"
    assert all("pd_site_binding" in row for row in reviewed["task"]["review"]["scope"]["nodes"])
    assert [action for _, action, _ in runtime.calls] == ["inventory", "inventory", "admit", "admit"]
    payload = {"task_id": task_id, "expected_digest": reviewed["review_digest"]}
    running = call("start", **payload)
    assert running["status"] == "running" and running["execution_backend"] == "pd_site_v1"
    assert running["evidence"]["http"]["request_id"] == running["acceptance_probe_id"]
    assert all(components["engine"]["state"] == "ready" for components in running["site_readiness"].values())
    assert set(running["site_baselines"]) == {"node-0", "node-1"}
    actions = [action for _, action, _ in runtime.calls]
    assert actions.index("launch") > max(index for index, action in enumerate(actions) if action == "baseline")
    assert lock_count(data) == 6
    with pytest.raises(ValueError):
        call("start", **payload)
    assert sum(action == "launch" for _, action, _ in runtime.calls) == 2
    original = path.read_bytes()
    path.unlink()
    with pytest.raises(ValueError, match="原运行"):
        call("stop", task_id=task_id)
    assert call("view", task_id=task_id)["run_id"] == running["run_id"] and lock_count(data) == 6
    path.write_bytes(original)
    stopped = call("stop", task_id=task_id)
    assert stopped["status"] == "stopped" and stopped["restored"] and lock_count(data) == 0
    assert set(stopped["cleanup_receipts"]) == set(running["site_baselines"])
    assert all(receipt["restored"] for receipt in stopped["cleanup_receipts"].values())
    summary = call("inspect", task_id=task_id, run_id=running["run_id"])["formal_run"]
    assert summary["request_verified"] and summary["prefill_ranks"] == summary["decode_ranks"] == 1
    assert summary["transfer_verification"] == {"status": "verified", "verified_ranks": 1}
    assert all(summary["restored_roles"].values())
    assert not any(key in json.dumps(summary) for key in ("model_path", "control_uid", "fixture.invalid"))


@pytest.mark.parametrize("sealed", [True, False])
def test_owner_reads_completed_observations_after_lost_replies_without_reissuing_work(host_site, sealed):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    review = call("review", task_id=task_id)["review_digest"]
    exchange = runtime.observe_files
    archive, reads = {}, []

    def lose_reply(server, command, arguments, timeout):
        request = arguments["request"]
        action, role = request["action"], request["scope"]["role"]
        if action in {"read_probe", "read_collection"}:
            key = (role, "probe" if action == "read_probe" else "collect")
            original = archive[key]
            reads.append(key)
            assert request["nonce"] != original["nonce"] and request["scope"] == original["scope"]
            assert set(request["body"]) == {"request_id", "router_identity" if action == "read_probe" else "engine_identity"}
            if not sealed:
                raise ValueError("No sealed original result")
            return {**original, "action": action, "nonce": request["nonce"]}
        reply = exchange(server, command, arguments, timeout)
        if action in {"probe", "collect"}:
            archive[role, action] = copy.deepcopy(reply)
            raise ConnectionResetError("Connection closed after the observation")
        return reply

    runtime.observe_files = lose_reply
    task = call("start", task_id=task_id, expected_digest=review)
    operations = [(req["scope"]["role"], action) for _, action, req in runtime.calls if action in {"probe", "collect"}]
    assert operations == reads
    if sealed:
        assert operations == [("prefill", "probe"), ("decode", "collect"), ("prefill", "collect")]
        assert task["status"] == "running" and [
            (row["role"], row["action"]) for row in task["site_collection"]["recovered_receipts"]
        ] == reads
        assert call("stop", task_id=task_id)["restored"]
    else:
        assert operations == [("prefill", "probe")] and task["status"] == "failed" and task["restored"]
    assert lock_count(data) == 0


@pytest.mark.parametrize("case", ["matched", "timeout", "wrong_checksum"])
def test_owner_preserves_received_decode_before_prefill_and_its_separate_tcp_verdict(host_site, case):
    call, db, runtime, _ = host_site
    runtime.content = False
    task = call("create", **plan())
    reviewed = call("review", task_id=task["id"])
    prior = []
    def measure(action, reply):
        if action != "collect":
            return
        if reply["scope"]["role"] == "prefill":
            prior.append(db.get(task["id"])["site_collection"])
        extend_with_tcp_observations(runtime.task, reply, case)
    runtime.mutate = measure
    closed = call("start", task_id=task["id"], expected_digest=reviewed["review_digest"])
    assert len(prior) == 1 and prior[0]["decode"]["status"] == "collected" and "prefill" not in prior[0]
    assert closed["status"] == "failed" and closed["restored"] and lock_count(db) == 0
    saved = call("view", task_id=task["id"])["site_collection"]
    assert saved["run_id"] == closed["run_id"] and saved["request_id"] == closed["acceptance_probe_id"]
    assert saved["decode"]["receipt"]["aux_tcp_writes"]
    assert (saved["auxiliary_tcp"]["status"] == "matched") == (case == "matched")
    summary = call("inspect", task_id=task["id"], run_id=closed["run_id"])["formal_run"]
    assert not summary["request_verified"] and all(summary["restored_roles"].values())
    assert summary["auxiliary_tcp"] == saved["auxiliary_tcp"] and "receipt" not in summary


@pytest.mark.parametrize(("defect", "reason"), [
    ("legacy", "expected_range_missing"), ("tail", "send_incomplete"), ("expected", "expected_range_missing"),
    ("page", "kv_mismatch"), ("layer", "kv_mismatch"), ("payload", "kv_mismatch"),
    ("state", "state_mismatch"), ("hybrid_payload", "content_mismatch"), ("unsupported", "unsupported_layout"),
    ("location", "destination_mismatch"), ("receive", "receive_incomplete"), ("aux", "auxiliary_unconfirmed"),
    ("sync_aux", "auxiliary_unconfirmed"),
    ("commit", "decode_unconfirmed"), ("room", "request_mismatch"),
])
def test_incomplete_site_request_restores_both_roles_and_reopens_the_same_verdict(host_site, defect, reason):
    call, data, runtime, _ = host_site
    if defect == "legacy":
        runtime.content = False
    def observe(action, reply):
        role, result = reply["scope"]["role"], reply["result"]
        if action == "inventory" and role == "prefill" and defect in {"state", "hybrid_payload", "unsupported"}:
            result["pd_state_manifest"]["ranks"][0]["required_types"] = ["swa" if defect == "unsupported" else "mamba"]
        if action != "collect" or defect == "legacy":
            return
        if role == "prefill":
            rank = result["diagnostic"]["ranks"][0]
            if defect == "tail":
                rank["complete_direct_kv"] = False
            if defect == "expected":
                del rank["transfer_source"], rank["destination_location_sha256"]
            if defect == "sync_aux":
                rank.update(aux_tcp_sends=[], observed_sync_aux=True)
            return
        rank = result["ranks"][0]
        content = rank["received_content"]
        if defect == "page":
            content.update(pages=1, kv_bytes=16, segments=4)
        elif defect == "layer":
            content.update(kv_buffers=2, kv_bytes=16, segments=4)
        elif defect in {"payload", "hybrid_payload"}:
            content["payload_sha256"] = "0" * 64
        elif defect == "state":
            content["state_bytes"] -= 1
        elif defect == "location":
            rank["received_location_sha256"] = "0" * 64
        elif defect == "receive":
            del rank["received_content"], rank["received_location_sha256"]
        elif defect == "aux":
            result["aux_tcp_writes"].pop()
        elif defect == "sync_aux":
            result["aux_tcp_writes"] = []
        elif defect == "commit":
            rank["metadata_valid"] = False
        elif defect == "room":
            result["route"]["bootstrap_room"] += 1
    runtime.mutate = observe
    task_id = call("create", **plan())["id"]
    approved = call("review", task_id=task_id)
    task = call("start", task_id=task_id, expected_digest=approved["review_digest"])
    assert task["status"] == "failed" and task["restored"] and lock_count(data) == 0
    receipt = call("inspect", task_id=task_id, run_id=task["run_id"])["formal_run"]
    assert receipt["transfer_verification"] == task["site_collection"]["transfer_verification"]
    assert receipt["transfer_verification"]["reason"] == reason
    assert not receipt["request_verified"] and receipt["restored_roles"] == {"decode": True, "prefill": True}
    assert sum(action == "probe" for _, action, _ in runtime.calls) == 1


def test_site_result_is_recomputed_from_the_original_generation_and_both_receipts(host_site):
    call, data, _, _ = host_site
    task_id = call("create", **plan())["id"]
    scope = call("review", task_id=task_id)["review_digest"]
    task = call("start", task_id=task_id, expected_digest=scope)
    assert data.verified_evidence(task, task["evidence"])
    changed = copy.deepcopy(task)
    changed["site_collection"]["transfer_verification"] = {"status": "unconfirmed"}
    assert data._formal_run_summary(changed)["request_verified"]
    for role in ("prefill", "decode"):
        changed = copy.deepcopy(task)
        changed["site_collection"][role]["receipt"]["engine_identity"]["runtime_sha256"] = "9" * 64
        assert not data._formal_run_summary(changed)["request_verified"]
    changed = copy.deepcopy(task)
    del changed["site_collection"]["decode"]["receipt"]["ranks"][0]["received_content"]
    assert not data._formal_run_summary(changed)["request_verified"]
    changed = copy.deepcopy(task)
    changed["site_collection"]["prefill"]["receipt"]["diagnostic"]["diagnostic_sha256"] = "0" * 64
    assert not data._formal_run_summary(changed)["request_verified"]
    assert call("stop", task_id=task_id)["restored"] and lock_count(data) == 0


@pytest.mark.parametrize("hybrid", [False, True])
@pytest.mark.pilot_scenario
def test_formal_host_accepts_the_two_sealed_collectors_after_a_device_buffer_copy(host_site, monkeypatch, tmp_path, hybrid):
    from pilot_infra import pd_site_capture, pd_site_decode, pd_site_prefill
    from pilot_infra.pd_site_docker import freeze_recipe
    from pilot_infra.pd_site_prefill_capture import SitePrefillCapture, diagnostic_receipt
    from tests.pd_prefill_cpu_scenario import prefill_content_packets
    from tests.test_pd_site_content import decode_content_packets

    call, data, runtime, _ = host_site
    identity = {"container_id": "e" * 64, "runtime_sha256": "7" * 64}
    for module in (pd_site_decode, pd_site_prefill):
        monkeypatch.setattr(module, "observe_runtime", lambda *_: dict(identity))
    if not hasattr(os, "O_DIRECTORY"):
        monkeypatch.setattr(pd_site_capture, "_sync_directory", lambda folder: None)
    shared = {}

    def observe(action, reply):
        scope = reply["scope"]
        role = scope["role"]
        if action == "inventory" and role == "prefill" and hybrid:
            reply["result"]["pd_state_manifest"]["ranks"][0]["required_types"] = ["mamba"]
        if action == "launch":
            body = runtime.calls[-1][2]["body"]
            recipe = freeze_recipe(runtime.task["plan"], role, body["model_path"])["recipe"]
            assert body["material"] == recipe["material"]
        if action != "collect":
            return
        request = runtime.calls[-1][2]
        task = runtime.task
        node = next(n for n in task["plan"]["nodes"] if n["role"] == role)
        reviewed = next(n for n in task["review"]["scope"]["nodes"] if n["role"] == role)
        marker, room = task["acceptance_probe_id"], 97
        pid = 100 if role == "prefill" else 200
        frozen = {"scope": scope, "acceptance_probe_id": marker, "engine_identity": identity, "gpu_ids": node["gpu_ids"],
                  "engine_watch": {"init_pid": pid, "role_pids": [pid + 1, pid + 2]}, "engine_uid": pid + 10,
                  "engine_netns": [4, pid], "route_pid": pid + 1, "rank_pids": [pid + 2], "lease_deadline": task["deadline"],
                  "parallel": {"tp": 1, "dp": 1, "pp": 1}}
        aux = {"rank": 0, "room": room, "buffer_index": 0, "buffer_count": 1, "aux_index": 7,
               "payload_bytes": 8, "payload_sha256": "b" * 64}
        if role == "decode":
            frozen["loaded_sources"] = pd_site_decode.AUX_SOURCES
            packets, shared["summaries"], shared["locations"] = decode_content_packets(monkeypatch, frozen, room, "decode-rid", hybrid=hybrid)
            packets.insert(2, {"pid": pid + 2, "uid": frozen["engine_uid"], "event": {"kind": "aux_tcp_written", **aux}})
            for i, packet in enumerate(packets[1:], 1):
                packet["sequence"] = i
        else:
            frozen.update(pd_state_manifest=reviewed["pd_state_manifest"], loaded_sources=pd_site_prefill.PREFILL_CANDIDATE,
                          loaded_connector_sha256=pd_site_prefill.CANDIDATE_SHA256)
            packets = prefill_content_packets(frozen, room, "prefill-rid", shared["summaries"], shared["locations"], aux_sends=[[aux]])
        marks = {slot: {"attempts": sum(p["pid"] == producer for p in packets), "busy": False, "lost": False}
                 for slot, producer in (("route", pid + 1), ("rank-0", pid + 2))}
        directory = tmp_path / role
        directory.mkdir()
        window = {"scope": scope, "request_id": marker, "engine_identity": identity, "complete": True,
                  "watermarks": marks, "packets": packets}
        capture = SimpleNamespace(lock=threading.RLock(), folder=directory, scope=scope, frozen=frozen, thread=True,
                                  closed=False, failed=False, marker=marker, sources=frozen["loaded_sources"],
                                  packets=packets, final_marks=marks, lease=task["deadline"], _seal=lambda *_: window, close=lambda: None)
        if role == "decode":
            reply["result"] = pd_site_capture.SiteDecodeCapture.collect(capture, request)
        else:
            reply["result"] = diagnostic_receipt(SitePrefillCapture.collect_diagnostic(capture, request))

    runtime.mutate = observe
    topology = {**plan(), "pd_transport": "ssh_tcp"}
    for node in topology["nodes"]:
        node["rdma_device"] = None
    task_id = call("create", **topology)["id"]
    approved = call("review", task_id=task_id)
    task = call("start", task_id=task_id, expected_digest=approved["review_digest"])
    assert task["status"] == "running", task.get("site_collection", {}).get("transfer_verification")
    stored = json.loads((tmp_path / "decode" / "result.json").read_text(encoding="utf-8"))
    assert stored == task["site_collection"]["decode"]["receipt"]
    seal = json.loads((tmp_path / "prefill" / "diagnostic-seal.json").read_text(encoding="utf-8"))
    assert seal["diagnostic_sha256"] == task["site_collection"]["prefill"]["receipt"]["diagnostic"]["diagnostic_sha256"]
    assert stored["ranks"][0]["received_content"]["state_bytes"] == (6 if hybrid else 0)
    assert call("stop", task_id=task_id)["restored"] and lock_count(data) == 0
    result = call("inspect", task_id=task_id, run_id=task["run_id"])["formal_run"]
    assert result["request_verified"] and all(result["restored_roles"].values())


def test_changed_inventory_or_failed_baseline_never_starts_a_node(host_site):
    call, data, runtime, _ = host_site
    task = call("create", **plan())
    payload = {"task_id": task["id"], "expected_digest": call("review", task_id=task["id"])["review_digest"]}
    def change_manifest(action, reply):
        if action == "inventory" and reply["scope"]["role"] == "prefill":
            reply["result"]["pd_state_manifest"]["ranks"][0]["required_types"] = ["MAMBA"]
    runtime.mutate = change_manifest
    with pytest.raises(ValueError, match="重新审阅"):
        call("start", **payload)
    assert not lock_count(data) and call("view", task_id=task["id"])["status"] == "draft"
    runtime.mutate = lambda *_: None
    runtime.fail = "baseline"
    result = call("start", **payload)
    assert result["status"] in {"failed", "unknown"} and not result["started_nodes"]
    assert not any(action == "launch" for _, action, _ in runtime.calls)


def test_owner_can_enroll_exact_profiles_before_admission_and_ready_reviews_expire(host_site):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    installed = {}
    def require_registration(action, reply):
        scope = reply["scope"]
        if action != "admit":
            return
        profile = installed.get(scope["server_id"])
        if (not profile or any(profile.get(k) != value for k, value in scope.items())
                or profile["recipe"] != runtime.calls[-1][2]["body"]):
            reply["result"]["asset_digests"] = False
    runtime.mutate = require_registration
    def review():
        return call("review", task_id=task_id)
    first = review()
    assert not first["preflight"]["ready_for_execution"] and first["review_digest"] is None
    assert not call("view", task_id=task_id).get("review") and lock_count(data) == 0
    enrollment = first["site_enrollment"]
    assert enrollment["unconfirmed_server_id"] == "node-0"
    profiles = {n["server_id"]: n for n in enrollment["nodes"]}
    expected = enrollment["review_digest"]
    assert set(profiles) == {"node-0", "node-1"}
    for node_id, profile in profiles.items():
        assert profile["schema"] == 1 and profile["task_id"] == task_id and profile["review_digest"] == expected
        assert profile["plan"] == first["task"]["plan"] and profile["model_path"] == profile["recipe"]["model_path"]
        assert profile["recipe"]["node"]["server_id"] == node_id
        assert not any(key in profile for key in ("daemon_id", "device_templates", "relay_container_id"))
    installed["node-0"] = profiles["node-0"]
    second = review()
    assert second["site_enrollment"]["unconfirmed_server_id"] == "node-1" and second["review_digest"] is None
    installed["node-1"] = profiles["node-1"]
    with pytest.raises(ValueError, match="审阅"):
        call("start", task_id=task_id, expected_digest=expected)
    assert review()["review_digest"] == expected

    runtime.fail = "admit"
    stale = review()
    assert not stale["preflight"]["ready_for_execution"] and stale["review_digest"] is None
    assert "private-site-data" not in json.dumps(stale)
    runtime.fail = None
    with pytest.raises(ValueError, match="审阅"):
        call("start", task_id=task_id, expected_digest=expected)
    assert lock_count(data) == 0 and not any(action == "launch" for _, action, _ in runtime.calls)
    approved = review()
    assert approved["preflight"]["ready_for_execution"] and "site_enrollment" not in approved
    assert call("start", task_id=task_id, expected_digest=approved["review_digest"])["status"] == "running"
    assert call("stop", task_id=task_id)["restored"] and lock_count(data) == 0


@pytest.mark.parametrize("reason", ["gpu_unavailable", "image_sources", "sensitive local path"])
def test_site_admission_returns_only_known_reasons_to_the_owner(host_site, reason):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    def site_issue(action, reply):
        if action == "admit":
            del reply["result"]
            reply["error"] = {"code": "admission_pending", "reason": reason}
    runtime.mutate = site_issue
    reviewed = call("review", task_id=task_id)
    assert reviewed["review_digest"] is None and not data.get(task_id).get("review")
    profile = reviewed["site_enrollment"]
    assert profile["unconfirmed_server_id"] == "node-0"
    if reason == "sensitive local path":
        assert "issue_code" not in profile and reason not in json.dumps(reviewed)
    else:
        from pilot_infra.pd_site_protocol import ADMISSION_ISSUES
        assert profile["issue_code"] == reason and reviewed["preflight"]["execution_blockers"] == [ADMISSION_ISSUES[reason]]


@pytest.mark.parametrize("failure", ["capacity", "inventory", "superseded"])
def test_failed_or_interrupted_owner_review_revokes_the_old_scope(host_site, monkeypatch, failure):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    previous = call("review", task_id=task_id)
    assert previous["review_digest"]
    def blocked(*_):
        return {"ready_for_review": False, "ready_for_execution": False}
    if failure == "capacity":
        monkeypatch.setattr(DistributedService, "preflight", blocked)
        assert call("review", task_id=task_id)["review_digest"] is None
    elif failure == "inventory":
        runtime.fail = "inventory"
        with pytest.raises(TimeoutError, match="inventory"):
            call("review", task_id=task_id)
    else:
        def newer_review(action, reply):
            if action == "admit":
                runtime.mutate = lambda *_: None
                assert data.get(task_id).get("review") is None
                with monkeypatch.context() as newer:
                    newer.setattr(DistributedService, "preflight", blocked)
                    assert call("review", task_id=task_id)["review_digest"] is None
        runtime.mutate = newer_review
        with pytest.raises(ValueError, match="状态已变化"):
            call("review", task_id=task_id)

    assert data.get(task_id).get("review") is None
    calls = len(runtime.calls)
    with pytest.raises(ValueError):
        call("probe-site-lane", task_id=task_id)
    with pytest.raises(ValueError, match="审阅"):
        call("start", task_id=task_id, expected_digest=previous["review_digest"])
    assert len(runtime.calls) == calls and lock_count(data) == 0


def test_cli_formal_start_uses_same_owner_host_and_exact_review(tmp_path, monkeypatch, capsys):
    calls = []
    def owner(root, api, operation, payload, **options):
        calls.append((root, api, operation, payload))
        return {"status": "starting"}
    monkeypatch.setattr("pilot_host.owner_rpc.owner_request", owner)
    argv = ["--root", str(tmp_path), "distributed", "start", "--task-id", "a" * 32]
    with pytest.raises(SystemExit):
        business(argv)
    business([*argv, "--review-digest", "b" * 64])
    assert json.loads(capsys.readouterr().out) == {"status": "starting"}
    assert calls == [(tmp_path, "pilot-infra-api", "distributed-start",
                      {"task_id": "a" * 32, "expected_digest": "b" * 64})]


def test_confirmed_launch_cannot_settle_as_never_submitted(host_site):
    call, data, runtime, _ = host_site
    draft = call("create", **plan())
    task_id = draft["id"]
    review = call("review", task_id=task_id)
    running = call("start", task_id=task_id, expected_digest=review["review_digest"])
    assert running["site_submissions"] == ["node-0", "node-1"]
    witness = running["evidence"]["site_generations"]
    assert set(witness) == {"router", "prefill", "decode"}
    for component in witness:
        changed = copy.deepcopy(running["evidence"])
        changed["site_generations"][component]["runtime_sha256"] = "9" * 64
        assert not data.verified_evidence(running, changed)
    earlier = dict(running["evidence"])
    earlier.pop("site_generations")
    assert not data.verified_evidence(running, earlier)
    def forget_launch(action, reply):
        if action == "settle" and reply["scope"]["role"] == "decode":
            reply["result"].update(submitted=False, baseline_sha256=None)
    runtime.mutate = forget_launch
    result = call("stop", task_id=task_id)
    assert result["status"] == "unknown" and lock_count(data) == 6
    assert result["cleanup_receipts"]["node-0"]["restored"]
    assert not result["cleanup_receipts"]["node-1"]["restored"]
    runtime.mutate = lambda *_: None
    assert call("recover", task_id=task_id)["restored"] and lock_count(data) == 0


def test_offline_observers_cannot_hold_node_containers_or_confirm_restoration(host_site):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    review = call("review", task_id=task_id)
    running = call("start", task_id=task_id, expected_digest=review["review_digest"])
    assert running["status"] == "running"
    runtime.fail = "close_observation"
    first = len(runtime.calls)
    unknown = call("stop", task_id=task_id)
    assert unknown["status"] == "unknown" and not unknown["restored"] and lock_count(data) == 6
    assert [action for _, action, _ in runtime.calls[first:]] == [
        "fence", "fence", "settle", "settle", "close_observation", "close_observation"]
    assert {node for node, action, _ in runtime.calls[first:] if action == "settle"} == set(running["server_ids"])
    runtime.fail = "restoration"
    unknown = call("recover", task_id=task_id)
    assert unknown["status"] == "unknown" and not unknown["restored"] and lock_count(data) == 6
    for _, action, request in runtime.calls[first:]:
        assert request["scope"]["run_id"] == running["run_id"] and request["body"] == {}
        assert action in {"fence", "settle", "close_observation", "restoration"}
    runtime.fail = None
    restored = call("recover", task_id=task_id)
    assert restored["status"] == "stopped" and restored["restored"] and not lock_count(data)
    assert all(row["before_sha256"] == row["after_sha256"] for row in restored["cleanup_receipts"].values())
    assert sum(action == "probe" for _, action, _ in runtime.calls) == 1
