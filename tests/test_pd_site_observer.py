"""Exercise the observer RPC against local enrollments and its original capture."""

import copy
import hashlib
import json
import os
import socket
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_site_capture, pd_site_observer, pd_site_prefill
from pilot_infra.pd_attention_dp_sources import (
    ATTENTION_DP_WHEEL,
    attention_dp_candidate_sources,
    attention_dp_sources,
)
from pilot_infra.pd_site_observer import PDSiteObserver, observation_digest
from tests import test_pd_site_prefill
from tests.test_pd_site_decode import capture as capture
from tests.test_pd_site_observer_store import BASELINE, BOOT, install, prelaunch
from tests.test_pd_site_observer_store import site as site
from tests.test_pd_site_probe import router as router

prefill_frames = test_pd_site_prefill.capture


def publish(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")
    path.chmod(0o600)


def measurement(scope, **values):
    now = time.time()
    return {"scope": copy.deepcopy(scope), "boot_id": BOOT, "observed_at": now, "valid_until": now + 60, **values}


def observer(root):
    service = PDSiteObserver(root)
    service.store.boot_id = lambda: BOOT
    return service


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_dp2_diagnostic_baseline_requires_original_role_sources(site, role):
    root, _, frozen, _, _ = site
    frozen.update(pd_dp_protocol="attention_dp2_tcp_v1", dp_capture_sources=attention_dp_candidate_sources(role))
    before, envelope = prelaunch(root, frozen, role)
    service = observer(root)
    scope = envelope["scope"]
    service.store.capture_baseline(scope["task_id"], scope["run_id"])
    assert service.store.baseline(envelope) == {"state_sha256": frozen["baseline_sha256"]}
    for change in ({"dp_capture_sources": attention_dp_candidate_sources("decode" if role == "prefill" else "prefill")},
                   {"pd_dp_protocol": None}, {"head_slice_sources": {}}):
        with pytest.raises(ValueError):
            service.store.baseline({**envelope, "body": {**envelope["body"], **change}})
    assert before["dp_capture_sources"] == envelope["body"]["dp_capture_sources"]


def record_before(service, root, frozen):
    scope = frozen["scope"]
    _, request = prelaunch(root, frozen, scope["role"])
    service.store.capture_baseline(scope["task_id"], scope["run_id"])
    assert service.handle(request) == {"state_sha256": hashlib.sha256(BASELINE).hexdigest()}
    return request


def install_inventory(root, http, role):
    scope = {k: v for k, v in http["scope"].items() if k not in ("task_id", "review_digest", "run_id")}
    scope["role"] = role
    gpus = [7, 5]
    body = {"node": {"server_id": scope["server_id"], "role": role, "gpu_ids": gpus}, "pd_parallel": {"dp_size": 2}}
    binding = {key: scope[key] for key in ("image_digest", "model_digest", "node_identity")}
    manifest = {**binding, "schema_version": 1, "inspection_complete": True}
    layout = {key: scope[key] for key in ("plan_digest", "role", "executor_epoch")}
    result = {"pd_device_partition": {**manifest, **layout, "physical_gpu_ids": gpus,
              "groups": [{"attention_dp_rank": i, "logical_gpus": [i]} for i in range(2)]}}
    if role == "prefill":
        result["pd_state_manifest"] = {**manifest, "ranks": [
            {"rank": i, "gpu_id": gpu, "required_types": ["mamba"]} for i, gpu in enumerate(gpus)]}
    directory = root / "inventory"
    directory.mkdir(mode=0o700)
    path = directory / (scope["plan_digest"] + "-" + role + ".json")
    row = measurement(scope, inputs_sha256=observation_digest(body), result=result)
    publish(path, row)
    return {**http, "action": "inventory", "scope": scope, "body": body}, row, path


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_inventory_returns_only_the_bound_local_inspection(site, role):
    root, http, _, _, _ = site
    request, row, path = install_inventory(root, http, role)
    service = observer(root)
    assert service.handle(request) == row["result"]
    # A host-supplied result is not an inspection, even for a model without extra state.
    path.unlink()
    with pytest.raises(FileNotFoundError):
        service.handle({**request, "body": {**request["body"], "result": row["result"]}})


@pytest.mark.parametrize("role", ["prefill", "decode"])
@pytest.mark.parametrize("defect", ["valid", "missing", "expired", "rebooted", "foreign_task", "old_pin", "supplied_pid", "run_scope",
                                    "wrong_uid", "root_uid", "gateway_uid", "other_holder", "replaced_proxy", "permission_denied"])
def test_gateway_visibility_uses_only_live_local_enrollment_before_resource_claim(site, monkeypatch, role, defect):
    from pilot_infra import pd_site_gateway_enrollment as gateway
    from pilot_infra.pd_site_gateway_control import gateway_profile_sha256

    root, http, _, _, _ = site
    _, sample, path = install_inventory(root, http, role)
    scope = {k: v for k, v in http["scope"].items() if k != "run_id"}
    scope["role"] = role
    address = "127.0.0.3" if role == "prefill" else "127.0.0.2"
    registered = {"host_pid": 72, "cmdline_sha256": "1" * 64, "runtime_sha256": "2" * 64, "netns": [4, 55],
                  "listener": {"address": address, "port": 31009, "inode": 92}}
    material = {"dp_fixed_gateway": registered, "holder_init_pid": 71, "observer_uid": 2003, "relay_container_id": "4" * 64,
                "relay_image_digest": scope["image_digest"], "relay_command_digest": "5" * 64}
    pin = gateway_profile_sha256(scope, material)
    sample.update(gateway_visibility=material)
    sample["result"]["dp_gateway_profile_sha256"] = pin
    request = {**http, "scope": scope, "action": "dp_gateway_visibility", "body": {"dp_gateway_profile_sha256": pin}}
    service = observer(root)
    current, local = copy.deepcopy(request), copy.deepcopy(sample)
    uid = {"wrong_uid": 2004, "root_uid": 0, "gateway_uid": 65534}.get(defect, 2003)
    monkeypatch.setattr(gateway, "os", SimpleNamespace(O_PATH=0, geteuid=lambda: uid))
    if defect in {"root_uid", "gateway_uid"}:
        local["gateway_visibility"]["observer_uid"] = uid
    if defect == "missing":
        del local["gateway_visibility"]
    elif defect == "expired":
        local["valid_until"] = time.time() - 1
    elif defect == "rebooted":
        local["boot_id"] = "old"
    elif defect == "foreign_task":
        current["scope"]["task_id"] = "0" * 32
    elif defect == "old_pin":
        local["result"]["dp_gateway_profile_sha256"] = "9" * 64
    elif defect == "supplied_pid":
        current["body"]["pid"] = 11
    elif defect == "run_scope":
        current["scope"]["run_id"] = "3" * 32
    elif defect == "other_holder":
        local["gateway_visibility"]["relay_container_id"] = "6" * 64
    def observe(init, holder, pid, command, expected, *, check_shm):
        assert defect in {"valid", "replaced_proxy", "permission_denied"}
        assert (init, holder, pid, command, expected, check_shm) == (71, "4" * 64, 72, "1" * 64, (address, 31009), True)
        if defect == "permission_denied":
            raise PermissionError("procfs denied")
        return {**registered, "runtime_sha256": "3" * 64} if defect == "replaced_proxy" else registered
    monkeypatch.setattr(gateway, "_observe_proxy", observe)
    publish(path, local)
    if defect == "valid":
        assert service.handle(current) == {"dp_gateway_profile_sha256": pin, "visible": True}
    else:
        with pytest.raises((ValueError, PermissionError)):
            service.handle(current)


@pytest.mark.parametrize("role", ["prefill", "decode"])
@pytest.mark.parametrize("change", ["none", "plan", "candidate", "physical", "groups"])
def test_dp2_readiness_binds_the_original_role_source_review_and_devices(site, role, change):
    from pilot_infra.fleet_worker import digest

    root, http, frozen, _, _ = site
    scope = {**http["scope"], "role": role}
    _, sample, _ = install_inventory(root, http, role)
    row = {**scope, **sample["result"]}
    for item in row.get("pd_state_manifest", {}).get("ranks", []):
        item["required_types"] = []
    material = {"protocol": "attention_dp2_tcp_v1", "plan_digest": scope["plan_digest"], "upstream_wheel_sha256": ATTENTION_DP_WHEEL,
                "upstream_sources": {r: attention_dp_sources(r) for r in ("prefill", "decode")},
                "candidate_sources": {r: attention_dp_candidate_sources(r) for r in ("prefill", "decode")}}
    if change == "plan":
        material["plan_digest"] = "0"*64
    elif change == "candidate":
        material["candidate_sources"][role]["srt/disaggregation/mooncake/conn.py"] = "0"*64
    elif change == "groups":
        groups = row["pd_device_partition"]["groups"]
        groups[0]["logical_gpus"], groups[1]["logical_gpus"] = [1], [0]
    review = {"plan_digest": scope["plan_digest"], "dp_material_sha256": digest(material), "nodes": [row]}
    scope["review_digest"] = digest(review)
    capture = {"route_pid": 510, "rank_pids": [511, 512], "engine_uid": 700,
               "parallel": {"tp": 2, "dp": 2, "pp": 1}, "loaded_sources": attention_dp_candidate_sources(role),
               "rank_endpoints": [["127.0.0.1", 30001], ["127.0.0.1", 30002]], "review_scope": review, "dp_review_material": material}
    info = {"capture": capture, "gpu_ids": [5, 7] if change == "physical" else [7, 5], "watch": {"init_pid": 500, "role_pids": [510, 511, 512]},
            "netns": [1, 2], "identity": {"container_id": "a"*64, "runtime_sha256": "b"*64}}
    frozen.update(pd_dp_protocol=material["protocol"], dp_capture_sources=attention_dp_candidate_sources(role))
    if change != "none":
        with pytest.raises(ValueError):
            observer(root)._engine_binding(scope, frozen, info)
        return
    bound = observer(root)._engine_binding(scope, frozen, info)
    assert bound["gpu_ids"] == [7, 5] and bound["rank_endpoints"] == capture["rank_endpoints"] and bound["scope"] == scope


@pytest.mark.parametrize("defect", [None, "state_sources", "wrong_transport", "different_inputs", "bad_package", "missing_pin", "foreign_state_sources"])
def test_observer_reads_managed_model_material_from_its_local_inventory(site, defect):
    root, http, _, _, _ = site
    request, sample, path = install_inventory(root, http, "decode")
    model = {"holder_profile_sha256": "4" * 64, "native_elf_sha256": "5" * 64, "sglang_package": "/opt/site/sglang"}
    sample["result"]["rdma_model"] = model
    if defect in {"state_sources", "foreign_state_sources"}:
        from pilot_infra.pd_site_decode import DECODE, RDMA_STATE_SOURCES

        model["decode_source_sha256"] = RDMA_STATE_SOURCES[DECODE] if defect == "state_sources" else "0" * 64
    request["body"]["transport"] = "ssh_tcp" if defect == "wrong_transport" else "rdma"
    sample["inputs_sha256"] = observation_digest(request["body"])
    if defect == "different_inputs":
        request["body"]["rdma_model"] = {**model, "holder_profile_sha256": "9" * 64}
    elif defect == "missing_pin":
        del model["native_elf_sha256"]
    elif defect == "bad_package":
        model["sglang_package"] = "/model/site/sglang"
    publish(path, sample)
    if defect in {None, "state_sources"}:
        assert observer(root).handle(request)["rdma_model"] == model
    else:
        with pytest.raises(ValueError):
            observer(root).handle(request)


@pytest.mark.parametrize("case", ["boot", "expired", "foreign_scope", "changed_inputs", "wrong_image",
                                  "rank_twice", "physical_order", "group_overlap", "unreviewed_field", "empty_node"])
def test_inventory_rejects_mismatches(site, case):
    root, http, _, _, _ = site
    request, row, path = install_inventory(root, http, "prefill")
    state = row["result"]["pd_state_manifest"]
    layout = row["result"]["pd_device_partition"]
    if case == "boot":
        row["boot_id"] = BOOT.upper()
    elif case == "expired":
        row["valid_until"] = time.time() - 1
    elif case == "foreign_scope":
        row["scope"]["executor_epoch"] = "9" * 32
    elif case == "changed_inputs":
        request["body"]["node"]["extra"] = 1
    elif case == "wrong_image":
        state["image_digest"] = "sha256:" + "1" * 64
    elif case == "rank_twice":
        state["ranks"][1] = dict(state["ranks"][0])
    elif case == "physical_order":
        layout["physical_gpu_ids"] = [5, 7]
    elif case == "group_overlap":
        layout["groups"][1]["logical_gpus"] = [0]
    elif case == "unreviewed_field":
        row["result"]["arbitrary"] = {}
    else:
        request["body"]["node"] = None
        row["inputs_sha256"] = observation_digest(request["body"])
    publish(path, row)
    with pytest.raises(ValueError):
        observer(root).handle(request)


def test_original_close_interrupts_pending_local_baseline_without_claiming_the_probe(site):
    root, _, frozen, _, calls = site
    service = observer(root)
    service.await_baseline = True
    _, request = prelaunch(root, frozen, "prefill")
    scope = request["scope"]
    close = {**request, "action": "close_observation", "body": {}}
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(service.handle, request)
        deadline = time.monotonic() + 3
        while not service.store.pending_baselines() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert service.store.pending_baselines()
        with pytest.raises(ValueError, match="pending baseline"):
            service.handle({**close, "scope": {**scope, "review_digest": "9" * 64}})
        assert service.handle(close) == {"closed": True}
        with pytest.raises(ValueError, match="baseline"):
            waiting.result(timeout=3)
    with pytest.raises(ValueError):
        service.store.capture_baseline(scope["task_id"], scope["run_id"])
    assert not service.store.pending_baselines() and not calls
    assert service.store.record(scope)["probe_state"] == "unclaimed"


def test_prefill_boot_health_and_one_shot_router_http(site, monkeypatch):
    root, http, frozen, _, calls = site
    service = observer(root)
    scope = frozen["scope"]
    install(root, frozen)
    with pytest.raises(ValueError):
        service.handle(http)
    assert not calls
    before = record_before(service, root, frozen)
    path = root / "enrollments" / (scope["run_id"] + ".readiness.json")
    poll = {**before, "action": "readiness", "body": {}}
    with pytest.raises(FileNotFoundError):
        service.handle(poll)
    row = measurement(scope, components={"router": {"state": "boot"}, "engine": {"state": "loading"}})
    publish(path, row)
    assert service.handle(poll)["engine"]["state"] == "loading"
    with pytest.raises(ValueError):
        service.handle({**poll, "body": {"components": row["components"]}})
    service.store.register_from_site(scope["task_id"], scope["run_id"])
    identity = frozen["router_identity"]
    actual = {"state": "ready", "watch": frozen["router_watch"], "netns": frozen["router_netns"],
              "identity": identity, "health_status": 200, "image_digest": scope["image_digest"]}
    row = measurement(scope, components={"router": {**actual, "port": frozen["router_port"]},
                      "engine": {**actual, "model_digest": scope["model_digest"], "gpu_ids": [7, 5]}})
    publish(path, row)
    monkeypatch.setattr(pd_site_observer, "observe_runtime", lambda *_: {"container_id": "other"})
    with pytest.raises(ValueError, match="generation"):
        service.handle(poll)
    monkeypatch.setattr(pd_site_observer, "observe_runtime", lambda *_: identity)
    ready = service.handle(poll)
    assert ready["router"]["port"] == frozen["router_port"] and ready["engine"]["gpu_ids"] == [7, 5]
    assert "watch" not in ready["router"] and "netns" not in ready["engine"]
    for key, value in (("health_status", 503), ("port", 0), ("image_digest", ""), ("netns", [5, 600])):
        bad = copy.deepcopy(row)
        bad["components"]["router"][key] = value
        publish(path, bad)
        with pytest.raises(ValueError):
            service.handle(poll)
    read = {**http, "action": "read_probe", "body": {"request_id": frozen["acceptance_probe_id"],
                                                    "router_identity": frozen["router_identity"]}}
    with pytest.raises(ValueError, match="completed receipt"):
        service.handle(read)
    assert not calls
    result = service.handle(http)
    assert result["output"] == "GREEN" and len(calls) == 1
    reopened = observer(root)
    assert reopened.handle(read) == result
    with pytest.raises(ValueError):
        reopened.handle({**read, "body": {**read["body"], "router_identity": {}}})
    with pytest.raises(ValueError, match="claimed"):
        service.handle(http)
    with pytest.raises(ValueError):
        service.handle({**http, "action": "collect", "body": {"result": result}})
    assert service.handle({**read, "action": "close_observation", "body": {}}) == {"closed": True}
    with pytest.raises(ValueError):
        reopened.handle(read)
    assert len(calls) == 1


@pytest.mark.parametrize("case", ["match", "changed", "remaining", "bad_hash", "before_fence",
                                  "before_host_close", "resources", "wrong_scope"])
def test_restoration_uses_original_before_and_independently_sampled_after(site, case):
    root, _, frozen, _, _ = site
    service = observer(root)
    before = record_before(service, root, frozen)
    scope = frozen["scope"]
    request = {**before, "action": "restoration", "body": {}}
    with pytest.raises(ValueError, match="fenced"):
        service.handle(request)
    with pytest.raises(ValueError):
        service.handle({**request, "action": "fence"})
    close = {**request, "action": "close_observation"}
    with pytest.raises(ValueError):
        service.handle({**close, "scope": {**scope, "review_digest": "f" * 64}})
    with pytest.raises(ValueError):
        service.handle({**close, "body": {"owned_resources": {}}})
    assert service.store.record(scope)["lifecycle"] == "baselined"
    if case == "before_host_close":
        real = service.store.clock
        service.store.clock = lambda: real() - 30
        service.store.fence(scope)
        service.store.clock = real
    assert service.handle(close) == {"closed": True}
    assert observer(root).handle(close) == {"closed": True}
    events = [e["kind"] for e in service.store.record(scope)["events"]]
    assert events.count("fenced") == events.count("observation_closed") == 1
    with pytest.raises(FileNotFoundError):
        service.handle(request)
    with pytest.raises(ValueError):
        service.handle(before)
    raw = b"new" if case == "changed" else BASELINE
    resources = {key: [] for key in ("containers", "processes", "listeners", "workspaces", "leases")}
    state = hashlib.sha256(raw).hexdigest()
    row = measurement(scope, owned_resources=resources, state_sha256=state)
    if case == "remaining":
        resources["listeners"].append("still-open")
    elif case == "resources":
        del resources["processes"]
    elif case == "before_fence":
        row["observed_at"] -= 120
    elif case == "before_host_close":
        row["observed_at"] -= 10
    elif case == "bad_hash":
        row["state_sha256"] = "0" * 64
    elif case == "wrong_scope":
        row["scope"]["task_id"] = "8" * 32
    path = root / "enrollments" / (scope["run_id"] + ".after")
    path.write_bytes(raw)
    path.chmod(0o600)
    publish(path.with_suffix(".after.json"), row)
    restarted = observer(root)
    if case in ("match", "remaining", "changed"):
        result = restarted.handle(request)
        assert result["before_sha256"] == hashlib.sha256(BASELINE).hexdigest()
        assert result["after_sha256"] == state and result["remaining"] == {k: len(v) for k, v in resources.items()}
    else:
        with pytest.raises(ValueError):
            restarted.handle(request)


@pytest.mark.parametrize("case", ["ok", "published", "private_path", "tail_drop", "interrupted", "close_window", "source_drift",
                                  "bad_claim", "corrupted_result", "no_commit", "lost", "wrong_generation",
                                  "content", "old_content_pin", "model_elf", "elf_changed", "receiver_vf", "rx_changed"])
def test_decode_baseline_reserves_channel_and_ready_arms_original_capture(site, capture, monkeypatch, case):
    root, _, _, _, _ = site
    collect, binding, window, _ = capture
    if case in ("content", "old_content_pin"):
        from test_pd_site_content import decode_content_packets
        window["packets"], _, _ = decode_content_packets(monkeypatch, binding, 12, "engine-received", hybrid=True)
    scope = binding["scope"]
    identity = binding["engine_identity"]
    service = observer(root)
    frozen = {**binding, "site_netns": [2, 5], "boot_id": BOOT, "served_model_name": "fixture",
              "baseline_sha256": hashlib.sha256(BASELINE).hexdigest()}
    with_vf = case in {"receiver_vf", "rx_changed"}
    if with_vf:
        from pilot_infra.rdma_topology import sender_vf_profile

        profile = {"namespace": {"name": "vf-test", "boot_id": BOOT, "device": 4, "inode": 200,
                                 "hcas": {"mlx0": {"pci": "0000:42:00.3", "port": 1}}},
                   "verbs": {"mlx0": {"name": "uverbs0", "major_minor": "231:48"}}}
        original = sender_vf_profile(profile)
        frozen["rdma_receiver_vf"] = profile
        node = {k: scope[k] for k in ("server_id", "role", "model_digest", "image_digest", "node_identity", "executor_epoch")}
        review = {"plan_digest": scope["plan_digest"], "nodes": [{**node, "pd_site_binding": {"rdma_namespace_sha256": original["namespace_sha256"]}}]}
        for own_scope in (scope, collect["scope"], window["scope"]):
            own_scope["review_digest"] = hashlib.sha256(json.dumps(review, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        snapshots = iter([original, original if case == "receiver_vf" else {}])
        monkeypatch.setattr(pd_site_capture, "observe_sender_vf", lambda _: next(snapshots))
    if case in ("model_elf", "elf_changed") or with_vf:
        frozen["native_elf_sha256"] = "7" * 64
        binding["loaded_sources"] = pd_site_observer.RDMA_PAIR_SOURCES if with_vf else pd_site_observer.DECODE_RDMA
        observations = iter(["7" * 64, ("8" if case == "elf_changed" else "7") * 64])
        monkeypatch.setattr(pd_site_capture, "observe_model_elf", lambda _: next(observations))
    (root / "captures").mkdir(mode=0o700)
    config = {"writer_gid": None}
    public = root.parent / "channels"
    if case in ("published", "private_path"):
        public.mkdir(mode=0o711)
        config = {"writer_gid": (os.getegid() or 65534) if os.name == "posix" else 1004,
                  "channel_root": str(public if case == "published" else root / "enrollments")}
        if os.name != "posix":
            monkeypatch.setattr(pd_site_capture.os, "chown", lambda *_: None, raising=False)
    publish(root / "decode-channel.json", config)
    monkeypatch.setattr(pd_site_capture, "_private_root", Path)
    monkeypatch.setattr(pd_site_capture, "_sync_directory", lambda _: None)
    monkeypatch.setattr(pd_site_capture, "observe_runtime", lambda *_: identity)
    monkeypatch.setattr(pd_site_observer, "observe_runtime", lambda *_: identity)
    def bind(path, _):
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.bind(("127.0.0.1", 0))
        receiver.setblocking(False)
        path.touch()
        return receiver
    monkeypatch.setattr(pd_site_capture, "_bind", bind)
    monkeypatch.setattr(pd_site_capture, "read_engine_packet", lambda receiver: json.loads(receiver.recv(4096)))
    try:
        if case == "private_path":
            with pytest.raises(ValueError, match="outside"):
                record_before(service, root, frozen)
            assert not (root / "captures" / scope["run_id"]).exists()
            return
        before = record_before(service, root, frozen)
        assert service.handle(before) == {"state_sha256": frozen["baseline_sha256"]}
        poll = {**before, "action": "readiness", "body": {}}
        capture_fields = ("route_pid", "rank_pids", "engine_uid", "parallel", "loaded_sources")
        engine = {"state": "ready", "identity": identity, "watch": binding["engine_watch"],
                  "netns": binding["engine_netns"], "gpu_ids": binding["gpu_ids"], "health_status": 200,
                  "model_digest": scope["model_digest"], "image_digest": scope["image_digest"],
                  "capture": {k: copy.deepcopy(binding[k]) for k in capture_fields}}
        if with_vf:
            engine["capture"]["review_scope"] = review
        path = root / "enrollments" / (scope["run_id"] + ".readiness.json")
        if case == "source_drift":
            engine["capture"]["loaded_sources"] = {}
            publish(path, measurement(scope, components={"engine": engine}))
            with pytest.raises(ValueError, match="source"):
                service.handle(poll)
            with pytest.raises(ValueError):
                service.handle(collect)
            return
        publish(path, measurement(scope, components={"engine": engine}))
        ready = service.handle(poll)
        assert ready == service.handle(poll) and ready["engine"]["gpu_ids"] == [7, 5]
        if case == "interrupted":
            service.close()
            reopened = observer(root)
            with pytest.raises(FileExistsError):
                reopened.handle(before)
            with pytest.raises(ValueError):
                reopened.handle(collect)
            return
        recording = service._captures[scope["run_id"]]
        if case == "close_window":
            closing = {**collect, "action": "close_observation", "body": {}}
            assert service.handle(closing) == {"closed": True}
            assert recording.closed and not recording.thread.is_alive()
            assert scope["run_id"] not in service._captures and not (recording.folder / "result.json").exists()
            restarted = observer(root)
            assert restarted.handle(closing) == {"closed": True}
            for action in (before, poll, collect):
                with pytest.raises(ValueError):
                    restarted.handle(action)
            return
        if case == "published":
            assert recording.channel_dir == public / scope["run_id"] / "channel"
            assert not (recording.folder / "channel").exists()
            assert list(recording.channel_dir.parent.iterdir()) == [recording.channel_dir]
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            for packet in window["packets"]:
                event = packet["event"]
                slot = "route" if event["kind"] == "route" else f"rank-{event['rank']}"
                recording.pages[slot][8:16] = packet["sequence"].to_bytes(8, "big")
                sender.sendto(json.dumps(packet).encode(), recording.receiver.getsockname())
        if case == "tail_drop":
            recording.pages["rank-1"][8:16] = (2).to_bytes(8, "big")
            with pytest.raises(ValueError):
                service.handle(collect)
            assert not (recording.folder / "result.json").exists()
        else:
            result = service.handle(collect)
            if case in ("model_elf", "elf_changed"):
                assert result.get("model_elf_sha256") == ("7" * 64 if case == "model_elf" else None)
            if with_vf:
                assert result["model_elf_sha256"] == "7" * 64 and result["aux_tcp_writes"] == []
                assert result.get("receiver_vf") == (original if case == "receiver_vf" else None)
            assert result["route"]["observed_marker"] == binding["acceptance_probe_id"]
            assert [rank["gpu_id"] for rank in result["ranks"]] == [7, 5]
            if case in ("content", "old_content_pin"):
                assert all(rank["received_content"]["state_bytes"] == 6 for rank in result["ranks"])
            assert json.loads((recording.folder / "result.json").read_text()) == result
            service.close()
            reopened = observer(root)
            if case == "published":
                assert not (public / scope["run_id"]).exists()
                assert (recording.folder / "claim.json").is_file()
            if case == "bad_claim":
                path = recording.folder / "claim.json"
                row = json.loads(path.read_text())
                row["scope"]["model_digest"] = "a" * 64
                publish(path, row)
            elif case == "corrupted_result":
                publish(recording.folder / "result.json", {})
            elif case == "no_commit":
                (recording.folder / "result.json").unlink()
            elif case == "lost":
                path = recording.folder / "capture.json"
                row = json.loads(path.read_text())
                row["watermarks"]["rank-1"]["lost"] = True
                publish(path, row)
            elif case == "wrong_generation":
                monkeypatch.setattr(pd_site_observer, "observe_runtime", lambda *_: {})
            elif case == "old_content_pin":
                from pilot_infra.pd_site_decode import LEGACY_CANDIDATE
                path = recording.folder / "capture.json"
                row = json.loads(path.read_text())
                row["source_sha256"] = LEGACY_CANDIDATE
                publish(path, row)
            if case in {"ok", "published", "content", "model_elf", "elf_changed"} or with_vf:
                assert reopened.handle(collect) == result
                with pytest.raises(ValueError):
                    reopened.handle({**collect, "body": {**collect["body"], "request_id": "a" * 32}})
                assert reopened.handle({**collect, "action": "close_observation", "body": {}}) == {"closed": True}
                with pytest.raises(ValueError):
                    reopened.handle(collect)
            else:
                with pytest.raises(ValueError):
                    reopened.handle(collect)
    finally:
        service.close()


@pytest.mark.skipif(sys.platform != "linux", reason="Linux socket ownership and real Docker mount-source checks")
@pytest.mark.parametrize("case", ["normal", "replaced", "partial"])
def test_published_files_match_docker_checks_and_only_original_names_are_reclaimed(capture, monkeypatch, case):
    from pilot_infra.pd_site_docker import _channel

    _, binding, _, _ = capture
    scope = binding["scope"]
    gid = os.getegid() or 65534
    with tempfile.TemporaryDirectory(prefix="pd-pub-") as tmp:
        state, transport = Path(tmp) / "state", Path(tmp) / "channel-root"
        state.mkdir(mode=0o700)
        transport.mkdir(mode=0o711)
        def reserve():
            return pd_site_capture.SiteDecodeCapture(state, scope, binding["acceptance_probe_id"], binding["lease_deadline"],
                                                     writer_gid=gid, channel_root=transport)
        if case == "partial":
            def fail_bind(*_):
                raise OSError("fixture bind failure")
            monkeypatch.setattr(pd_site_capture, "_bind", fail_bind)
            with pytest.raises(OSError, match="fixture"):
                reserve()
        else:
            with reserve() as recording:
                registration = {"root": str(transport), "observer_uid": os.geteuid(), "writer_gid": gid}
                assert _channel(registration, scope) == recording.channel_dir
                assert [p.name for p in recording.channel_dir.parent.iterdir()] == ["channel"]
                if case == "replaced":
                    socket_path = recording.socket_path
                    socket_path.unlink()
                    socket_path.write_bytes(b"replacement")
        assert (state / scope["run_id"] / "claim.json").is_file()
        if case == "replaced":
            assert list(recording.channel_dir.iterdir()) == [socket_path]
            assert socket_path.read_bytes() == b"replacement"
        else:
            assert not (transport / scope["run_id"]).exists()
        with pytest.raises(FileExistsError):
            reserve()


@pytest.mark.parametrize("case", ["matched", "gap", "rid", "second_route", "missing", "foreign_sender", "wrong_review", "wrong_slice_sources",
                                  "previous_slice", "previous_decode_replicas", "previous_slice_substituted", "previous_slice_unreviewed",
                                  "sender_vf", "vf_changed", "vf_wrong_review", "vf_without_prelaunch"])
def test_prefill_rpc_records_actual_route_and_rank_diagnostics_without_claiming_delivery(site, prefill_frames, monkeypatch, case):
    root, http, frozen, _, http_calls = site
    rank_binding, window, _ = prefill_frames
    scope, marker = frozen["scope"], frozen["acceptance_probe_id"]
    if case == "wrong_slice_sources":
        frozen["head_slice_sources"] = pd_site_prefill.SLICE_SOURCES
    previous_slice = case in {"previous_slice", "previous_decode_replicas", "previous_slice_substituted"}
    original_sources = pd_site_prefill.DECODE_REPLICA_SLICE_SOURCES if case == "previous_decode_replicas" else pd_site_prefill.ALIGNED_SLICE_SOURCES
    if previous_slice:
        frozen["head_slice_sources"] = original_sources
    pins = {k: scope[k] for k in ("image_digest", "model_digest", "node_identity")}
    manifest = {**pins, "schema_version": 1, "inspection_complete": True, "ranks": [
        {"rank": i, "gpu_id": gpu, "required_types": ["mamba"]} for i, gpu in enumerate(rank_binding["gpu_ids"])]}
    review = {"plan_digest": scope["plan_digest"], "nodes": [{**pins, "role": "prefill", "server_id": scope["server_id"],
              "executor_epoch": scope["executor_epoch"], "pd_state_manifest": manifest}]}
    with_vf = case in {"sender_vf", "vf_changed", "vf_wrong_review", "vf_without_prelaunch"}
    if with_vf:
        from pilot_infra.rdma_topology import sender_vf_profile
        from tests.test_pd_rdma_candidate import add_queue_path, native_call

        profile = {"namespace": {"name": "vf-test", "boot_id": BOOT, "device": 4, "inode": 102,
                                "hcas": {"mlx0": {"pci": "0000:42:00.3", "port": 1}}},
                   "verbs": {"mlx0": {"name": "uverbs0", "major_minor": "231:48"}}}
        frozen.update(native_elf_sha256="f" * 64, rdma_sender_vf=profile)
        original_vf = sender_vf_profile(profile)
        review["nodes"][0]["pd_site_binding"] = {"rdma_namespace_sha256": "0" * 64 if case == "vf_wrong_review" else original_vf["namespace_sha256"]}
        snapshots = iter([original_vf, {} if case == "vf_changed" else original_vf])
        monkeypatch.setattr(pd_site_capture, "observe_model_elf", lambda binding: "f" * 64)
        monkeypatch.setattr(pd_site_capture, "observe_sender_vf", lambda binding: next(snapshots))
    scope["review_digest"] = hashlib.sha256(json.dumps(review, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    http["scope"] = dict(scope)
    if case == "wrong_review":
        review["nodes"][0]["pd_state_manifest"]["ranks"][1]["required_types"] = []
    service = observer(root)
    (root / "captures").mkdir(mode=0o700)
    publish(root / "prefill-channel.json", {"writer_gid": None})
    monkeypatch.setattr(pd_site_capture, "_private_root", Path)
    monkeypatch.setattr(pd_site_capture, "_sync_directory", lambda _: None)
    identity, uid = rank_binding["engine_identity"], rank_binding["engine_uid"]
    role_pid, pids = 33, rank_binding["rank_pids"]
    watch = {"init_pid": 30, "role_pids": [role_pid, *pids]}
    monkeypatch.setattr(pd_site_capture, "observe_runtime", lambda *_: identity)
    monkeypatch.setattr(pd_site_observer, "observe_runtime", lambda w, _: identity if w == watch else frozen["router_identity"])
    def bind(path, _):
        receiver = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        receiver.bind(("127.0.0.1", 0))
        receiver.setblocking(False)
        path.touch()
        return receiver
    monkeypatch.setattr(pd_site_capture, "_bind", bind)
    monkeypatch.setattr(pd_site_capture, "read_engine_packet", lambda r: json.loads(r.recv(4096)))
    try:
        if case == "vf_without_prelaunch":
            install(root, frozen)
            with pytest.raises(ValueError, match="prelaunch"):
                service.store.register_from_site(scope["task_id"], scope["run_id"])
            return
        if previous_slice:
            _, before = prelaunch(root, frozen, "prefill")
            with monkeypatch.context() as previous:
                previous.setattr("pilot_infra.pd_site_observer_store.head_slice_sources", lambda _, *, aux_protocol=None: original_sources)
                service.store.capture_baseline(scope["task_id"], scope["run_id"])
            service.close()
            service = observer(root)
            assert service.handle(before)["state_sha256"] == frozen["baseline_sha256"]
        else:
            before = record_before(service, root, frozen)
        install(root, frozen)
        service.store.register_from_site(scope["task_id"], scope["run_id"])
        published = {"state": "ready", "health_status": 200, "image_digest": scope["image_digest"]}
        engine = {**published, "watch": watch, "netns": [4, 102], "identity": identity,
                  "gpu_ids": rank_binding["gpu_ids"], "model_digest": scope["model_digest"],
                  "capture": {"route_pid": role_pid, "rank_pids": pids, "engine_uid": uid, "parallel": {"tp": 2, "dp": 1, "pp": 1},
                              "loaded_sources": pd_site_prefill.RDMA_SOURCES if with_vf else pd_site_prefill.PREFILL_CANDIDATE, "review_scope": review}}
        if case in {"previous_slice", "previous_decode_replicas", "previous_slice_unreviewed"}:
            engine["capture"]["loaded_sources"] = original_sources
        elif case == "previous_slice_substituted":
            engine["capture"]["loaded_sources"] = pd_site_prefill.SLICE_SOURCES
        route = {**published, "watch": frozen["router_watch"], "netns": frozen["router_netns"],
                 "identity": frozen["router_identity"], "port": frozen["router_port"]}
        publish(root / "enrollments" / (scope["run_id"] + ".readiness.json"), measurement(scope, components={"engine": engine, "router": route}))
        poll = {**before, "action": "readiness", "body": {}}
        if case in ("wrong_review", "vf_wrong_review", "wrong_slice_sources", "previous_slice_substituted", "previous_slice_unreviewed"):
            with pytest.raises(ValueError, match="review|sender VF|head-slice sources|source identities"):
                service.handle(poll)
            assert not http_calls
            return
        assert service.handle(poll)["engine"]["state"] == "ready"
        recording = service._captures[scope["run_id"]]
        assert {f.name for f in recording.channel_dir.iterdir()} == {"events.sock", "route", *(f"rank-{i}" for i in range(8))}
        collect = {**before, "action": "collect", "body": {"request_id": marker, "engine_identity": identity}}
        with pytest.raises(ValueError, match="completed"):
            service.handle(collect)
        assert service.handle(http)["request_id"] == marker and len(http_calls) == 1
        read = {**collect, "action": "read_collection"}
        with pytest.raises(ValueError, match="no sealed"):
            service.handle(read)
        assert not recording.closed and not (recording.folder / "diagnostic.json").exists()
        route_event = {"seq": 0, "kind": "route", "room": 71, "path": "/v1/chat/completions", "marker": marker}
        packets = [{"pid": role_pid, "uid": uid, "event": route_event}]
        for i, pid in enumerate(pids):
            if case == "missing" and i:
                continue
            facts = next(p["event"] for p in window["packets"] if p["pid"] == pid)
            packets.append({"pid": pid, "uid": uid, "event": {**facts, "seq": 1, "kind": "request_binding",
                           "rid": "foreign" if case == "rid" and i else "observed-rid", "fake": False}})
        if with_vf:
            for rank, pid in enumerate(pids):
                frames = []
                for packet in (p for p in window["packets"] if p["pid"] == pid):
                    event = {**packet["event"]}
                    if event["kind"] == "batch_return":
                        event["block_count"] = 1
                        call = 1 + int(event["final"])
                        native = add_queue_path(native_call(event["submitted_bytes"], room=71, rank=rank, call=call, chain=6+call))
                        for part, segment in enumerate([native[:8], native[8:]]):
                            frames.append({**event, "kind": "native_writes", "call": call, "part": part, "parts": 2, "rows": segment})
                    frames.append(event)
                packets.extend({"pid": pid, "uid": uid, "event": {**event, "seq": i}} for i, event in enumerate(frames, 2))
        else:
            packets.extend(window["packets"])
        if case == "gap":
            del packets[-2]
        if case == "second_route":
            packets.append({"pid": role_pid, "uid": uid, "event": {**route_event, "seq": 1}})
        if case == "foreign_sender":
            packets[-1] = {**packets[-1], "uid": uid + 5}
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            for packet in packets:
                event = dict(packet["event"])
                seq = event.pop("seq") + (1 if packet["pid"] == role_pid else 0)
                slot = "route" if packet["pid"] == role_pid else f"rank-{pids.index(packet['pid'])}"
                recording.pages[slot][8:16] = seq.to_bytes(8, "big")
                sender.sendto(json.dumps({**packet, "sequence": seq, "event": event}).encode(), recording.receiver.getsockname())
        first = service.handle(collect)
        archived = json.loads((recording.folder / "diagnostic.json").read_text())
        assert archived["formal_acceptance"] is False
        assert first["diagnostic"]["diagnostic_sha256"] == observation_digest(archived)
        assert first["diagnostic"]["status"] == archived["status"]
        assert archived["producer_tail_verified"] is (case in ("matched", "rid", "second_route", "sender_vf", "vf_changed", "previous_slice", "previous_decode_replicas"))
        if case in ("matched", "sender_vf", "vf_changed", "previous_slice", "previous_decode_replicas"):
            if previous_slice:
                assert archived["source_sha256"] == original_sources
            if with_vf:
                assert first["diagnostic"].get("sender_vf") == (original_vf if case == "sender_vf" else None)
                assert first["diagnostic"]["model_elf_sha256"] == "f" * 64
                assert all(len(item["rdma_calls"]) == 2 for item in first["diagnostic"]["ranks"])
            assert archived["status"] == "observed" and archived["engine_request_id"] == "observed-rid"
            assert archived["packet_count"] == len(packets) and archived["diagnostic"]["bootstrap_room"] == 71
            assert all(r["complete_direct_kv"] for r in archived["diagnostic"]["rank_diagnostics"])
            assert "model_required_state_coverage" in archived["diagnostic"]["missing_evidence"]
        else:
            assert archived["status"] == "unconfirmed" and "diagnostic" not in archived
        assert not (recording.folder / "result.json").exists()
        assert service.handle(collect) == first
        service.close()
        reopened = observer(root)
        assert reopened.handle(collect) == first
        assert reopened.handle(read) == first
        with pytest.raises(ValueError):
            reopened.handle({**collect, "body": {**collect["body"], "request_id": "0" * 32}})
        if case == "matched":
            for name, key, different in [
                ("diagnostic.json", "engine_request_id", "changed"),
                ("claim.json", "scope", {**scope, "server_id": "other"}),
                ("diagnostic-seal.json", "gpu_ids", list(reversed(rank_binding["gpu_ids"]))),
            ]:
                path = recording.folder / name
                original = json.loads(path.read_bytes())
                publish(path, {**original, key: different})
                with pytest.raises(ValueError):
                    reopened.handle(collect)
                publish(path, original)
            path = recording.folder / "diagnostic-seal.json"
            seal = json.loads(path.read_bytes())
            path.unlink()
            with pytest.raises(ValueError, match="no sealed"):
                reopened.handle(collect)
            publish(path, seal)
            with monkeypatch.context() as changed:
                changed.setattr(pd_site_observer, "observe_runtime", lambda *_: {})
                with pytest.raises(ValueError, match="generation"):
                    reopened.handle(collect)
        assert reopened.handle({**collect, "action": "close_observation", "body": {}}) == {"closed": True}
        with pytest.raises(ValueError):
            reopened.handle(collect)
        with pytest.raises(ValueError):
            reopened.handle(read)
        assert len(http_calls) == 1
    finally:
        service.close()
