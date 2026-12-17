"""Local SQLite enrollment, real loopback HTTP and recovery of site observer evidence."""

import copy
import hashlib
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from pilot_infra.pd_site_observer_store import PDObserverStore
from tests.test_pd_site_probe import router as router

BOOT = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
BASELINE = b'{"containers":[],"listeners":[],"owned_workspaces":[]}'


def install(root, frozen, baseline=BASELINE):
    directory = root / "enrollments"
    first = directory / (frozen["scope"]["run_id"] + ".json")
    first.write_text(json.dumps(frozen), encoding="utf-8")
    first.chmod(0o600)
    second = first.with_suffix(".baseline")
    second.write_bytes(baseline)
    second.chmod(0o600)


@pytest.fixture
def site(tmp_path, router):
    request, frozen, _, _, mode, calls, _ = router
    root = tmp_path / "observer"
    root.mkdir(mode=0o700)
    (root / "enrollments").mkdir(mode=0o700)
    PDObserverStore(root, initialize=True)
    frozen.update(boot_id=BOOT, lease_deadline=time.time() + 60, baseline_sha256=hashlib.sha256(BASELINE).hexdigest())
    request["expires_at"] = time.time() + 30
    return root, request, frozen, mode, calls


def open_store(root):
    return PDObserverStore(root, boot_id=lambda: BOOT)


def register(store, frozen):
    return store.register_from_site(frozen["scope"]["task_id"], frozen["scope"]["run_id"])


def test_ordinary_probe_cannot_enroll_itself_and_original_baseline_is_checked(site):
    root, request, frozen, _, calls = site
    store = open_store(root)
    with pytest.raises(ValueError, match="namespace"):
        store.probe({**request, "enrollment": frozen})
    with pytest.raises(FileNotFoundError):
        register(store, frozen)
    install(root, frozen, b"different snapshot")
    with pytest.raises(ValueError, match="baseline"):
        register(store, frozen)
    assert store.lookup_run(frozen["scope"]["task_id"], frozen["scope"]["run_id"]) is None and not calls


def test_many_observers_make_exactly_one_http_request_and_retain_evidence(site):
    root, request, frozen, _, calls = site
    install(root, frozen)
    store = open_store(root)
    assert register(store, frozen)["probe_state"] == "unclaimed"
    def compete():
        try:
            return open_store(root).probe(copy.deepcopy(request))
        except ValueError as exc:
            assert "claimed" in str(exc)
            return None
    with ThreadPoolExecutor(max_workers=5) as pool:
        replies = list(pool.map(lambda _: compete(), range(8)))
    actual, = [r for r in replies if r]
    assert actual["output"] == "GREEN" and len(calls) == 1
    scope = frozen["scope"]
    restarted = open_store(root)
    assert register(restarted, frozen)["completion"] == actual
    restarted.fence(scope)
    restarted.fence(scope)
    restarted.retire(scope)
    restarted.retire(scope)
    history = open_store(root).record(scope)
    assert history["lifecycle"] == "retired" and history["probe_state"] == "completed"
    assert [e["kind"] for e in history["events"]] == ["enrolled", "claimed", "completed", "fenced", "retired"]
    assert history["enrollment"] == frozen and history["completion"] == actual
    for artifact in (root / "enrollments").iterdir():
        artifact.unlink()
    assert restarted.original_baseline(scope) == BASELINE
    with pytest.raises(ValueError):
        restarted.probe(request)
    assert len(calls) == 1


def test_http_failure_or_interrupted_claim_survives_reopen_without_resubmission(site):
    root, request, frozen, mode, calls = site
    install(root, frozen)
    store = open_store(root)
    register(store, frozen)
    mode["value"] = "answer"
    with pytest.raises(ValueError, match="short-answer"):
        store.probe(request)
    restarted = open_store(root)
    with pytest.raises(ValueError, match="claimed"):
        restarted.probe(request)
    scope = frozen["scope"]
    restarted.fence(scope)
    restarted.retire(scope)
    record = restarted.record(scope)
    assert record["probe_state"] == "unknown" and record["completion"] is None
    assert len(calls) == 1 and not restarted.claim_probe(scope, frozen["acceptance_probe_id"])
    changed = copy.deepcopy(frozen)
    changed["scope"]["run_id"] = "5" * 32
    changed["acceptance_probe_id"] = "6" * 32
    install(root, changed)
    with pytest.raises(ValueError, match="another run"):
        register(restarted, changed)


@pytest.mark.parametrize("field", ["run_id", "task_id", "review_digest", "node_identity", "executor_epoch",
                                    "model_digest", "image_digest", "server_id"])
def test_other_scope_cannot_claim_fence_retire_or_read_receipts(site, field):
    root, _, frozen, _, _ = site
    install(root, frozen)
    store = open_store(root)
    register(store, frozen)
    scope = dict(frozen["scope"])
    scope[field] = {"image_digest": "sha256:" + "5" * 64, "server_id": "other"}.get(field, "5" * len(scope[field]))
    assert not store.claim_probe(scope, frozen["acceptance_probe_id"])
    if field != "run_id":
        with pytest.raises(ValueError):
            store.fence(scope)
    with pytest.raises(ValueError):
        store.retire(scope)
    with pytest.raises(ValueError):
        store.record(scope)
    assert store.record(frozen["scope"])["lifecycle"] == "active"


def test_early_fence_rejects_even_later_trusted_enrollment(site):
    root, _, frozen, _, calls = site
    scope = frozen["scope"]
    store = open_store(root)
    store.fence(scope)
    install(root, frozen)
    with pytest.raises(ValueError, match="fenced"):
        register(open_store(root), frozen)
    store.retire(scope)
    with pytest.raises(ValueError, match="fenced"):
        register(open_store(root), frozen)
    assert store.record(scope)["enrollment"] is None and not calls


def test_missing_or_replaced_journal_cannot_make_a_spent_claim_new(site, tmp_path):
    root, _, frozen, _, _ = site
    store = open_store(root)
    install(root, frozen)
    register(store, frozen)
    assert store.claim_probe(frozen["scope"], frozen["acceptance_probe_id"])
    original = root / "original.sqlite3"
    store.database.rename(original)
    with pytest.raises(FileNotFoundError):
        PDObserverStore(root, initialize=True)
    assert not store.database.exists()
    other = tmp_path / "other"
    other.mkdir(mode=0o700)
    replacement = PDObserverStore(other, initialize=True)
    replacement.database.rename(store.database)
    with pytest.raises(ValueError, match="identity changed"):
        open_store(root)
    store.database.unlink()
    original.rename(store.database)
    assert not open_store(root).claim_probe(frozen["scope"], frozen["acceptance_probe_id"])


@pytest.mark.parametrize("change", ["router", "container", "generation", "watch", "model", "probe", "baseline", "deadline", "boot"])
def test_binding_cannot_be_replaced_after_registration(site, change):
    root, _, frozen, _, _ = site
    install(root, frozen)
    store = open_store(root)
    register(store, frozen)
    original = copy.deepcopy(frozen)
    data = BASELINE
    if change == "router":
        frozen["router_netns"][1] += 1
    elif change == "container":
        frozen["router_identity"]["container_id"] = "5" * 64
    elif change == "generation":
        frozen["router_identity"]["runtime_sha256"] = "5" * 64
    elif change == "watch":
        frozen["router_watch"]["role_pids"] += [frozen["router_watch"]["role_pids"][0]]
    elif change == "model":
        frozen["served_model_name"] = "other"
    elif change == "probe":
        frozen["acceptance_probe_id"] = "5" * 32
    elif change == "baseline":
        data = b"changed"
        frozen["baseline_sha256"] = hashlib.sha256(data).hexdigest()
    elif change == "deadline":
        frozen["lease_deadline"] += 120
    else:
        frozen["boot_id"] = "55555555-5555-5555-5555-555555555555"
    install(root, frozen, data)
    with pytest.raises(ValueError):
        register(store, frozen)
    assert store.record(frozen["scope"])["enrollment"] == original


def test_lease_or_boot_change_between_lookup_and_claim_blocks_dispatch(site):
    root, _, frozen, _, _ = site
    install(root, frozen)
    scope = frozen["scope"]
    store = open_store(root)
    register(store, frozen)
    assert store.lookup_run(scope["task_id"], scope["run_id"]) == frozen
    new_boot = PDObserverStore(root, boot_id=lambda: "other")
    expired = PDObserverStore(root, clock=lambda: frozen["lease_deadline"], boot_id=lambda: BOOT)
    for changed in (new_boot, expired):
        assert changed.lookup_run(scope["task_id"], scope["run_id"]) is None
        assert not changed.claim_probe(scope, frozen["acceptance_probe_id"])
    store.fence(scope)
    assert not store.claim_probe(scope, frozen["acceptance_probe_id"])


def test_process_exit_after_claim_preserves_unknown_across_processes(site):
    root, request, frozen, _, calls = site
    install(root, frozen)
    register(open_store(root), frozen)
    program = """import json, os, sys
from pilot_infra.pd_site_observer_store import PDObserverStore
f = json.load(sys.stdin)
s = PDObserverStore(sys.argv[1], boot_id=lambda: f["boot_id"])
os._exit(23 if s.claim_probe(f["scope"], f["acceptance_probe_id"]) else 24)
"""
    process = subprocess.run([sys.executable, "-c", program, str(root)], input=json.dumps(frozen),
                             text=True, capture_output=True, timeout=20)
    assert process.returncode == 23, process.stderr
    store = open_store(root)
    assert store.record(frozen["scope"])["probe_state"] == "unknown"
    with pytest.raises(ValueError, match="claimed"):
        store.probe(request)
    assert not calls


@pytest.mark.skipif(os.name != "posix", reason="Linux site ownership and mode bits")
def test_unsafe_local_enrollment_permissions_are_rejected(site):
    root, _, frozen, _, calls = site
    install(root, frozen)
    store = open_store(root)
    path = root / "enrollments" / (frozen["scope"]["run_id"] + ".json")
    path.chmod(0o666)
    with pytest.raises(ValueError, match="private"):
        register(store, frozen)
    path.chmod(0o600)
    original = path.with_suffix(".original")
    path.rename(original)
    path.symlink_to(original)
    with pytest.raises(ValueError, match="private"):
        register(store, frozen)
    assert not calls


def prelaunch(root, frozen, role):
    fields = ("scope", "acceptance_probe_id", "served_model_name", "lease_deadline", "boot_id", "site_netns", "baseline_sha256")
    before = {key: copy.deepcopy(frozen[key]) for key in fields}
    for key in ("native_elf_sha256", "rdma_sender_vf", "rdma_receiver_vf", "rdma_model", "head_slice_sources", "pd_aux_protocol", "pd_dp_protocol", "dp_capture_sources"):
        if key in frozen:
            before[key] = copy.deepcopy(frozen[key])
    before["scope"]["role"] = role
    if role == "prefill":
        before["router_port"] = frozen["router_port"]
    path = root / "enrollments" / (before["scope"]["run_id"] + ".before.json")
    path.write_text(json.dumps(before), encoding="utf-8")
    path.chmod(0o600)
    raw = root / "enrollments" / (before["scope"]["run_id"] + ".baseline")
    raw.write_bytes(BASELINE)
    raw.chmod(0o600)
    envelope = {"protocol": "pilot-pd-site-v1", "action": "baseline", "nonce": "5" * 32,
                "scope": before["scope"], "expires_at": time.time() + 10,
                "body": {"acceptance_probe_id": before["acceptance_probe_id"], "lease_deadline": before["lease_deadline"],
                         "served_model_name": before["served_model_name"], "node": {"role": role,
                             "server_id": before["scope"]["server_id"], "ports": {"router": frozen["router_port"]} if role == "prefill" else {}}}}
    for key in ("rdma_model", "head_slice_sources", "pd_aux_protocol", "pd_dp_protocol", "dp_capture_sources"):
        if key in before:
            envelope["body"][key] = copy.deepcopy(before[key])
    return before, envelope


@pytest.mark.parametrize("role", ["prefill", "decode"])
@pytest.mark.parametrize("protocol", [None, "source_rank_v1"])
def test_head_slice_baseline_binds_the_same_sources_on_both_sides(site, role, protocol):
    from pilot_infra.pd_site_protocol import head_slice_sources

    root, _, frozen, _, _ = site
    frozen["head_slice_sources"] = head_slice_sources(role, aux_protocol=protocol)
    if protocol:
        frozen["pd_aux_protocol"] = protocol
    before, request = prelaunch(root, frozen, role)
    scope = before["scope"]
    store = open_store(root)
    store.capture_baseline(scope["task_id"], scope["run_id"])
    assert store.baseline(request) == {"state_sha256": before["baseline_sha256"]}
    other = copy.deepcopy(request)
    if protocol:
        del other["body"]["pd_aux_protocol"]
    else:
        other["body"]["pd_aux_protocol"] = "source_rank_v1"
    with pytest.raises(ValueError, match="original enrollment"):
        store.baseline(other)
    request["body"]["head_slice_sources"] = head_slice_sources("decode" if role == "prefill" else "prefill")
    with pytest.raises(ValueError, match="original enrollment"):
        store.baseline(request)
    del request["body"]["head_slice_sources"]
    with pytest.raises(ValueError, match="original enrollment"):
        store.baseline(request)


@pytest.mark.parametrize("defect", [None, "other_grant", "missing_grant", "wrong_elf", "no_device"])
def test_managed_model_baseline_matches_original_grant_and_live_vf(site, defect):
    root, _, frozen, _, _ = site
    model = {"holder_profile_sha256": "4" * 64, "native_elf_sha256": "5" * 64, "sglang_package": "/opt/site/sglang"}
    vf = {"namespace": {"name": "assigned", "boot_id": frozen["boot_id"], "device": 50, "inode": 102,
                        "hcas": {"mlx0": {"pci": "0000:42:00.3", "port": 1}}},
          "verbs": {"mlx0": {"name": "uverbs0", "major_minor": "231:48"}}}
    frozen.update(rdma_model=model, native_elf_sha256="6" * 64 if defect == "wrong_elf" else model["native_elf_sha256"])
    if defect != "no_device":
        frozen["rdma_receiver_vf"] = vf
    before, request = prelaunch(root, frozen, "decode")
    scope = before["scope"]
    store = open_store(root)
    if defect in {"wrong_elf", "no_device"}:
        with pytest.raises(ValueError):
            store.capture_baseline(scope["task_id"], scope["run_id"])
        return
    store.capture_baseline(scope["task_id"], scope["run_id"])
    if defect is None:
        assert store.baseline(request) == {"state_sha256": before["baseline_sha256"]}
        return
    if defect == "missing_grant":
        del request["body"]["rdma_model"]
    else:
        request["body"]["rdma_model"]["holder_profile_sha256"] = "9" * 64
    with pytest.raises(ValueError, match="original enrollment"):
        store.baseline(request)


@pytest.mark.parametrize("role,version", [("prefill", "plain"), ("decode", "plain"), ("prefill", "previous"),
                                          ("prefill", "ranked"), ("decode", "ranked")])
def test_sampler_discovers_live_run_and_original_rpc_waits_for_independent_bytes(site, role, version, monkeypatch):
    from pilot_infra.pd_site_prefill import ALIGNED_SLICE_SOURCES
    from pilot_infra.pd_site_protocol import head_slice_sources

    root, _, frozen, _, calls = site
    if version == "previous":
        frozen["head_slice_sources"] = ALIGNED_SLICE_SOURCES
    if version == "ranked":
        frozen.update(pd_aux_protocol="source_rank_v1", head_slice_sources=head_slice_sources(role, aux_protocol="source_rank_v1"))
    before, request = prelaunch(root, frozen, role)
    scope = request["scope"]
    # Exercise opening an existing observer store from before the sampler mailbox existed.
    with open_store(root)._db(write=True) as db:
        db.execute("DROP TABLE baseline_requests")
    reader, sampler = open_store(root), open_store(root)
    with ThreadPoolExecutor(2) as pool:
        with monkeypatch.context() as previous:
            if version == "previous":
                with pytest.raises(ValueError, match="role sources"):
                    reader.baseline(request, await_sample=True)
                with pytest.raises(ValueError, match="original sampling request"):
                    sampler.capture_baseline(scope["task_id"], scope["run_id"])
                previous.setattr("pilot_infra.pd_site_observer_store.head_slice_sources", lambda _, *, aux_protocol=None: ALIGNED_SLICE_SOURCES)
            result = pool.submit(reader.baseline, request, await_sample=True)
            end = time.monotonic() + 3
            while not (pending := sampler.pending_baselines()) and time.monotonic() < end:
                time.sleep(0.01)
        assert len(pending) == 1 and not result.done()
        projected = {k: v for k, v in before.items() if k not in {"boot_id", "baseline_sha256", "site_netns"}}
        assert pending == [projected]
        if version == "ranked":
            old = dict(frozen, head_slice_sources=head_slice_sources(role))
            del old["pd_aux_protocol"]
            _, old_request = prelaunch(root, old, role)
            with pytest.raises(ValueError, match="pending Host request"):
                sampler.capture_baseline(scope["task_id"], scope["run_id"])
            with pytest.raises(ValueError, match="already bound"):
                sampler.baseline(old_request, await_sample=True)
            prelaunch(root, frozen, role)
        other = copy.deepcopy(request)
        other["body"]["acceptance_probe_id"] = "c" * 32
        with pytest.raises(ValueError, match="already bound"):
            sampler.baseline(other, await_sample=True)
        duplicate = pool.submit(open_store(root).baseline, copy.deepcopy(request), await_sample=True)
        capture = sampler.capture_baseline(scope["task_id"], scope["run_id"])
        assert result.result(timeout=3) == duplicate.result(timeout=3) == capture
    assert not open_store(root).pending_baselines() and not calls
    if version != "plain":
        assert open_store(root).capture_baseline(scope["task_id"], scope["run_id"]) == capture
        assert open_store(root).baseline(request, await_sample=True) == capture


def test_sampling_timeout_or_wrong_measurement_cannot_create_a_receipt(site, monkeypatch):
    root, _, frozen, _, _ = site
    _, request = prelaunch(root, frozen, "prefill")
    scope = request["scope"]
    now, ticks = time.time(), [100.0]
    waiting, resume = threading.Event(), threading.Event()
    def wait_at_poll(_):
        waiting.set()
        resume.wait(5)
    monkeypatch.setattr("pilot_infra.pd_site_observer_store.time", SimpleNamespace(monotonic=lambda: ticks[0], sleep=wait_at_poll))
    store = PDObserverStore(root, clock=lambda: now, boot_id=lambda: BOOT)
    wrong = copy.deepcopy(request)
    wrong["body"]["served_model_name"] = "different-model"
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(store.baseline, {**wrong, "expires_at": now + 10}, await_sample=True)
        try:
            assert waiting.wait(5) and store.pending_baselines()
            with pytest.raises(ValueError, match="differs"):
                store.capture_baseline(scope["task_id"], scope["run_id"])
            ticks[0] += 11
            prelaunch(root, {**frozen, "served_model_name": "different-model"}, "prefill")
            restarted = PDObserverStore(root, clock=lambda: now, boot_id=lambda: BOOT)
            assert restarted.pending_baselines() == [] and not future.done()
            with pytest.raises(ValueError, match="differs"):
                restarted.capture_baseline(scope["task_id"], scope["run_id"])
        finally:
            ticks[0] += 11
            resume.set()
        with pytest.raises(TimeoutError, match="in time"):
            future.result(timeout=2)
    assert store.pending_baselines() == []
    with pytest.raises(TimeoutError, match="in time"):
        restarted.baseline({**wrong, "expires_at": now + 20}, await_sample=True)
    with pytest.raises(ValueError, match="not available"):
        store.baseline(request)
    store.fence(scope)
    with pytest.raises(ValueError, match="not available"):
        store.baseline(request, await_sample=True)


def test_short_duplicate_baseline_wait_does_not_expire_the_original_request(site, monkeypatch):
    root, _, frozen, _, _ = site
    _, request = prelaunch(root, frozen, "prefill")
    scope = request["scope"]
    now, ticks = time.time(), [100.0]
    caller = threading.current_thread()
    def poll(interval):
        if threading.current_thread() is caller:
            ticks[0] += 3
        else:
            time.sleep(interval)
    monkeypatch.setattr("pilot_infra.pd_site_observer_store.time", SimpleNamespace(monotonic=lambda: ticks[0], sleep=poll))
    store = PDObserverStore(root, clock=lambda: now, boot_id=lambda: BOOT)
    with ThreadPoolExecutor(1) as pool:
        original = pool.submit(store.baseline, {**request, "expires_at": now + 10}, await_sample=True)
        try:
            end = time.monotonic() + 3
            while not store.pending_baselines() and time.monotonic() < end:
                time.sleep(0.01)
            assert len(store.pending_baselines()) == 1
            with pytest.raises(TimeoutError, match="in time"):
                store.baseline({**request, "expires_at": now + 2}, await_sample=True)
            assert len(store.pending_baselines()) == 1 and not original.done()
            captured = store.capture_baseline(scope["task_id"], scope["run_id"])
            assert original.result(timeout=3) == captured
        finally:
            ticks[0] += 20


def test_legacy_sampling_request_cannot_be_revived_by_another_run(site):
    root, _, frozen, _, _ = site
    _, request = prelaunch(root, frozen, "prefill")
    scope = request["scope"]
    store = open_store(root)
    binding = {"scope": scope, **{k: request["body"][k] for k in ("acceptance_probe_id", "served_model_name", "lease_deadline")},
               "router_port": frozen["router_port"]}
    with store._db(write=True) as db:
        db.execute("DROP TABLE baseline_requests")
        db.execute("CREATE TABLE baseline_requests(run_id TEXT PRIMARY KEY, binding TEXT NOT NULL, boot TEXT NOT NULL, expires REAL NOT NULL)")
        db.execute("INSERT INTO baseline_requests VALUES(?,?,?,?)", (scope["run_id"], json.dumps(binding), BOOT, time.time() + 30))
    store = open_store(root)
    assert not store.pending_baselines()
    other = {**frozen, "scope": {**scope, "run_id": "9" * 32}, "acceptance_probe_id": "8" * 32}
    _, new_request = prelaunch(root, other, "prefill")
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(store.baseline, new_request, await_sample=True)
        end = time.monotonic() + 3
        while not store.pending_baselines() and time.monotonic() < end:
            time.sleep(0.01)
        assert [row["scope"] for row in store.pending_baselines()] == [other["scope"]]
        with pytest.raises(ValueError, match="differs"):
            store.capture_baseline(scope["task_id"], scope["run_id"])
        assert store.capture_baseline(other["scope"]["task_id"], other["scope"]["run_id"]) == future.result(timeout=3)


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_prelaunch_capture_without_container_survives_restart_and_fence(site, role):
    root, _, frozen, _, calls = site
    before, request = prelaunch(root, frozen, role)
    scope = before["scope"]
    store = open_store(root)
    with pytest.raises(ValueError, match="not available"):
        store.baseline(request)
    def capture():
        return open_store(root).capture_baseline(scope["task_id"], scope["run_id"])
    with ThreadPoolExecutor(max_workers=4) as pool:
        receipts = list(pool.map(lambda _: capture(), range(4)))
    assert all(r == {"state_sha256": hashlib.sha256(BASELINE).hexdigest()} for r in receipts)
    assert open_store(root).baseline(request) == receipts[0]
    assert store.original_baseline(scope) == BASELINE and not calls
    record = store.record(scope)
    assert record["lifecycle"] == "baselined" and [e["kind"] for e in record["events"]] == ["baseline_recorded"]
    assert store.lookup_run(scope["task_id"], scope["run_id"]) is None
    store.fence(scope)
    store.retire(scope)
    assert store.original_baseline(scope) == BASELINE
    with pytest.raises(ValueError, match="not available"):
        store.baseline(request)
    with pytest.raises(ValueError, match="replace"):
        capture()


def test_prelaunch_prefill_upgrades_without_reopening_original_raw_file(site):
    root, request, frozen, _, calls = site
    before, baseline_rpc = prelaunch(root, frozen, "prefill")
    scope = before["scope"]
    store = open_store(root)
    install(root, frozen)
    with pytest.raises(ValueError, match="before enrolling"):
        register(store, frozen)
    store.capture_baseline(scope["task_id"], scope["run_id"])
    assert store.baseline(baseline_rpc)["state_sha256"] == before["baseline_sha256"]
    (root / "enrollments" / (scope["run_id"] + ".baseline")).unlink()
    assert register(open_store(root), frozen)["lifecycle"] == "active"
    assert store.probe(request)["output"] == "GREEN" and len(calls) == 1
    assert store.original_baseline(scope) == BASELINE
    assert [e["kind"] for e in store.record(scope)["events"]] == ["baseline_recorded", "enrolled", "claimed", "completed"]
    with pytest.raises(ValueError, match="not available"):
        store.baseline(baseline_rpc)


@pytest.mark.parametrize("field", ["scope", "acceptance_probe_id", "served_model_name", "router_port", "lease_deadline",
                                   "baseline_sha256", "head_slice_sources", "pd_aux_protocol"])
def test_post_start_router_cannot_replace_prelaunch_binding(site, field):
    from pilot_infra.pd_site_prefill import (
        ALIGNED_SLICE_SOURCES,
        RANKED_SLICE_SOURCES,
        SLICE_SOURCES,
    )

    root, _, frozen, _, _ = site
    if field in ("head_slice_sources", "pd_aux_protocol"):
        frozen["head_slice_sources"] = SLICE_SOURCES
    before, baseline_rpc = prelaunch(root, frozen, "prefill")
    scope = before["scope"]
    store = open_store(root)
    store.capture_baseline(scope["task_id"], scope["run_id"])
    changed = copy.deepcopy(frozen)
    if field == "scope":
        changed["scope"]["model_digest"] = "1" * 64
    elif field == "router_port":
        changed[field] = 12586 if frozen[field] != 12586 else 12587
    elif field == "lease_deadline":
        changed[field] += 60
    elif field == "head_slice_sources":
        changed[field] = ALIGNED_SLICE_SOURCES
    elif field == "pd_aux_protocol":
        changed.update(pd_aux_protocol="source_rank_v1", head_slice_sources=RANKED_SLICE_SOURCES)
    else:
        changed[field] = {"acceptance_probe_id": "1" * 32, "served_model_name": "other", "baseline_sha256": "1" * 64}[field]
    install(root, changed)
    with pytest.raises(ValueError, match="frozen prelaunch baseline"):
        register(store, changed)
    assert store.baseline(baseline_rpc) == {"state_sha256": before["baseline_sha256"]}
    assert store.original_baseline(scope) == BASELINE and store.record(scope)["lifecycle"] == "baselined"


def test_legacy_http_enrollment_cannot_be_backdated_into_prelaunch_receipt(site):
    root, _, frozen, _, _ = site
    store = open_store(root)
    install(root, frozen)
    assert register(store, frozen)["lifecycle"] == "active"
    before, request = prelaunch(root, frozen, "prefill")
    with pytest.raises(ValueError, match="replace"):
        store.capture_baseline(before["scope"]["task_id"], before["scope"]["run_id"])
    with pytest.raises(ValueError, match="not available"):
        store.baseline(request)


def test_baseline_reader_rejects_foreign_requests_and_corrupt_stored_bytes(site):
    root, _, frozen, _, _ = site
    before, request = prelaunch(root, frozen, "prefill")
    scope = before["scope"]
    store = open_store(root)
    store.capture_baseline(scope["task_id"], scope["run_id"])
    for section, field, value in (("scope", "review_digest", "1" * 64), ("body", "acceptance_probe_id", "1" * 32),
                                  ("body", "served_model_name", "other"), ("body", "lease_deadline", 1)):
        other = copy.deepcopy(request)
        other[section][field] = value
        with pytest.raises(ValueError):
            store.baseline(other)
    with store._db(write=True) as db:
        db.execute("UPDATE runs SET baseline=? WHERE run_id=?", (b"different bytes", scope["run_id"]))
    install(root, frozen)
    for check in (lambda: store.baseline(request), lambda: store.original_baseline(scope), lambda: register(store, frozen)):
        with pytest.raises(ValueError, match="baseline digest"):
            check()
    assert store.record(scope)["lifecycle"] == "baselined"
