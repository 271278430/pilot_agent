"""Safety and recovery behavior; real S5000 builds have separate evidence."""

import base64
import hashlib
import json
import os
from types import SimpleNamespace

import pytest

from pilot_infra import build_worker as worker
from pilot_infra.build_service import BuildService, SSHWorkbench


def owned(tmp_path):
    identity = "a" * 32
    root = tmp_path / ("pilot-workbench-" + identity)
    root.mkdir()
    (root / "lease.json").write_text(json.dumps({"task_id": identity, "root": str(root)}))
    profile = {
        "image_digest": "sha256:" + "b" * 64,
        "python": "/usr/bin/python3",
        "steps": [],
        "timeout": 20,
    }
    worker.perform(
        "prepare",
        root,
        identity,
        {"profile": profile, "files": {"engine/core.py": "value=1\n"}, "checks": {}},
    )
    return root, identity, profile


def test_remote_path_uses_posix_syntax_even_from_windows(tmp_path):
    remote = SSHWorkbench(tmp_path, {"remote_base": "/data"}, "a" * 32)
    assert remote.directory == "/data/pilot-workbench-" + "a" * 32
    assert "\\" not in remote.directory


def test_guest_cannot_mount_host_control_or_gpu_devices(tmp_path):
    root, identity, profile = owned(tmp_path)
    args = worker.container_args(root, identity, "c" * 32, profile, root / "jobs/work")
    assert "--device" not in args and "--gpus" not in args and "--privileged" not in args
    assert args[args.index("--network") + 1] == "none"
    mounts = [args[i + 1] for i, value in enumerate(args) if value == "-v"]
    assert len(mounts) == 2
    assert mounts[1].endswith(":/checks:ro")
    assert not any("lease.json" in m or ":/host" in m for m in mounts)
    assert args[args.index("--runtime") + 1] == "runc"


@pytest.mark.parametrize(("platform", "protocol"), [("cuda", "pilot-rmsnorm-cuda-bf16-v1"), ("musa", "pilot-rmsnorm-musa-bf16-v1")])
def test_operator_worker_records_admitted_device_and_halts_on_changed_gpu(tmp_path, monkeypatch, platform, protocol):
    root, identity, profile = owned(tmp_path)
    uuid = 'GPU-' + 'a' * 36 if platform == "cuda" else "0000:02:00.0"
    if platform == "musa":
        def bindings(ids, templates, *, expected_pci):
            assert ids == [3] and expected_pci == {3: uuid}
            return {"groups": [], "devices": ["/dev/mtgpu.3"], "visible_ids": ["3"]}
        monkeypatch.setattr(worker, "musa_device_bindings", bindings)
    profile.update(kind='operator', platform=platform, gpu_ids=[3], gpu_uuids=[uuid])
    (root / 'profile.json').write_text(json.dumps(profile), encoding='utf-8')
    worker.perform('freeze', root, identity, {'candidate_id': 'c1'})
    launches = []

    def docker(argv, **kwargs):
        launches.append(argv)
        step = {"stage": "operator_validation", "stdout": json.dumps({"protocol": protocol}), "exit_code": 0}
        return SimpleNamespace(returncode=0, stdout=json.dumps({"passed": True, "steps": [step]}), stderr="")

    monkeypatch.setattr(worker, 'docker_run', docker)
    device = {'index': 3, 'uuid': uuid, 'driver': 'fixture-version'}
    request = {'candidate_id': 'c1', 'operation_id': 'c' * 32, 'observed_devices': [device]}
    result = worker.perform('run', root, identity, request)
    assert result['business_evidence'] == {"protocol": protocol}
    assert result['benchmark_environment'] == {'image_digest': profile['image_digest'], 'platform': platform,
                                                'gpu_id': 3, 'device': uuid, 'driver': 'fixture-version'}
    assert worker.perform('inspect', root, identity, {'operation_id': request['operation_id']}) == result
    request.update(operation_id='d' * 32, observed_devices=[{**device, 'uuid': 'different'}])
    assert worker.perform('run', root, identity, request)['status'] == 'failed'
    assert len(launches) == 1


@pytest.mark.parametrize(
    "relative", ["../lease.json", "/etc/passwd", "C:\\data\\secret", "../checks/verify.py"]
)
def test_source_edit_cannot_escape_into_host_or_checks(tmp_path, relative):
    root, identity, _ = owned(tmp_path)
    before = (root / "lease.json").read_bytes()
    with pytest.raises(ValueError):
        worker.perform(
            "write", root, identity, {"path": relative, "content": "bad", "expected_sha256": None}
        )
    assert (root / "lease.json").read_bytes() == before


def test_stale_hash_does_not_overwrite_and_frozen_copy_survives_edit(tmp_path):
    root, identity, _ = owned(tmp_path)
    first = worker.perform("read", root, identity, {"path": "engine/core.py"})
    worker.perform("freeze", root, identity, {"candidate_id": "c1"})
    worker.perform(
        "write",
        root,
        identity,
        {"path": "engine/core.py", "content": "value=2\n", "expected_sha256": first["sha256"]},
    )
    with pytest.raises(ValueError, match="Source changed"):
        worker.perform(
            "write",
            root,
            identity,
            {"path": "engine/core.py", "content": "value=3\n", "expected_sha256": first["sha256"]},
        )
    assert (root / "candidates/c1/source/engine/core.py").read_text() == "value=1\n"
    assert (root / "source/engine/core.py").read_text() == "value=2\n"


def test_hardlink_cannot_enter_candidate(tmp_path):
    root, identity, _ = owned(tmp_path)
    external = tmp_path / "external.py"
    external.write_text("private=1")
    os.link(external, root / "source/linked.py")
    with pytest.raises(ValueError, match="hardlink"):
        worker.perform("freeze", root, identity, {"candidate_id": "c1"})


def test_cleanup_requires_ownership_and_preserves_neighbour(tmp_path):
    root, identity, _ = owned(tmp_path)
    neighbour = tmp_path / "unrelated"
    neighbour.mkdir()
    (neighbour / "original").write_text("keep")
    (root / "lease.json").write_text("{}")
    with pytest.raises(ValueError, match="ownership"):
        worker.perform("cleanup", root, identity, {})
    assert root.exists()
    (root / "lease.json").write_text(json.dumps({"task_id": identity, "root": str(root)}))
    assert worker.perform("cleanup", root, identity, {})["restored"]
    assert (neighbour / "original").read_text() == "keep"


def test_cleanup_never_stops_container_with_wrong_label(monkeypatch):
    calls = []

    def run(argv, **kwargs):
        calls.append(argv)
        return SimpleNamespace(
            returncode=0,
            stdout=json.dumps([{"Config": {"Labels": {"pilot.workbench": "other"}}}]),
            stderr="",
        )

    monkeypatch.setattr(worker.subprocess, "run", run)
    with pytest.raises(ValueError, match="ownership"):
        worker.stop_owned("a" * 32, "b" * 32)
    assert len(calls) == 1 and calls[0][:2] == ["docker", "inspect"]


def test_daemon_failure_is_not_treated_as_container_absence(monkeypatch):
    monkeypatch.setattr(
        worker.subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(
            returncode=1, stdout="", stderr="Cannot connect to Docker daemon"
        ),
    )
    with pytest.raises(ValueError, match="inspection unavailable"):
        worker.stop_owned("a" * 32, "b" * 32)


class FakeRemote:
    attempts = 0
    fail = False

    def __init__(self, *args):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def bootstrap(self):
        pass

    def call(self, action, args):
        if action == "prepare":
            return {"files": {"core.py": hashlib.sha256(b"original").hexdigest()}}
        if action == "freeze":
            return {
                "candidate_id": args["candidate_id"],
                "files": {"core.py": hashlib.sha256(b"original").hexdigest()},
            }
        if action == "read_candidate":
            return {
                "sha256": hashlib.sha256(b"original").hexdigest(),
                "bytes_total": 8,
                "content_base64": base64.b64encode(b"original"[args["offset"] :]).decode(),
            }
        if action == "run":
            type(self).attempts += 1
            if type(self).fail:
                raise TimeoutError("lost reply")
        if action == "cleanup":
            return {"restored": True}
        return {
            "status": "completed",
            "passed": True,
            "gpu_execution": False,
            "operation_id": args["operation_id"],
        }


def service(tmp_path):
    from pilot_infra.asset_service import AssetService
    from pilot_infra.resource_contracts import Authority
    from pilot_infra.resource_registry import ResourceRegistry

    local = tmp_path / ".local"
    local.mkdir(exist_ok=True)
    (local / "workbench-seeds").mkdir(exist_ok=True)
    (local / "workbench-seeds/seed.py").write_text("original")
    registry = ResourceRegistry(tmp_path)
    with registry.db() as db:
        db.execute(
            "INSERT INTO servers VALUES(?,?,?)",
            (
                "fixture-server",
                1,
                json.dumps(
                    {
                        "id": "fixture-server",
                        "label": "fixture",
                        "enabled": True,
                        "connection": {"transport": "local"},
                        "policy": Authority().model_dump(),
                        "policy_revision": 1,
                        "baseline_gpu_ids": [],
                    }
                ),
            ),
        )
    AssetService(tmp_path)
    with registry.db() as db:
        db.execute(
            "INSERT INTO fleet_executors VALUES(?,?)",
            (
                "fixture-server",
                json.dumps(
                    {
                        "server_id": "fixture-server",
                        "server_revision": 1,
                        "enabled": True,
                        "root": "/data/pilot-fixture",
                        "owner_namespace": "fixture",
                        "probe": {"worker_sha256": "f" * 64},
                    }
                ),
            ),
        )
    profile = {
        "id": "fixture",
        "label": "fixture",
        "server_id": "fixture-server",
        "image_digest": "sha256:" + "d" * 64,
        "python": "/usr/bin/python3",
        "timeout": 30,
        "steps": [{"stage": "test", "argv": ["python", "-V"], "timeout": 10}],
        "files": {"core.py": ".local/workbench-seeds/seed.py"},
        "checks": {},
    }
    (local / "workbench-profiles.json").write_text(json.dumps({"profiles": [profile]}))
    FakeRemote.attempts, FakeRemote.fail = 0, False
    return BuildService(tmp_path, remote_factory=FakeRemote)


def plan():
    return {
        "request_id": "reviewed-build-fixture",
        "title": "环境源码验证",
        "goal": "在隔离环境验证源码和构建",
        "profile_id": "fixture",
    }


def test_draft_cannot_build_and_wrong_root_cannot_edit(tmp_path):
    s = service(tmp_path)
    t = s.create(plan(), "root-one")
    with pytest.raises(ValueError, match="not prepared"):
        s.freeze(t["id"])
    with pytest.raises(ValueError, match="another root"):
        s.tool(
            "workbench_write",
            "root-two",
            "repo-expert",
            {"task_id": t["id"], "path": "core.py", "content": "bad"},
        )
    assert FakeRemote.attempts == 0


@pytest.mark.pilot_scenario("resource_selection", workflow="asset_lifecycle")
def test_owner_retires_reviewed_recipe_after_cleanup_and_keeps_frozen_results(tmp_path, capsys):
    from pilot_host.bridge import HostDomain
    from pilot_host.business_cli import main
    from pilot_infra.usage_guide import current_guide

    builds = service(tmp_path)
    host = HostDomain(tmp_path)
    legacy = tmp_path / ".local/workbench-profiles.json"
    initial = legacy.read_bytes()
    profile = builds.catalog()["profiles"][0]
    review = {"profile_id": profile["id"], "expected_revision": profile["revision"], "expected_digest": profile["profile_digest"]}
    task = builds.bind(builds.create(plan())["id"], "review-root")
    for action in ("draft", "prepared"):
        if action == "prepared":
            builds.prepare(task["id"])
        with pytest.raises(ValueError, match="先清理"):
            host.call("infra-workbench-retire-profile", role="owner", arguments=review)
    builds.freeze(task["id"])
    builds.run({"task_id": task["id"], "request_id": "checked-candidate", "candidate_id": "c1"})
    restored = builds.cleanup(task["id"])
    original = builds.execution_snapshot(restored)
    bundle = builds.export_source({"task_id": task["id"], "candidate_id": "c1"}, downloading=True)
    with pytest.raises(ValueError, match="owner"):
        host.call("infra-workbench-retire-profile", role="infra-lead", arguments=review)
    for changes in ({"expected_digest": "a" * 64}, {"expected_revision": 1}, {"profile_id": "another"}):
        with pytest.raises(ValueError, match="版本或摘要"):
            builds.retire_profile({**review, **changes})
    reviewed = tmp_path / "retire.json"
    reviewed.write_text(json.dumps(review))
    main(["--root", str(tmp_path), "software", "retire-profile", "--file", str(reviewed)])
    receipt = json.loads(capsys.readouterr().out)
    assert receipt["retired"] and receipt["revision"] == 1
    assert host.call("infra-workbench-retire-profile", role="owner", arguments=review) == receipt
    assert legacy.read_bytes() == initial and builds.catalog()["profiles"] == []
    assert current_guide(SimpleNamespace(root=tmp_path, assets=SimpleNamespace(read=lambda: {})))["configuration"]["cpu_executors"] == 0
    assert builds.execution_snapshot(restored) == original and builds.task(task["id"]) == restored
    assert builds.export_source({"task_id": task["id"], "candidate_id": "c1"}, downloading=True) == bundle
    assert builds.create(plan(), "review-root") == restored
    assert builds.create(plan()) == restored
    with pytest.raises(ValueError, match="identity changed"):
        builds.create(plan(), "foreign-root")
    with pytest.raises(ValueError, match="not registered"):
        builds.create({**plan(), "request_id": "new-task-after-retirement"})


def test_reusing_retired_musa_recipe_id_cannot_apply_stale_writes(tmp_path):
    builds = service(tmp_path)
    recipe = {"id": "fixture", "label": "MUSA RMS", "server_id": "fixture-server",
              "image_digest": "sha256:" + "d" * 64, "template": "rmsnorm_musa"}
    def review():
        profile = builds.catalog()["profiles"][0]
        return {"profile_id": profile["id"], "expected_revision": profile["revision"], "expected_digest": profile["profile_digest"]}

    old = review()
    assert builds.save_profile({"recipe": recipe})["revision"] == 1
    with pytest.raises(ValueError, match="版本或摘要"):
        builds.retire_profile(old)
    current = review()
    receipt = builds.retire_profile(current)
    assert receipt["revision"] == 2 and builds.catalog()["profiles"] == []
    with pytest.raises(ValueError, match="版本冲突"):
        builds.save_profile({"recipe": recipe})
    assert builds.save_profile({"recipe": {**recipe, "label": "Second registration"}, "expected_revision": 2})["revision"] == 3
    with pytest.raises(ValueError, match="版本或摘要"):
        builds.retire_profile(current)
    assert builds.profile("fixture")["label"] == "Second registration"


def test_recipe_retirement_refuses_missing_frozen_materials_and_unreleased_resources(tmp_path):
    builds = service(tmp_path)
    profile = builds.catalog()["profiles"][0]
    review = {"profile_id": profile["id"], "expected_revision": profile["revision"], "expected_digest": profile["profile_digest"]}
    task = builds.cleanup(builds.create(plan())["id"])
    with builds.store.db() as db:
        db.execute("INSERT INTO locks(resource,task_id) VALUES(?,?)", ("test-reservation", task["id"]))
    with pytest.raises(ValueError, match="先清理"):
        builds.retire_profile(review)
    builds.store.release(task["id"])
    path = tmp_path / ".local/build-executors" / (task["id"] + ".json")
    snapshot = json.loads(path.read_bytes())
    path.write_text(json.dumps({**snapshot, "materials": {}}))
    with pytest.raises(ValueError, match="冻结材料"):
        builds.retire_profile(review)
    assert builds.catalog()["profiles"] == [profile]


def test_workbench_create_rechecks_recipe_after_its_registration_changes(tmp_path, monkeypatch):
    builds = service(tmp_path)
    profile = builds.catalog()["profiles"][0]
    review = {"profile_id": profile["id"], "expected_revision": profile["revision"], "expected_digest": profile["profile_digest"]}
    original = builds.profile

    def replaced_after_read(profile_id):
        selected = original(profile_id)
        monkeypatch.setattr(builds, "profile", original)
        receipt = builds.retire_profile(review)
        builds.save_profile({"expected_revision": receipt["revision"], "recipe": {**selected, "label": "Second registration"}})
        return selected

    monkeypatch.setattr(builds, "profile", replaced_after_read)
    with pytest.raises(ValueError, match="版本或摘要"):
        builds.create(plan())
    assert builds.catalog()["tasks"] == []


def test_lost_reply_is_recovered_without_relaunch_and_receipt_is_idempotent(tmp_path):
    s = service(tmp_path)
    t = s.create(plan(), "root-one")
    s.prepare(t["id"])
    s.freeze(t["id"])
    request = {"task_id": t["id"], "candidate_id": "c1", "request_id": "same-operation"}
    FakeRemote.fail = True
    with pytest.raises(TimeoutError):
        s.run(request)
    assert s.task(t["id"])["status"] == "unknown"
    with pytest.raises(ValueError, match="unsettled"):
        s.run(request)
    assert FakeRemote.attempts == 1
    s.recover(t["id"])
    assert s.run(request)["passed"] and FakeRemote.attempts == 1
    assert s.cleanup(t["id"])["restored"]
    assert s.task(t["id"])["results"]


def test_same_root_cannot_silently_acquire_a_second_build(tmp_path):
    s = service(tmp_path)
    s.create(plan(), "root-one")
    with pytest.raises(ValueError, match="already has"):
        s.create({**plan(), "request_id": "another-request"}, "root-one")


def test_only_one_observer_of_a_build_draft_can_prepare_it(tmp_path, monkeypatch):
    from pilot_infra.asset_service import AssetService

    first = service(tmp_path)
    task_id = first.create(plan())["id"]
    second = BuildService(tmp_path, remote_factory=FakeRemote)
    assets = AssetService(tmp_path)
    read = first.task
    bootstraps = []

    def interleave(task_id):
        original = read(task_id)
        assert second.prepare(task_id)["status"] == "prepared"
        return original

    def bootstrap(remote):
        assert second.task(task_id)["status"] == "preparing"
        with pytest.raises(ValueError, match="未结算"):
            assets.cleanup_executor({"server_id": "fixture-server"})
        bootstraps.append(task_id)

    monkeypatch.setattr(first, "task", interleave)
    monkeypatch.setattr(FakeRemote, "bootstrap", bootstrap)
    with pytest.raises(ValueError, match="unstarted reviewed draft"):
        first.prepare(task_id)
    assert bootstraps == [task_id]
    assert second.task(task_id)["status"] == "prepared"


def interrupt_build_bootstrap(root, task_id, channel):
    class PendingRemote(FakeRemote):
        def bootstrap(self):
            channel.send("bootstrap")
            channel.recv()
            os._exit(42)

    BuildService(root, remote_factory=PendingRemote).prepare(task_id)


def test_cleanup_waits_for_live_bootstrap_and_recovers_after_process_exit(tmp_path):
    from multiprocessing import get_context

    builds = service(tmp_path)
    task_id = builds.create(plan())["id"]
    processes = get_context("spawn")
    host, worker = processes.Pipe()
    process = processes.Process(target=interrupt_build_bootstrap, args=(tmp_path, task_id, worker))
    process.start()
    worker.close()
    try:
        assert host.poll(30) and host.recv() == "bootstrap"
        with pytest.raises(ValueError, match="Workspace preparation or cleanup is in progress"):
            builds.cleanup(task_id)
        host.send("exit")
        process.join(15)
        assert process.exitcode == 42
        assert builds.task(task_id)["status"] == "preparing"
        assert builds.cleanup(task_id)["restored"]
    finally:
        if process.is_alive():
            process.terminate()
        process.join(10)
        host.close()


@pytest.mark.parametrize("change", ["disabled", "replaced"])
def test_build_prepare_refuses_executor_changes_after_review(tmp_path, monkeypatch, change):
    from pilot_infra.asset_service import AssetService

    builds = service(tmp_path)
    task_id = builds.create(plan())["id"]
    assets = AssetService(tmp_path)
    original = assets.executor("fixture-server")
    if change == "disabled":
        assets.configure_executor({"server_id": "fixture-server", "expected_revision": 1,
                                   "root": original["root"], "enabled": False})
    else:
        with assets.registry.db() as db:
            db.execute("UPDATE fleet_executors SET data=? WHERE server_id=?",
                       (json.dumps({**original, "checked_at": 42}), "fixture-server"))
    monkeypatch.setattr(FakeRemote, "bootstrap", lambda _: pytest.fail("unexpected remote bootstrap"))
    with pytest.raises(ValueError, match="执行器"):
        builds.prepare(task_id)
    assert builds.task(task_id)["status"] == "draft"
    assert builds.cleanup(task_id)["restored"]


def test_partial_read_and_unique_patch_preserve_other_engine_text(tmp_path):
    root, identity, _ = owned(tmp_path)
    source = root / "source/engine/core.py"
    source.write_bytes(b"header=0\nvalue=1\nfooter=9\n")
    read = worker.perform(
        "read", root, identity, {"path": "engine/core.py", "start_line": 2, "max_lines": 1}
    )
    assert read["content"] == "value=1\n" and read["total_lines"] == 3
    request = {
        "path": "engine/core.py",
        "expected_sha256": read["sha256"],
        "old_text": "value=1",
        "new_text": "value=2",
    }
    worker.perform("patch", root, identity, request)
    assert source.read_text() == "header=0\nvalue=2\nfooter=9\n"
    with pytest.raises(ValueError, match="Source changed"):
        worker.perform("patch", root, identity, request)
    request.update(
        expected_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
        old_text="=",
        new_text="bad",
    )
    with pytest.raises(ValueError, match="exactly one"):
        worker.perform("patch", root, identity, request)
    assert "bad" not in source.read_text()


def test_reviewed_executor_and_materials_survive_registry_changes(tmp_path):
    s = service(tmp_path)
    t = s.create(plan(), "root-one")
    (tmp_path / ".local/workbench-profiles.json").write_text('{"profiles":[]}')
    (tmp_path / ".local/workbench-seeds/seed.py").write_text("changed after review")
    snapshot = json.loads((tmp_path / ".local/build-executors" / (t["id"] + ".json")).read_text())
    assert snapshot["materials"]["files"]["core.py"] == "original"
    scope = s.task(t["id"])["execution_scope"]
    assert scope["directory"] == "/data/pilot-fixture/workspaces/pilot-workbench-" + t["id"]
    assert scope["gpu_ids"] == [] and scope["platform"] == "cpu"
    assert scope["cpu_cores"] == 1 and scope["memory_gib"] == 2
    assert scope["image_digest"] == snapshot["profile"]["image_digest"]
    assert not {"credential_ref", "server", "executor"}.intersection(scope)
    assert s.remote(t) is not None
    s.prepare(t["id"])
    assert s.cleanup(t["id"])["restored"]


def test_cuda_bf16_recipe_freezes_registered_shape_on_the_approved_task(tmp_path):
    from pilot_infra.build_contracts import RecipeSave

    domain = service(tmp_path)
    recipe = {"id": "bf16-rms", "label": "CUDA BF16 RMS", "server_id": "fixture-server",
              "image_digest": "sha256:" + "d" * 64, "template": "rmsnorm_bf16_cuda"}
    assert RecipeSave(recipe=recipe).recipe.benchmark_shape == [2048, 4096]
    request = {**plan(), "profile_id": recipe["id"], "gpu_ids": [1]}
    for invalid in ([0, 512], [True, 64], [4, 16385], [8193, 64], [2048, 8192], [64]):
        with pytest.raises(ValueError):
            domain.save_profile({"recipe": {**recipe, "benchmark_shape": invalid}})
    with pytest.raises(ValueError):
        domain.save_profile({"recipe": {**recipe, "template": "rmsnorm_torch", "benchmark_shape": [1, 32]}})
    domain.save_profile({"recipe": {**recipe, "benchmark_shape": [128, 2048]}})
    with pytest.raises(ValueError, match="RMSNorm"):
        domain.create({**request, "gpu_ids": [1, 2]})
    task = domain.create(request)
    domain.save_profile({"expected_revision": 1, "recipe": {**recipe, "benchmark_shape": [1, 32]}})
    snapshot = json.loads((tmp_path / ".local/build-executors" / (task["id"] + ".json")).read_text())
    assert snapshot["materials"]["profile"]["steps"][0]["argv"][-2:] == ["128", "2048"]
    assert domain.task(task["id"])["benchmark_shape"] == [128, 2048]
    registered = next(p for p in domain.catalog()["profiles"] if p["id"] == recipe["id"])
    assert registered["benchmark_shape"] == [1, 32]


def test_swiglu_recipe_uses_the_registered_module_and_preserves_other_invocations(tmp_path):
    import ast
    import hashlib
    from types import SimpleNamespace

    from pilot_infra.software_templates import SWIGLU, SWIGLU_MODULE, swiglu_module

    domain = service(tmp_path)
    recipe = {"id": "activation", "label": "CUDA BF16 SwiGLU", "server_id": "fixture-server",
              "image_digest": "sha256:" + "d" * 64, "template": SWIGLU, "benchmark_shape": [64, 2048]}
    with pytest.raises(ValueError, match="16"):
        domain.save_profile({"recipe": {**recipe, "benchmark_shape": [64, 2050]}})
    saved = domain.save_profile({"recipe": recipe})
    standalone = domain.materials(saved)
    assert "def run(x)" in standalone["files"]["kernel.py"] and standalone["profile"]["steps"][0]["argv"][-2:] == ["64", "2048"]
    old = "from sgl_kernel import silu_and_mul\n\nclass SiluAndMul:\n    def forward_cuda(self, x):\n        return silu_and_mul(x)\n"
    directory = tmp_path / ".local/operator-modules/prepared"
    registered = {"id": "prepared", "module": SWIGLU_MODULE, "server_id": recipe["server_id"], "image_digest": recipe["image_digest"],
                  "backend": "sglang-node-module", "version": "0.5.17", "baseline_sha256": hashlib.sha256(old.encode()).hexdigest()}
    path = directory / "source" / SWIGLU_MODULE
    path.parent.mkdir(parents=True)
    path.write_bytes(old.encode())
    (directory / "profile.json").write_text(json.dumps(registered))
    prepared = domain.materials(saved)["files"]["kernel.py"]
    assert prepared == swiglu_module(old, [64, 2048])
    module = ast.parse(prepared)
    module.body = [part for part in module.body if isinstance(part, ast.ClassDef)]
    torch = SimpleNamespace(bfloat16="bf16", version=SimpleNamespace(cuda="12.4", hip=None),
                            cuda=SimpleNamespace(get_device_capability=lambda device: device.capability))
    bindings = {"torch": torch, "silu_and_mul": lambda x: "original", "run": lambda x: "candidate"}
    exec(compile(module, SWIGLU_MODULE, "exec"), bindings)
    for device, dtype, shape, contiguous, expected in [
        ("cuda", "bf16", (64, 2048), True, "candidate"), ("cuda", "bf16", (32, 2048), True, "original"),
        ("cuda", "fp16", (64, 2048), True, "original"), ("cuda", "bf16", (64, 2048), False, "original"),
        ("cpu", "bf16", (64, 2048), True, "original")]:
        x = SimpleNamespace(device=SimpleNamespace(type=device, capability=(8, 0)), dtype=dtype, shape=shape,
                            is_contiguous=lambda value=contiguous: value)
        assert bindings["SiluAndMul"]().forward_cuda(x) == expected
    x = SimpleNamespace(device=SimpleNamespace(type="cuda", capability=(7, 5)), dtype="bf16", shape=(64, 2048), is_contiguous=lambda: True)
    assert bindings["SiluAndMul"]().forward_cuda(x) == "original"
    with pytest.raises(ValueError, match="Unsupported"):
        swiglu_module(old.replace("forward_cuda", "forward_native"), [64, 2048])
    with pytest.raises(ValueError, match="verify"):
        swiglu_module(old.replace("silu_and_mul(x)", "silu_and_mul(x * 2)"), [64, 2048])
    path.write_bytes((old + "\n").encode())
    with pytest.raises(ValueError, match="source changed"):
        domain.materials(saved)


@pytest.mark.parametrize("template", ["rmsnorm_musa", "rmsnorm_bf16_musa"])
def test_musa_resource_limits_are_reviewed_and_not_silently_escalated(tmp_path, monkeypatch, template):
    from pilot_infra.resource_contracts import Authority
    from pilot_infra.resource_registry import ResourceRegistry

    s = service(tmp_path)
    s.save_profile({"recipe": {"id": "musa-rms", "label": "MUSA RMS",
        "server_id": "fixture-server", "image_digest": "sha256:" + "d" * 64,
        "template": template}})
    registry = ResourceRegistry(tmp_path)
    registry.policy({"server_id": "fixture-server", "expected_revision": 1,
        "policy": Authority(mode="review", approvable_gpu_ids=[1], max_memory_gib=2).model_dump()})
    request = {**plan(), "profile_id": "musa-rms", "gpu_ids": [1]}
    # Keep the executor registered for the current revision, as in a normal re-review.
    with registry.db() as db:
        executor = json.loads(db.execute("SELECT data FROM fleet_executors").fetchone()[0])
        executor["server_revision"] = 2
        db.execute("UPDATE fleet_executors SET data=?", (json.dumps(executor),))
    observation = {"accelerator_platform": "musa", "gpus": [{"index": 1, "uuid": "free", "free_mib": 8000}],
                   "gpu_processes": [], "gpu_processes_known": True}
    monkeypatch.setattr("pilot_infra.fleet_transport.FleetTransport",
                        lambda _: SimpleNamespace(transport=SimpleNamespace(observe=lambda _: observation)))
    recommendation = s.recommend({"profile_id": "musa-rms"})
    assert not recommendation["available"] and recommendation["limits"]["memory_gib"] == 4
    assert any("内存限额不足" in reason for reason in recommendation["reasons"])
    with pytest.raises(ValueError, match="内存限额不足"):
        s.create(request)
    with pytest.raises(ValueError, match='RMSNorm 基准需要选择一张卡'):
        s.create({**request, 'gpu_ids': [0, 1]})
    registry.policy({"server_id": "fixture-server", "expected_revision": 2,
        "policy": Authority(mode="review", approvable_gpu_ids=[1], max_memory_gib=4).model_dump()})
    with registry.db() as db:
        executor["server_revision"] = 3
        db.execute("UPDATE fleet_executors SET data=?", (json.dumps(executor),))
    task = s.create(request)
    snapshot = json.loads((tmp_path / ".local/build-executors" / (task["id"] + ".json")).read_text())
    assert snapshot["node_scope"]["limits"] == {"cpu_cores": 1, "memory_gib": 4}
    assert snapshot["materials"]["profile"]["memory_gib"] == 4
    assert task["execution_scope"]["memory_gib"] == 4


def test_workbench_container_enforces_frozen_limits(tmp_path):
    root, identity, profile = owned(tmp_path)
    profile.update(cpu_cores=1, memory_gib=4)
    args = worker.container_args(root, identity, "c" * 32, profile, root / "jobs/work")
    assert args[args.index("--memory") + 1] == args[args.index("--memory-swap") + 1] == "4g"
    for invalid in (True, 8, -1):
        with pytest.raises(ValueError, match="resource limits"):
            worker.container_args(root, identity, "c" * 32, {**profile, "memory_gib": invalid}, root / "jobs/work")


def test_workbench_rechecks_authorization_and_material_limits(tmp_path, monkeypatch):
    from pilot_infra.registered_workbench import RegisteredWorkbench
    from pilot_infra.resource_contracts import Authority

    server = {"id": "node", "revision": 1, "enabled": True,
              "policy": Authority(mode="review", max_memory_gib=2).model_dump()}
    scope = {"server": server, "executor": {"root": "/data/pilot"}, "gpu_ids": [],
             "limits": {"cpu_cores": 1, "memory_gib": 4}}
    remote = RegisteredWorkbench(tmp_path, {"node_scope": scope, "template": "rmsnorm_musa",
                                             "timeout": 30}, "a" * 32)
    monkeypatch.setattr("pilot_infra.registered_workbench.ResourceRegistry",
                        lambda _: SimpleNamespace(get=lambda _id: server))
    with pytest.raises(ValueError, match="内存限额不足"):
        remote.admit()
    server["policy"]["max_memory_gib"] = 4
    assert remote.admit() == []
    with pytest.raises(ValueError, match="资源限额不一致"):
        remote.call("prepare", {"profile": {"cpu_cores": 1, "memory_gib": 2}})
    for bad in ({"cpu_cores": 1}, {"cpu_cores": True, "memory_gib": 4}):
        with pytest.raises(ValueError, match="资源限额不一致"):
            remote.call("prepare", {"profile": bad})
    scope.pop("limits")
    with pytest.raises(ValueError, match="重新审阅"):
        remote.admit()


def test_old_tasks_derive_scope_from_original_snapshot_without_rewriting_history(tmp_path):
    s = service(tmp_path)
    t = s.create(plan(), "root-one")
    with s.store.db() as db:
        stored = json.loads(
            db.execute("SELECT data FROM build_tasks WHERE id=?", (t["id"],)).fetchone()[0]
        )
        stored.pop("pipeline_stages")
        db.execute("UPDATE build_tasks SET data=? WHERE id=?", (json.dumps(stored), t["id"]))
    assert s.task(t["id"])["validation"]["expected_stages"] == ["test"]
    with s.store.db() as db:
        assert "pipeline_stages" not in json.loads(
            db.execute("SELECT data FROM build_tasks WHERE id=?", (t["id"],)).fetchone()[0]
        )


def test_late_build_receipt_cannot_reopen_a_cleaned_workspace(tmp_path):
    s = service(tmp_path)
    t = s.create(plan(), "root-one")
    s.prepare(t["id"])
    s.freeze(t["id"])
    result = s.run({"task_id": t["id"], "candidate_id": "c1", "request_id": "late-build-receipt"})
    s.cleanup(t["id"])
    s.settle(t["id"], result["operation_id"], result)
    assert s.task(t["id"])["status"] == "restored"
    assert len(s.task(t["id"])["results"]) == 1
    with pytest.raises(ValueError, match="not prepared"):
        s.freeze(t["id"])


def test_old_build_recovery_cannot_settle_the_next_gpu_operation(tmp_path):
    builds = service(tmp_path)
    tid = builds.create(plan())["id"]
    builds.prepare(tid)
    builds.freeze(tid)
    request = {"task_id": tid, "candidate_id": "c1", "request_id": "first-build"}
    first = builds.run(request)
    FakeRemote.fail = True
    with pytest.raises(TimeoutError):
        builds.run({**request, "request_id": "second-build"})
    active = builds.task(tid)["active_operation"]
    with builds.store.db() as db:
        db.execute("INSERT INTO locks VALUES(?,?)", ("fixture:gpu:0", tid))
    builds.settle(tid, first["operation_id"], first)
    builds.settle(tid, first["operation_id"], {"operation_id": first["operation_id"], "status": "running"})
    assert builds.task(tid)["active_operation"] == active
    assert len(builds.task(tid)["results"]) == 1
    with builds.store.db() as db:
        assert db.execute("SELECT task_id FROM locks WHERE resource='fixture:gpu:0'").fetchone()[0] == tid
    with pytest.raises(ValueError, match="Unexpected build receipt"):
        builds.settle(tid, active, first)
    builds.recover(tid)
    with builds.store.db() as db:
        assert db.execute("SELECT 1 FROM locks WHERE task_id=?", (tid,)).fetchone() is None
