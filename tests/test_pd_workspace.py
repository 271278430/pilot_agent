"""Owner audit of run-scoped container tmpfs and shared staging, including failure recovery."""

import json
import os
import stat
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from pilot_infra import pd_workspace as workspace
from pilot_infra.distributed_service import DistributedService
from pilot_infra.store import InfraStore, digest


def staged(tmp_path):
    root, model = tmp_path / "owner", tmp_path / "model"
    node, epoch, owner, run = "a" * 64, "b" * 32, "c" * 64, "d" * 32
    base = root / "pd-rehearsals" / run
    (base / "code").mkdir(parents=True)
    model.mkdir()
    (root / "pilot-executor.json").write_text(
        json.dumps({"executor_epoch": epoch, "owner_namespace": owner, "node_identity": node})
    )
    layout = {
        "executor_root": str(root),
        "base": str(base),
        "model": str(model),
        "owner_namespace": owner,
        "epoch": epoch,
        "root_device": root.stat().st_dev,
    }
    layout["objects"] = workspace.workspace_objects(layout, run, node)
    return base, {"run_id": run, "node_identity": node, "workspace": layout}


@pytest.mark.parametrize(
    "change,outcome",
    [
        ("none", "remaining"),
        ("absent", "path_absent"),
        ("replace_run", "identity_changed"),
        ("replace_parent", "identity_changed"),
        ("replace_model", "identity_changed"),
        ("model_overlap", "unconfirmed"),
        ("replaced_epoch", "unconfirmed"),
        ("concurrent", "changed_during_review"),
        ("container_reappears", "changed_during_review"),
        ("container_present", "unconfirmed"),
    ],
)
def test_fixed_read_only_program_detects_rebinding_and_races(tmp_path, change, outcome):
    base, request = staged(tmp_path)
    protected = base / "code" / "keep"
    protected.write_text("original")
    model = tmp_path / "model"
    (model / "weights").write_text("weights")
    if change == "absent":
        base.rename(base.with_name("saved"))
    elif change == "replace_run":
        base.rename(base.with_name("saved"))
        base.mkdir()
    elif change == "replace_parent":
        base.parent.rename(base.parent.with_name("saved-parent"))
        base.parent.mkdir()
    elif change == "replace_model":
        model.rename(model.with_name("saved-model"))
        model.mkdir()
    elif change == "model_overlap":
        request["workspace"]["model"] = str(base / "code")
    elif change == "replaced_epoch":
        request["workspace"]["epoch"] = "0" * 32

    namespace = {}
    exec(workspace.workspace_program().rsplit("print(json.dumps(", 1)[0], namespace)
    if os.scandir not in os.supports_fd:
        # The production program requires a Linux directory descriptor. Windows runs the same
        # observation contract with its test directory in place of that descriptor.
        def registered_entries(base, expected):
            row = base.stat()
            assert [row.st_dev, row.st_ino] == expected
            with os.scandir(base) as children:
                return namespace["count_entries"](children, row)

        namespace["registered_entries"] = registered_entries

    def refs(*_args):
        if change == "concurrent":
            (base / "new-while-scanning").touch()
        return {"holders": "none_observed", "mounts": "none_observed"}

    namespace["workspace_references"] = refs
    inventory = iter(
        [
            "original" if change == "container_present" else "absent",
            "conflict" if change == "container_reappears" else "absent",
        ]
    )
    result = namespace["inspect_workspace"](
        request, lambda *_, **__: None, lambda _: next(inventory)
    )
    assert result["workspace"] == outcome
    assert next(tmp_path.rglob("keep")).read_text() == "original"
    assert next(tmp_path.rglob("weights")).read_text() == "weights"
    if change == "none":
        assert result["entries"] == {
            "code": "directory",
            "runtime": "absent",
            "env": "absent",
            "other_entries": 0,
        }


@pytest.mark.parametrize("matched", [True, False])
def test_pinned_directory_descriptor_is_checked_before_read_and_closed(
    tmp_path, monkeypatch, matched
):
    base, _ = staged(tmp_path)
    row = base.stat()
    closed = []

    def open_directory(path, flags):
        assert path == base and flags == 7
        return 12

    def scan_descriptor(fd):
        assert fd == 12 and matched
        return os.scandir(base)

    system = SimpleNamespace(
        scandir=scan_descriptor,
        supports_fd={scan_descriptor},
        O_RDONLY=1,
        O_DIRECTORY=2,
        O_NOFOLLOW=4,
        open=open_directory,
        fstat=lambda _: row,
        close=closed.append,
    )
    monkeypatch.setattr(workspace, "os", system)
    if matched:
        assert (
            workspace.registered_entries(base, [row.st_dev, row.st_ino])[0]["code"] == "directory"
        )
    else:
        with pytest.raises(ValueError, match="changed"):
            workspace.registered_entries(base, [row.st_dev, row.st_ino + 1])
    assert closed == [12]


def test_symlink_substitution_never_identifies_the_model_as_a_run(tmp_path):
    base, request = staged(tmp_path)
    base.rename(base.with_name("original"))
    try:
        base.symlink_to(tmp_path / "model", target_is_directory=True)
    except OSError:
        # The Windows host may prohibit symlink creation. Exercise the no-follow branch with
        # the stat result that the node would return for a symlink.
        base.mkdir()
        original = Path.lstat

        def lstat(path):
            return SimpleNamespace(st_mode=stat.S_IFLNK) if path == base else original(path)

        with patch.object(Path, "lstat", lstat), pytest.raises(ValueError, match="aliased"):
            workspace.workspace_objects(
                request["workspace"], request["run_id"], request["node_identity"]
            )
    else:
        result = workspace.inspect_workspace(request, lambda *_, **__: None, lambda _: "absent")
        assert result == {"container": "absent", "workspace": "unconfirmed"}


@pytest.mark.parametrize("change", ["missing", "new_parent", "replaced_epoch", "reboot", "denied", "raced", "root_changed"])
def test_missing_direct_parent_requires_original_boot_executor_and_pinned_root(tmp_path, monkeypatch, change):
    import errno

    base, request = staged(tmp_path)
    layout = request["workspace"]
    layout["node_identity"] = request["node_identity"]
    root = base.parent.parent
    base.parent.rename(root / "saved")
    if change == "replaced_epoch":
        layout["epoch"] = "0"*32
    observed = root.stat()
    calls, closed = [], []

    def child_stat(name, *, dir_fd, follow_symlinks):
        assert name == "pd-rehearsals" and dir_fd == 88 and follow_symlinks is False
        calls.append(name)
        if change == "denied":
            raise PermissionError
        if change == "new_parent" or change == "raced" and len(calls) == 2:
            return observed
        raise FileNotFoundError(errno.ENOENT, "missing")

    def checked_boot(_request, *, require_boot):
        assert require_boot
        if change == "reboot":
            raise ValueError("reboot")

    node_os = SimpleNamespace(O_RDONLY=1, O_DIRECTORY=2, O_NOFOLLOW=4, open=lambda path,flags:88, close=closed.append,
                              path=os.path, fstat=lambda _: (tmp_path.stat() if change == "root_changed" else observed), stat=child_stat)
    monkeypatch.setattr(workspace, "os", node_os)
    if change in {"denied", "reboot"}:
        with pytest.raises((ValueError, PermissionError)):
            workspace.missing_staging_parent(request, checked_boot)
    else:
        assert workspace.missing_staging_parent(request, checked_boot) is (change == "missing")
    assert closed == ([] if change == "reboot" else [88])


@pytest.mark.parametrize(
    "defect,mounts,holders",
    [
        ("clear", "none_observed", "none_observed"),
        ("fd", "none_observed", "observed"),
        ("maps", "none_observed", "observed"),
        ("mounted", "observed", "none_observed"),
        ("unreadable", "none_observed", "incomplete"),
        ("bad_mounts", "unknown", "none_observed"),
    ],
)
def test_bounded_kernel_snapshot_reports_holders_and_incomplete_visibility(
    tmp_path, monkeypatch, defect, mounts, holders
):
    base, _ = staged(tmp_path)
    proc = tmp_path / "proc"
    self_dir, pid = proc / "self", proc / "123"
    self_dir.mkdir(parents=True)
    (pid / "fd").mkdir(parents=True)
    (pid / "fd" / "4").touch()
    mount_path = str(base) + "/runtime" if defect == "mounted" else "/"
    (self_dir / "mountinfo").write_text(
        "bad" if defect == "bad_mounts" else f"1 0 0:1 / {mount_path} rw - tmpfs tmpfs rw\n"
    )
    (pid / "maps").write_text(
        "00-01 r-xp 0 00:00 0 " + (str(base) + "/map" if defect == "maps" else "/bin/no") + "\n"
    )

    def readlink(path):
        if defect == "unreadable":
            raise PermissionError
        return (
            str(base) + "/opened (deleted)"
            if defect == "fd" and str(path).endswith("4")
            else "/other"
        )

    monkeypatch.setattr(os, "readlink", readlink)
    assert workspace.workspace_references(base, proc) == {"mounts": mounts, "holders": holders}


def fixture(tmp_path, case):
    task, run = "1" * 32, "2" * 32
    store = InfraStore(tmp_path)
    service = DistributedService(SimpleNamespace(root=tmp_path, store=store))
    bindings, servers = {}, {}
    keys = ["one"] if case == "baseline" else ["one", "two"]
    for i, key in enumerate(keys, 1):
        node = str(i) * 64
        bindings[key] = {
            "binding": {
                "container_id": str(i + 1) * 64,
                "image_id": "sha256:" + "a" * 64,
                "boot_id": "01010101-0101-1111-1111-" + str(i) * 12,
                "recipe_sha256": "a" * 64,
                "server_revision": 1,
                "policy_revision": 1,
            },
            "node_identity": node,
            "workspace": {
                "executor_root": "/data/pilot-test",
                "owner_namespace": "a" * 64,
                "epoch": "c" * 32,
                "root_device": 2,
                "node_identity": node,
                "env_storage": "shared_cache",
                "task_storage": "tmpfs",
                "objects": {"parent": [2, 3], "run": [2, 4], "model": [7, 8]},
            },
        }
        servers[key] = {
            "revision": 1,
            "enabled": True,
            "connection": {"transport": "ssh"},
            "last_node_check": {"node_identity": node},
        }
    if case == "legacy":
        bindings["one"]["workspace"].pop("objects")
    if case == "changed_node":
        servers["two"]["last_node_check"]["node_identity"] = "c" * 64
    if case == "dedicated":
        bindings["one"]["workspace"]["task_storage"] = "dedicated_bind"
    history = {
        "task_id": task,
        "run_id": run,
        "plan_digest": "d" * 64,
        "binding_digest": digest({k: p["binding"] for k, p in bindings.items()}),
        "workspace_digest": digest({k: p["workspace"] for k, p in bindings.items()}),
        "stages": [{"stage": "start_engines" if case == "active" else "generation_observed"}],
        "deadline": int(time.time()) + 300,
        "workload_requests": 0,
        "container_cleanup_confirmed": case != "unsettled",
    }
    if case == "baseline":
        history.update(
            execution_mode="single_node_baseline", server_id="one", baseline_role="decode"
        )
        history["stages"][0].update(execution_mode="single_node_baseline", probe_id="c" * 32)
    if case in {"measurement", "missing_batches", "bad_batches"}:
        history.update(workload_requests=2)
        history["stages"].append({"stage": "workload_measured"})
    with store.db() as db:
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run, task, json.dumps(history)))
        db.execute("INSERT INTO pd_rehearsal_bindings VALUES(?,?)", (run, json.dumps(bindings)))
        if case not in {"missing_trial", "baseline"}:
            summary = {
                "run_id": run,
                "plan_digest": history["plan_digest"],
                "stage": "request_not_observed",
                "formal_acceptance": False,
            }
            db.execute("INSERT INTO pd_trials VALUES(?,?,?)", (run, task, json.dumps(summary)))
            db.execute("INSERT INTO pd_trial_inputs VALUES(?,?)", (run, "b" * 64))
        if case in {"measurement", "bad_batches"}:
            batch = {"warmup": {"samples": []}, "measured": {"samples": []}}
            db.execute(
                "INSERT INTO pd_runner_batches VALUES(?,?,?,?,?)",
                (
                    run,
                    task,
                    digest(batch["measured"]) if case == "measurement" else "f" * 64,
                    0,
                    json.dumps(batch),
                ),
            )
        db.execute("INSERT INTO locks VALUES(?,?)", ("other-resource", "foreign-task"))
    calls = []

    def exchange(server, command, request, timeout):
        assert command[:3] == ["python3", "-B", "-c"]
        assert "inspect_workspace(json.load(" in command[3] and timeout > 0
        calls.append(request["server_id"])
        if case == "node_error" and request["server_id"] == "two":
            raise ValueError("private-host-secret")
        if case == "returned_container" and request["server_id"] == "two":
            return {"workspace": "unconfirmed", "container": "original"}
        if case == "absent":
            return {"workspace": "path_absent", "container": "absent"}
        return {
            "workspace": "remaining",
            "container": "absent",
            "private": "private-host-secret",
            "holders": "observed"
            if case == "holder"
            else "incomplete"
            if case == "incomplete"
            else "none_observed",
            "mounts": "observed" if case == "mount" else "none_observed",
            "entries": {
                "code": "directory",
                "env": "absent",
                "runtime": "absent",
                "other_entries": 1,
            },
        }

    service.registry = SimpleNamespace(get=servers.__getitem__)

    def executor(key):
        return {
            "root": "/data/pilot-test",
            "owner_namespace": "a" * 64,
            "node_identity": bindings[key]["node_identity"],
            "probe": {
                "executor_epoch": "0" * 32 if case == "local_epoch" and key == "two" else "c" * 32
            },
            "storage_devices": {"root": 2},
        }

    service.assets = SimpleNamespace(
        transport=SimpleNamespace(exchange=exchange), executor=executor
    )
    return service, task, run, calls


@pytest.mark.parametrize(
    "case,state,reason",
    [
        ("baseline", "owner_review_required", "exclusive_access_not_established"),
        ("clear", "owner_review_required", "exclusive_access_not_established"),
        ("dedicated", "owner_review_required", "exclusive_access_not_established"),
        ("holder", "owner_review_required", "process_reference_observed"),
        ("mount", "owner_review_required", "subtree_mount_observed"),
        ("incomplete", "owner_review_required", "inventory_incomplete"),
        ("absent", "paths_absent", None),
        ("legacy", "blocked", "prelaunch_workspace_identity_missing"),
        ("missing_trial", "blocked", "archived_trial_missing"),
        ("active", "blocked", "run_active"),
        ("unsettled", "blocked", "container_settlement_pending"),
        ("returned_container", "blocked", "registered_containers_not_confirmed_absent"),
        ("changed_node", "blocked", "workspace_identity_unconfirmed"),
        ("node_error", "blocked", "workspace_identity_unconfirmed"),
        ("local_epoch", "blocked", "workspace_identity_unconfirmed"),
        ("measurement", "owner_review_required", "exclusive_access_not_established"),
        ("missing_batches", "blocked", "archived_measurement_missing"),
        ("bad_batches", "blocked", "archived_measurement_missing"),
    ],
)
def test_local_retention_and_per_node_residuals(tmp_path, case, state, reason):
    service, task, run, calls = fixture(tmp_path, case)
    result = workspace.cleanup_plan_prepared(service, task, run)
    assert (
        result["state"] == state
        and result["mutation_performed"] is result["formal_acceptance"] is False
    )
    assert result["registered_executor_relative_path"] == f"pd-rehearsals/{run}"
    if reason:
        assert reason in result["reasons"]
    if case in {"active", "legacy", "missing_trial", "unsettled", "bad_batches", "missing_batches"}:
        assert not calls
    else:
        assert set(calls) == (
            {"one"} if case in {"baseline", "changed_node", "local_epoch"} else {"one", "two"}
        )
    if case == "dedicated":
        assert result["nodes"]["one"]["task_storage"] == "host_dedicated_tmpfs"
    if case == "clear":
        assert result["nodes"]["one"]["task_storage"] == "container_tmpfs_removed"
        assert result["nodes"]["one"]["env_storage"] == "shared_cache"
    if case == "baseline":
        assert (
            "baseline_probe_sha256" in result["evidence"]
            and "trial_input_sha256" not in result["evidence"]
        )
    if case == "measurement":
        assert "measured_sha256" in result["evidence"] and "batches_sha256" in result["evidence"]
    with service.store.db() as db:
        saved = json.loads(
            db.execute("SELECT receipt FROM pd_rehearsal_runs WHERE id=?", (run,)).fetchone()[0]
        )
        assert saved["workspace_cleanup_plan"] == result
        assert db.execute("SELECT task_id FROM locks").fetchone()[0] == "foreign-task"
    assert "private-host-secret" not in json.dumps(result)
    prior_calls = list(calls)
    with pytest.raises(ValueError):
        workspace.cleanup_plan_prepared(service, "9" * 32, run)
    assert calls == prior_calls


def test_cleanup_review_is_available_from_the_owner_cli(tmp_path, monkeypatch, capsys):
    from pilot_host import business_cli
    from pilot_infra import distributed_service

    service, task, run, calls = fixture(tmp_path, "legacy")
    monkeypatch.setattr(distributed_service, "DistributedService", lambda _: service)
    request = tmp_path / "request.json"
    request.write_text(json.dumps({"run_id": run}))
    business_cli.main(
        [
            "--root",
            str(tmp_path),
            "distributed",
            "rehearsal-cleanup-plan",
            "--task-id",
            task,
            "--file",
            str(request),
        ]
    )
    review = json.loads(capsys.readouterr().out)
    assert (
        not calls
        and review["state"] == "blocked"
        and review["nodes"]["one"]["workspace"] == "unobserved"
    )
