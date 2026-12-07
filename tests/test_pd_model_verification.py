"""Owner weight verification reads the registered model once for a pair of runs."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import pd_model_verification as verification
from pilot_infra.distributed_service import DistributedService
from pilot_infra.fleet_transport import FleetTransport
from pilot_infra.fleet_worker import model_tree_snapshot
from pilot_infra.store import InfraStore, digest


@pytest.mark.parametrize(("platform", "fault"), [
    ("nt", None), ("nt", "different_birth"), ("nt", "changed_after_open"), ("posix", "different_ctime"),
])
def test_node_observer_compares_file_identity_across_path_and_handle_stat(tmp_path, platform, fault):
    source = tmp_path / "tensor"
    source.write_bytes(b"weights")
    snapshot = model_tree_snapshot(tmp_path)
    signature = snapshot["tensor"]
    fields = ("st_dev", "st_ino", "st_mode", "st_size", "st_mtime_ns", "st_ctime_ns")
    observed = dict(zip(fields, signature, strict=True))
    observed["st_ctime_ns"] += 1000
    observed["st_birthtime_ns"] = signature[-1] + int(fault == "different_birth")
    calls = 0

    def fstat(fd):
        nonlocal calls
        assert os.fstat(fd).st_ino == signature[1]
        calls += 1
        return SimpleNamespace(**{
            **observed, "st_ctime_ns": observed["st_ctime_ns"] + int(calls > 1 and fault == "changed_after_open")
        })

    env = {}
    exec(verification._program().split("os.nice(10)")[0], env)
    env["os"] = SimpleNamespace(**{
        **vars(os), "name": platform, "fstat": fstat,
        "O_NOFOLLOW": getattr(os, "O_NOFOLLOW", 0), "O_NONBLOCK": getattr(os, "O_NONBLOCK", 0),
    })
    env["check_node"] = lambda *args, **kwargs: None
    manifest = digest([{"path": "tensor", "bytes": 7, "sha256": hashlib.sha256(b"weights").hexdigest()}])
    request = {"path": str(tmp_path), "stat_digest": digest(snapshot), "max_bytes": 7, "seconds": 5, "manifest": manifest}
    if fault:
        with pytest.raises(ValueError, match="replaced|changed during"):
            env["observe_content"](request)
    else:
        assert env["observe_content"](request)["model_manifest_sha256"] == manifest
        assert calls == 2


@pytest.mark.parametrize(
    "fault", [None, "quota", "replaced", "different_content", "not_owner", "revoked", "during_read", "policy_changed", "old_run"]
)
def test_read_once_and_archive_only_matching_authorized_runs(tmp_path, monkeypatch, fault):
    model = tmp_path / "weights"
    model.mkdir()
    content = b"fixed tensor bytes"
    (model / "part.safetensors").write_bytes(content)
    files = [
        {
            "path": "part.safetensors",
            "bytes": len(content),
            "sha256": hashlib.sha256(content).hexdigest(),
        }
    ]
    manifest = digest(files)
    snapshot = model_tree_snapshot(model)
    root = tmp_path / "owner"
    service = DistributedService(SimpleNamespace(root=root, store=InfraStore(root)))
    task, runs = "f" * 32, ["a" * 32, "b" * 32]
    node = "c" * 64
    registered = {
        "id": "node",
        "enabled": True,
        "connection": {"transport": "ssh"},
        "revision": 1,
        "policy_revision": 1,
        "last_node_check": {"node_identity": node},
        "policy": {"mode": "review", "operations": ["assets"], "max_duration_seconds": 600},
    }
    asset = {
        "asset_id": "weights",
        "kind": "model",
        "server_id": "node",
        "status": "ready",
        "source": {"kind": "existing", "location": str(model)},
        "max_bytes": 1 if fault == "quota" else 1024,
        "prepared": {"manifest": {"files": files, "digest": manifest, "config": {}}},
    }
    if fault == "revoked":
        registered["policy"]["operations"].clear()
    calls = []

    def observe_files(server, argv, req, timeout):
        assert server["id"] == "node" and argv[:4] == ["python3", "-I", "-B", "-c"]
        assert timeout == 610 and req["path"] == str(model)
        calls.append(req)
        env = {}
        exec(argv[-1].split("os.nice(10)")[0], env)
        env["check_node"] = lambda request, require_boot: None
        if fault == "during_read":
            registered["policy"]["operations"].clear()
        if fault == "policy_changed":
            registered["policy_revision"] += 1
        if fault is None:
            with pytest.raises(ValueError, match="already running"):
                verification.verify_baseline_weights(service, task, runs[:1])
        return env["observe_content"](req)

    # On Windows the synthetic node exercises real reads with the inode checks
    # while Linux supplies the no-follow open flag for the deployed observer.
    if not hasattr(os, "O_NOFOLLOW"):
        monkeypatch.setattr(os, "O_NOFOLLOW", 0, raising=False)
    if not hasattr(os, "O_NONBLOCK"):
        monkeypatch.setattr(os, "O_NONBLOCK", 0, raising=False)
    service.assets = SimpleNamespace(
        asset=lambda _: asset, transport=SimpleNamespace(observe_files=observe_files)
    )
    service.registry = SimpleNamespace(get=lambda _: registered)
    plan = {"nodes": [{"role": "prefill", "server_id": "node", "model_asset": "weights"}]}
    with service.store.db() as db:
        db.execute(
            "INSERT INTO pd_tasks VALUES(?,?,?)",
            (task, task, json.dumps({"plan": plan, "plan_digest": digest(plan)})),
        )
        for i, run in enumerate(runs):
            workspace = {
                "owner_namespace": digest(str(root)) if fault != "not_owner" else "0" * 64,
                "model": str(model),
            }
            binding = {
                "container_id": str(i) * 64,
                "image_id": "sha256:" + "1" * 64,
                "recipe_sha256": "2" * 64,
                "boot_id": "00000000-0000-0000-0000-000000000000",
                "server_revision": 1,
                "policy_revision": 1,
            }
            bindings = {"node": {"binding": binding, "workspace": workspace, "node_identity": node}}
            history = {
                "task_id": task,
                "run_id": run,
                "execution_mode": "single_node_baseline",
                "baseline_role": "prefill",
                "server_id": "node",
                "plan_digest": digest(plan),
                "model_asset": "weights",
                "container_cleanup_confirmed": True,
                "workspace_digest": digest({"node": workspace}),
                "binding_digest": digest({"node": binding}),
                "baseline_assets": {
                    "node_identity": node,
                    "model_manifest_sha256": manifest,
                    "model_stat": {
                        "time": 100.0 + i,
                        "entries": len(snapshot),
                        "stat_digest": digest(snapshot),
                    },
                },
            }
            if fault == "old_run":
                del history["baseline_assets"]["model_stat"]
            db.execute(
                "INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (run, task, json.dumps(history))
            )
            db.execute("INSERT INTO pd_rehearsal_bindings VALUES(?,?)", (run, json.dumps(bindings)))
    if fault == "replaced":
        (model / "new-file").write_bytes(b"changed")
    if fault == "different_content":
        asset["prepared"]["manifest"]["files"][0]["sha256"] = "0" * 64
    if fault:
        with pytest.raises(ValueError, match="prelaunch model snapshot" if fault == "old_run" else None):
            verification.verify_baseline_weights(service, task, runs)
        with service.store.db() as db:
            assert db.execute("SELECT count(*) FROM pd_weight_brackets").fetchone()[0] == 0
        assert len(calls) == int(fault in {"quota", "replaced", "during_read", "policy_changed"})
        return
    result = verification.verify_baseline_weights(service, task, runs)
    assert result["content_reads"] == len(calls) == 1
    assert all(
        f["basis"] == "owner_full_content_with_prelaunch_stat" for f in result["runs"].values()
    )
    assert verification.verify_baseline_weights(service, task, runs) == {
        "content_reads": 0,
        "runs": result["runs"],
    }
    assert len(calls) == 1
    with service.store.db() as db:
        assert db.execute("SELECT count(*) FROM pd_weight_contents").fetchone()[0] == 1


def test_independent_process_releases_node_reader_on_abrupt_exit(tmp_path):
    store = SimpleNamespace(base=tmp_path)
    code = (
        "import os, sys\nfrom pathlib import Path\nfrom types import SimpleNamespace\n"
        "from pilot_infra.pd_model_verification import _node_reader\n"
        "with _node_reader(SimpleNamespace(base=Path(sys.argv[1])), 'node'):\n"
        "    print('ready', flush=True)\n    sys.stdin.readline()\n    os._exit(7)"
    )
    with subprocess.Popen(
        [sys.executable, "-u", "-c", code, str(tmp_path)], text=True,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        cwd=Path(__file__).resolve().parents[1],
    ) as holder:
        try:
            assert holder.stdout.readline().strip() == "ready"
            with pytest.raises(ValueError, match="already running"), verification._node_reader(store, "node"):
                pytest.fail("A concurrent reader entered the same node")
            with verification._node_reader(store, "other-node"):
                pass
        finally:
            holder.communicate("exit\n", timeout=30)
    assert holder.returncode == 7
    with verification._node_reader(store, "node"):
        pass


def test_file_observer_never_resolves_docker_credentials(tmp_path, monkeypatch):
    from contextlib import nullcontext

    traffic = []

    class Channel:
        eof_received = True

        def recv_ready(self):
            return bool(traffic)

        def recv(self, _):
            return traffic.pop()

        def recv_stderr_ready(self):
            return False

        def exit_status_ready(self):
            return True

        def recv_exit_status(self):
            return 0

        def close(self):
            pass

    fleet = FleetTransport(tmp_path)
    server = {"docker": {"mode": "sudo_password", "credential_ref": "denied"}}

    def submit(channel, wrapper, data, timeout):
        assert json.loads(data) == {
            "docker_mode": "direct",
            "timeout": 8,
            "command": ["observer"],
            "payload": {},
        }
        traffic.append(b'{"verified":true}')

    monkeypatch.setattr(fleet, "_submit_request", submit)
    monkeypatch.setattr(
        fleet.transport,
        "connect",
        lambda _: nullcontext(SimpleNamespace(open_session=lambda **kw: Channel())),
    )
    monkeypatch.setattr(
        "pilot_infra.fleet_transport.envelope", lambda *_: pytest.fail("unexpected vault access")
    )
    assert fleet.observe_files(server, ["observer"], {}, 8) == {"verified": True}
