"""Executor epoch persistence prototype; no GPU or Docker effects."""
import ast
import base64
import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("fcntl")


TREE = ast.parse((Path(__file__).resolve().parents[1] / "src/pilot_infra/fleet_transport.py").read_text())
METHOD = next(n for n in ast.walk(TREE) if isinstance(n, ast.FunctionDef) and n.name == "bootstrap")
CODE = next(n.value.value for n in ast.walk(METHOD) if isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id == "code" for t in n.targets))
SOURCE = b"# fixture worker, no side effects\n"


@pytest.fixture
def setup(tmp_path):
    root = tmp_path / "pilot-test-executor"
    machine_id = hashlib.sha256(Path("/etc/machine-id").read_text().strip().encode()).hexdigest()
    dev = tmp_path.stat().st_dev
    payload = {"root": str(root), "asset_root": str(root / "assets"), "owner_namespace": "fixture",
               "resource_owner_namespace": "fixture", "machine_identity": machine_id, "node_identity": "node",
               "storage_devices": {"root": dev, "asset_root": dev},
               "source": base64.b64encode(SOURCE).decode(), "source_sha256": hashlib.sha256(SOURCE).hexdigest(),
               "storage_source": "def inspect_node(v): return {'ready':True,'node_identity':v['node_identity'],'paths':{k:{'device':v['storage_devices'][k]} for k in ('root','asset_root')}}"}
    def run():
        return subprocess.run([sys.executable, "-B", "-c", CODE], input=json.dumps(payload),
                              capture_output=True, text=True, timeout=10)
    return root, run


def test_new_executor_gets_stable_epoch_on_reconfigure(setup):
    root, run = setup
    first = run()
    assert first.returncode == 0, first.stderr
    epoch = json.loads(first.stdout)["value"]["executor_epoch"]
    assert len(epoch) == 32 and json.loads((root / "pilot-executor.json").read_text())["executor_epoch"] == epoch
    second = run()
    assert second.returncode == 0 and json.loads(second.stdout)["value"]["executor_epoch"] == epoch


def test_recreated_executor_never_reuses_the_epoch(setup):
    root, run = setup
    first = run()
    assert first.returncode == 0, first.stderr
    old = json.loads(first.stdout)["value"]["executor_epoch"]
    shutil.rmtree(root)
    second = run()
    assert second.returncode == 0, second.stderr
    assert json.loads(second.stdout)["value"]["executor_epoch"] != old


def test_legacy_epoch_upgrade_requires_settled_operations(setup):
    root, run = setup
    first = run()
    assert first.returncode == 0, first.stderr
    marker = root / "pilot-executor.json"
    value = json.loads(marker.read_text())
    del value["executor_epoch"]
    marker.write_text(json.dumps(value))
    operations = root / "operations"
    operations.mkdir()
    operation = operations / "fixture.json"
    operation.write_text(json.dumps({"status": "running"}))
    assert run().returncode != 0
    assert json.loads(marker.read_text()) == value
    operation.write_text(json.dumps({"status": "completed"}))
    upgraded = run()
    assert upgraded.returncode == 0, upgraded.stderr
    assert len(json.loads(upgraded.stdout)["value"]["executor_epoch"]) == 32


def test_corrupt_epoch_never_gets_silently_replaced(setup):
    root, run = setup
    first = run()
    assert first.returncode == 0, first.stderr
    marker = root / "pilot-executor.json"
    value = json.loads(marker.read_text())
    value["executor_epoch"] = "invalid"
    marker.write_text(json.dumps(value))
    assert run().returncode != 0
    assert json.loads(marker.read_text()) == value


def test_old_run_is_rejected_by_recreated_real_executor(setup):
    import uuid

    from pilot_infra import fleet_worker as worker

    root, run = setup
    first = run()
    assert first.returncode == 0, first.stderr
    epoch = json.loads(first.stdout)["value"]["executor_epoch"]
    scope = {"run_id": uuid.uuid4().hex, "task_id": uuid.uuid4().hex,
             "scope_digest": "a" * 64, "executor_epoch": epoch}
    assert worker.dispatch(root, "fence_distributed", {"scope": scope})["restored"] is False
    shutil.rmtree(root)
    recreated = run()
    assert recreated.returncode == 0, recreated.stderr
    with pytest.raises(ValueError, match="epoch"):
        worker.dispatch(root, "fence_distributed", {"scope": scope})


def test_concurrent_bootstrap_preserves_one_epoch(setup):
    from concurrent.futures import ThreadPoolExecutor

    root, run = setup
    first = run()
    assert first.returncode == 0, first.stderr
    epoch = json.loads(first.stdout)["value"]["executor_epoch"]
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: run(), range(2)))
    assert all(r.returncode == 0 for r in results)
    assert all(json.loads(r.stdout)["value"]["executor_epoch"] == epoch for r in results)
    assert json.loads((root / "pilot-executor.json").read_text())["executor_epoch"] == epoch
