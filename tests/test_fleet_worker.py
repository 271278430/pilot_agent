"""Portable journal/manifest behavior, no actual GPU claims."""

import copy
import hashlib
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tarfile
import time
import uuid
from pathlib import Path

import pytest

from pilot_infra import fleet_worker as worker


@pytest.mark.parametrize("case", ["supported", "different_version", "missing_flag", "broken_import"])
def test_ngram_image_probe_checks_the_pinned_server_cli_and_algorithm_without_pd(tmp_path, case):
    version = "0.5.16" if case == "different_version" else "0.5.17"
    metadata = tmp_path / ("sglang-" + version + ".dist-info")
    metadata.mkdir()
    (metadata / "METADATA").write_text("Metadata-Version: 2.1\nName: sglang\nVersion: " + version + "\n")
    package = tmp_path / "sglang"
    corpus = package / "srt/speculative/cpp_ngram"
    corpus.mkdir(parents=True)
    (package / "__init__.py").write_text("")
    flags = "--speculative-algorithm" + ("" if case == "missing_flag" else " --speculative-num-draft-tokens")
    (package / "launch_server.py").write_text("import sys\nassert sys.argv[1:] == ['--help']\nprint(" + repr(flags) + ")")
    (corpus.parent / "spec_info.py").write_text("class SpeculativeAlgorithm:\n    class NGRAM:\n        is_ngram = staticmethod(lambda: True)")
    (corpus / "ngram_corpus.py").write_text("raise ImportError('extension missing')" if case == "broken_import" else "class NgramCorpus: pass")
    env = {**os.environ, "PYTHONPATH": str(tmp_path), "PILOT_IMAGE_PROBE_PROFILE": "sglang_ngram"}
    result = subprocess.run([sys.executable, "-B", "-c", worker.IMAGE_PROBE], capture_output=True, env=env, check=True, timeout=45)
    environment = json.loads(result.stdout)
    assert worker.ngram_supported({"engine": "sglang", "platform": "cuda", "environment": environment}) == (case == "supported")
    assert environment["cli_diagnostics"]["sglang_rdma_map_import"]["status"] == "not_checked"


@pytest.mark.parametrize(("case", "expected"), [("native", "ok"), ("wrapped", "failed"), ("old_signature", "failed"),
                                                ("runtime_unavailable", "not_checked")])
def test_sglang_image_checks_the_scheduler_interface_without_loading_weights(tmp_path, case, expected):
    from pilot_infra.asset_service import AssetService

    package = tmp_path / "sglang"
    entry = package / "srt/entrypoints"
    manager = package / "srt/managers"
    entry.mkdir(parents=True)
    manager.mkdir(parents=True)
    (package / "__init__.py").write_text("from .srt.entrypoints.engine import Engine")
    params = "server_args, gpu_id, tp_rank, pipe_writer" if case != "old_signature" else "server_args"
    (manager / "scheduler.py").write_text(f"class Scheduler: pass\ndef run_scheduler_process({params}): raise AssertionError('started scheduler')")
    target = "lambda: None" if case == "wrapped" else "run_scheduler_process"
    (entry / "engine.py").write_text("from sglang.srt.managers.scheduler import run_scheduler_process\n"
                                     f"class Engine:\n    run_scheduler_process_func = staticmethod({target})\n"
                                     "    def __init__(self): raise AssertionError('loaded model')")
    (entry / "http_server.py").write_text("raise ImportError('unavailable')" if case == "runtime_unavailable" else "def launch_server(): pass")
    env = {**os.environ, "PYTHONPATH": str(tmp_path), "PILOT_IMAGE_PROBE_PROFILE": "sglang_pd"}
    result = subprocess.run([sys.executable, "-B", "-c", worker.IMAGE_PROBE], capture_output=True, env=env, check=True, timeout=45)
    facts = json.loads(result.stdout)
    detail = facts["cli_diagnostics"]["sglang_calibration_hook"]
    assert detail["status"] == expected
    assert facts["cli_checks"]["sglang_runtime_import"] == (case != "runtime_unavailable")
    assert facts["cli_checks"]["sglang_calibration_hook"] == (case == "native")
    public = AssetService.agent_prepared({"environment": facts})["environment"]
    assert public["cli_checks"]["sglang_calibration_hook"] == (case == "native")
    if expected == "failed":
        assert public["diagnostics"]["sglang_calibration_hook"]["exception"] == "CalibrationHookMismatchError"


@pytest.mark.parametrize("case", ["native", "missing_export", "python_only", "dynamic_export", "untrusted_root", "absent"])
def test_model_import_reports_only_the_files_loaded_by_its_interpreter(tmp_path, case):
    root = tmp_path / "packages"
    kernel = root / "sgl_kernel"
    kernel.mkdir(parents=True)
    extensions = (importlib.util.find_spec(n) for n in ("_socket", "_decimal", "_sqlite3"))
    ext = next(s for s in extensions if s and s.origin and Path(s.origin).is_file())
    binary = kernel / Path(ext.origin).name
    shutil.copyfile(ext.origin, binary)
    source = "from . import " + ext.name + "\n" if case in ("native", "missing_export") else ""
    source += {"dynamic_export": "def __getattr__(key): raise AttributeError(key)",
               "missing_export": "version = 1"}.get(case, "def gelu_and_mul(): pass")
    package = kernel / "__init__.py"
    package.write_text(source)
    models = root / "sglang/srt/models"
    models.mkdir(parents=True)
    (root / "sglang/__init__.py").write_text("")
    (models / "registry.py").write_text(
        "class ModelRegistry:\n    @staticmethod\n    def resolve_model_cls(names):\n"
        "        from .demo import Demo\n        return Demo, names[0]\n")
    (models / "demo.py").write_text(
        ("" if case == "absent" else "import sgl_kernel\n")
        + ("from sgl_kernel import gelu_and_mul\n" if case == "missing_export" else "")
        + "class Demo: pass\nEntryClass = Demo\n")
    env = {**os.environ, "PYTHONPATH": str(root), "PILOT_PROBE_PACKAGE_MOUNT": "0", "PILOT_IMAGE_PROBE_PROFILE": "sglang_pd",
           "PILOT_PD_MODEL_ARCHITECTURES": '["Demo"]', "PILOT_PROBE_IMAGE_ROOTS": json.dumps(
               [str(tmp_path / "other" if case == "untrusted_root" else root)])}
    p = subprocess.run([sys.executable, "-B", "-c", worker.IMAGE_PROBE], env=env, check=True, capture_output=True, timeout=35)
    detail = json.loads(p.stdout)["cli_diagnostics"]["sglang_model_class_import"]
    assert detail["status"] == ("failed" if case == "missing_export" else "ok")
    record = detail["loaded_kernel"]
    assert worker.checked_loaded_kernel(record, package_mount=False) == record
    assert str(tmp_path).encode() not in p.stdout
    if case in ("absent", "untrusted_root"):
        assert record == {"schema": 1, "package": None, "gelu_and_mul": None, "native_modules": None}
        return
    assert record["package"] == {"source": "image", "sha256": hashlib.sha256(package.read_bytes()).hexdigest()}
    assert record["gelu_and_mul"] is (None if case == "dynamic_export" else case != "missing_export")
    if case in ("native", "missing_export"):
        assert record["native_modules"] == [{"name": "sgl_kernel." + ext.name, "source": "image",
                                            "sha256": hashlib.sha256(binary.read_bytes()).hexdigest()}]
    else:
        assert record["native_modules"] is None


def test_loaded_package_and_native_extension_can_come_from_different_roots(tmp_path):
    overlay, image = (tmp_path / name for name in ("overlay", "image"))
    for root in (overlay, image):
        (root / "sgl_kernel").mkdir(parents=True)
    extension = next(s for n in ("_socket", "_decimal", "_sqlite3")
                     if (s := importlib.util.find_spec(n)) and s.origin and Path(s.origin).is_file())
    binary = image / "sgl_kernel" / Path(extension.origin).name
    shutil.copyfile(extension.origin, binary)
    package = overlay / "sgl_kernel/__init__.py"
    package.write_text("__path__.append(" + repr(str(binary.parent)) + ")\nfrom . import " + extension.name)
    script = worker.KERNEL_IMPORT_PROBE + "\nimport sgl_kernel\n" + (
        "record_kernel(open(sys.argv[1], 'x'), {Path(sys.argv[2]): 'pilot_packages', Path(sys.argv[3]): 'image'})")
    receipt = tmp_path / "receipt.json"
    subprocess.run([sys.executable, "-B", "-c", script, str(receipt), str(overlay), str(image)], check=True,
                   env={**os.environ, "PYTHONPATH": str(overlay)}, capture_output=True, timeout=10)
    record = json.loads(receipt.read_bytes())
    assert record["package"] == {"source": "pilot_packages", "sha256": hashlib.sha256(package.read_bytes()).hexdigest()}
    assert record["native_modules"] == [{"source": "image", "name": "sgl_kernel." + extension.name,
                                        "sha256": hashlib.sha256(binary.read_bytes()).hexdigest()}]
    assert worker.checked_loaded_kernel(record, package_mount=False) is None


def image_fixture():
    return {"Id": "sha256:" + "a" * 64, "Created": "2026-01-01T00:00:00Z",
            "Os": "linux", "Architecture": "amd64", "Variant": None, "OsVersion": None,
            "OsFeatures": ["feature"],
            "RootFS": {"Type": "layers", "Layers": ["sha256:" + "1" * 64, "sha256:" + "2" * 64]},
            "Config": {"User": "pilot", "Env": ["PRIVATE=fixture-value"],
                       "Entrypoint": ["python"], "Cmd": ["-m", "engine"]}}


def test_image_runtime_fingerprint_compares_content_without_exposing_config():
    original = image_fixture()
    changed = copy.deepcopy(original)
    changed.update(Id="sha256:" + "b" * 64, Created="2026-02-01T00:00:00Z")
    # Reordering object keys and a different Docker creation time do not
    # change the filesystem or runtime defaults.
    changed["Config"] = dict(reversed(list(changed["Config"].items())))
    first, second = worker.image_runtime_fingerprint(original), worker.image_runtime_fingerprint(changed)
    assert first["runtime_sha256"] == second["runtime_sha256"]
    assert first["image_digest"] == original["Id"] and second["image_digest"] == changed["Id"]
    assert "fixture-value" not in json.dumps(first) and set(first) == {
        "schema_version", "image_digest", "runtime_sha256"
    }


@pytest.mark.parametrize("change", [
    lambda value: value["RootFS"]["Layers"].reverse(),
    lambda value: value["RootFS"]["Layers"].__setitem__(0, "sha256:" + "3" * 64),
    lambda value: value["Config"].update(Env=["PRIVATE=different"]),
    lambda value: value["Config"].update(Entrypoint=["other"]),
    lambda value: value["Config"].update(User="root"),
    lambda value: value["Config"].update(WorkingDir="/different"),
    lambda value: value.update(Architecture="arm64"),
    lambda value: value.update(Variant="v8"),
    lambda value: value.update(OsVersion="different"),
    lambda value: value.update(OsFeatures=["other"]),
])
def test_image_runtime_fingerprint_changes_with_runtime_material(change):
    original, changed = image_fixture(), image_fixture()
    change(changed)
    assert worker.image_runtime_fingerprint(original)["runtime_sha256"] != (
        worker.image_runtime_fingerprint(changed)["runtime_sha256"]
    )


@pytest.mark.parametrize("change", [
    lambda value: value.update(Id="sha256:bad"),
    lambda value: value.update(Os="windows"),
    lambda value: value.update(Architecture="unknown"),
    lambda value: value.update(RootFS={"Type": "layers", "Layers": []}),
    lambda value: value["RootFS"].update(Layers=["sha256:bad"]),
    lambda value: value["RootFS"].update(extra=True),
    lambda value: value.update(Config=None),
    lambda value: value.update(OsFeatures=True),
    lambda value: value["Config"].update(Env=[float("nan")]),
    lambda value: value["Config"].update(Env=["\ud800"]),
])
def test_image_runtime_fingerprint_rejects_invalid_material(change):
    image = image_fixture()
    change(image)
    assert worker.image_runtime_fingerprint(image) is None


def model(directory):
    directory.mkdir()
    (directory / "model.safetensors").write_bytes(b"fixture not a runnable model")
    (directory / "config.json").write_text(json.dumps({"model_type": "qwen3"}))
    (directory / "tokenizer.json").write_text("{}")
    return directory


def test_manifest_rejects_partial_shards_and_outside_symlinks(tmp_path):
    directory = model(tmp_path / "model")
    manifest = worker.model_manifest(directory)
    assert manifest["digest"] and len(manifest["files"]) == 3
    (directory / "model.safetensors.index.json").write_text(
        json.dumps({"weight_map": {"weight": "missing.safetensors"}})
    )
    with pytest.raises(ValueError, match="shards"):
        worker.model_manifest(directory)
    (directory / "model.safetensors.index.json").unlink()
    if os.name != "nt":
        (directory / "foreign.safetensors").symlink_to(tmp_path / "outside")
        (tmp_path / "outside").write_bytes(b"outside")
        with pytest.raises(ValueError, match="symlink"):
            worker.model_manifest(directory)


def test_model_manifest_binds_all_files_including_model_code(tmp_path):
    from pilot_infra.engine import model_manifest

    directory = model(tmp_path / "model")
    (directory / "custom_code.py").write_text("version = 1\n")
    (directory / "vocab.bpe").write_text("tokens\n")
    (directory / "chat_template.jinja").write_text("{{ message }}\n")
    first = worker.model_manifest(directory)
    assert {item["path"] for item in first["files"]} >= {"custom_code.py", "vocab.bpe", "chat_template.jinja"}
    assert model_manifest(directory)["digest"] == first["digest"]
    (directory / "custom_code.py").write_text("version = 2\n")
    second = worker.model_manifest(directory)
    assert second["digest"] != first["digest"]
    assert model_manifest(directory)["digest"] == second["digest"]


def test_model_manifest_rejects_files_changed_while_hashing(tmp_path, monkeypatch):
    directory = model(tmp_path / "model")
    original = worker.sha

    def changed(path):
        result = original(path)
        path.write_bytes(path.read_bytes() + b"changed")
        return result

    monkeypatch.setattr(worker, "sha", changed)
    with pytest.raises(ValueError, match="changed while"):
        worker.model_manifest(directory)


def test_existing_model_budget_is_checked_before_hashing(tmp_path, monkeypatch):
    directory = model(tmp_path / "model")
    monkeypatch.setattr(worker, "sha", lambda *_args: pytest.fail("budget should be checked first"))
    with pytest.raises(ValueError, match="reviewed size limit"):
        worker.model_manifest(directory, max_bytes=1)


def test_model_preparation_checks_reviewed_budget_before_access_and_records_reuse(tmp_path, monkeypatch):
    directory = model(tmp_path / "registered")
    operation_id = uuid.uuid4().hex
    journal = worker.journal(tmp_path, operation_id)
    worker.atomic(journal, {"operation_id": operation_id})
    request = {"action": "asset_prepare", "kind": "model", "deadline": time.time() + 30,
               "source": {"kind": "existing", "location": str(directory)}}
    with monkeypatch.context() as guard:
        guard.setattr(worker, "model_manifest", lambda *a, **kw: pytest.fail("unreviewed model accessed"))
        for fields in ({}, {"max_bytes": None}, {"max_bytes": True}, {"max_bytes": "1024"},
                       {"max_bytes": 1023}, {"max_bytes": 2 * 1024**4 + 1}):
            with pytest.raises(ValueError, match="reviewed size limit"):
                worker.perform(tmp_path, {**request, **fields}, operation_id)
    expected = worker.model_manifest(directory)
    for limit in (1024, 2 * 1024**4):
        result = worker.perform(tmp_path, {**request, "max_bytes": limit}, operation_id)
        assert result == {"path": str(directory), "manifest": expected, "owned": False, "acquisition": "reused"}
        assert json.loads(journal.read_text())["progress"] == {
            "scanned_bytes": expected["bytes"], "expected_bytes": expected["bytes"],
        }
    (directory / "model.safetensors").write_bytes(b"x" * 1025)
    with pytest.raises(ValueError, match="exceeds the reviewed size limit"):
        worker.perform(tmp_path, {**request, "max_bytes": 1024}, operation_id)


def test_large_model_hash_honors_cancellation_during_a_file(tmp_path):
    path = tmp_path / "large.safetensors"
    path.write_bytes(b"a" * (5 * 1024**2))
    checks = 0

    def cancelled():
        nonlocal checks
        checks += 1
        return checks == 2

    with pytest.raises(InterruptedError, match="cancelled"):
        worker.sha(path, cancelled)
    assert checks == 2


def test_model_manifest_reports_bounded_progress(tmp_path):
    directory = model(tmp_path / "model")
    progress = []
    manifest = worker.model_manifest(directory, max_bytes=1024, check_cancelled=lambda: False,
                                     on_progress=lambda scanned, total: progress.append((scanned, total)))
    assert progress and progress[-1] == (manifest["bytes"], manifest["bytes"])
    assert all(0 <= scanned <= total == manifest["bytes"] for scanned, total in progress)


@pytest.mark.parametrize("implementation", ["node", "local"])
@pytest.mark.parametrize("change", ["added", "changed"])
def test_model_manifest_rejects_tree_changes_during_large_weight_read(tmp_path, monkeypatch, implementation, change):
    from pilot_infra.engine import model_manifest as local_manifest

    directory = model(tmp_path / "model")
    previously_hashed = directory / "custom_code.py"
    previously_hashed.write_text("version = 1\n")
    original = Path.open
    injected = False

    def open_with_change(path, mode="r", *args, **kwargs):
        nonlocal injected
        stream = original(path, mode, *args, **kwargs)
        if path.name == "model.safetensors" and mode == "rb" and not injected:
            injected = True
            if change == "added":
                (directory / "new_code.py").write_text("new module\n")
            else:
                previously_hashed.write_text("version = 2\n")
        return stream

    monkeypatch.setattr(Path, "open", open_with_change)
    with pytest.raises(ValueError, match="changed while"):
        (worker.model_manifest if implementation == "node" else local_manifest)(directory)
    assert injected


@pytest.mark.parametrize("implementation", ["node", "local"])
def test_model_manifest_rejects_an_unreadable_subdirectory(tmp_path, monkeypatch, implementation):
    from pilot_infra.engine import model_manifest as local_manifest

    directory = model(tmp_path / "model")
    blocked = directory / "unreadable"
    blocked.mkdir()
    original = os.scandir

    def scandir(path):
        if Path(path) == blocked:
            raise PermissionError("unreadable fixture")
        return original(path)

    monkeypatch.setattr(worker.os, "scandir", scandir)
    with pytest.raises(ValueError, match="completely inspected"):
        (worker.model_manifest if implementation == "node" else local_manifest)(directory)


@pytest.mark.skipif(os.name == "nt", reason="Node journal uses Linux fcntl and /proc")
def test_native_detached_import_survives_submit_exit_and_rejects_replay(tmp_path):
    root = tmp_path / "pilot-executor"
    root.mkdir()
    source = model(tmp_path / "model")
    (root / "pilot-executor.json").write_text(
        json.dumps({"machine_identity": worker.identity(), "owner_namespace": "fixture"})
    )
    operation_id = uuid.uuid4().hex
    request = {
        "action": "asset_prepare",
        "kind": "model",
        "asset_id": "model",
        "source": {"kind": "existing", "location": str(source)},
        "max_bytes": 1024,
        "machine_identity": worker.identity(),
        "boot_id": worker.boot(),
        "deadline": time.time() + 30,
    }
    command = [sys.executable, str(Path(worker.__file__).resolve()), "submit", str(root)]
    submitted = subprocess.run(
        command,
        input=json.dumps({"operation_id": operation_id, "request": request}),
        text=True,
        capture_output=True,
        check=True,
    )
    assert json.loads(submitted.stdout)["ok"]
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        row = worker.dispatch(root, "status", {"operation_id": operation_id})
        if row["status"] not in {"submitted", "running"}:
            break
        time.sleep(0.02)
    result = row.get("result") or {}
    assert row["status"] == "completed", (row["status"], row.get("error_type"), result.get("acquisition"))
    assert result["acquisition"] == "reused" and result["owned"] is False
    assert result["manifest"]["digest"] == worker.model_manifest(source)["digest"]
    first_pid = row["pid"]
    same = worker.dispatch(root, "submit", {"operation_id": operation_id, "request": request})
    assert same["pid"] == first_pid
    with pytest.raises(ValueError, match="reused"):
        worker.dispatch(
            root,
            "submit",
            {"operation_id": operation_id, "request": {**request, "asset_id": "changed"}},
        )
    assert source.exists()


def test_foreign_container_is_never_stopped(tmp_path, monkeypatch):
    root = tmp_path / "root"
    root.mkdir()
    task_id = uuid.uuid4().hex
    worker.atomic(
        worker.state_path(root, task_id),
        {
            "name": "owned",
            "labels": {"pilot.infra.task": task_id},
            "container_id": "expected",
            "resources": [],
        },
    )
    monkeypatch.setattr(
        worker,
        "inspect",
        lambda _: {"Id": "foreign", "Config": {"Labels": {"pilot.infra.task": "another"}}},
    )
    calls = []
    monkeypatch.setattr(worker, "docker", lambda args, **_: calls.append(args))
    with pytest.raises(ValueError, match="Foreign"):
        worker.stop_service(root, task_id)
    assert calls == []


def test_queued_stop_does_not_touch_a_replacement_launch(tmp_path, monkeypatch):
    task_id, old, new = uuid.uuid4().hex, uuid.uuid4().hex, uuid.uuid4().hex
    worker.atomic(worker.state_path(tmp_path, task_id), {
        "name": "replacement", "labels": {"pilot.infra.launch": new}, "resources": []})
    calls = []
    monkeypatch.setattr(worker, "inspect", lambda name: calls.append(name))
    for expected in (None, "invalid"):
        with pytest.raises(ValueError, match="identify the original"):
            worker.perform(tmp_path, {"action": "stop", "task_id": task_id, "expected_launch": expected}, old)
    for expected in ("", old):
        with pytest.raises(ValueError, match="launch changed"):
            worker.perform(tmp_path, {"action": "stop", "task_id": task_id, "expected_launch": expected}, old)
    assert not calls


@pytest.mark.skipif(os.name == "nt", reason="Node watchdog locking uses Linux fcntl")
def test_stale_watchdog_does_not_stop_replacement_after_waiting_for_lock(tmp_path, monkeypatch):
    import fcntl
    import threading

    task_id, old, new = uuid.uuid4().hex, uuid.uuid4().hex, uuid.uuid4().hex
    state = worker.state_path(tmp_path, task_id)
    first = {"name": "first", "labels": {"pilot.infra.launch": old}, "deadline": time.time() + 60}
    replacement = {"name": "replacement", "labels": {"pilot.infra.launch": new}, "deadline": time.time() + 60}
    worker.atomic(state, first)
    observed, calls = threading.Event(), []
    def cancelled(_root, operation_id, _deadline):
        assert operation_id == old
        observed.set()
        return True
    monkeypatch.setattr(worker, "cancelled", cancelled)
    monkeypatch.setattr(worker, "inspect", lambda name: calls.append(name))
    with (tmp_path / "node-mutation.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        thread = threading.Thread(target=worker.watch_service, args=(tmp_path, task_id, old))
        thread.start()
        assert observed.wait(5)
        worker.atomic(state, replacement)
        fcntl.flock(lock, fcntl.LOCK_UN)
    thread.join(timeout=5)
    assert not thread.is_alive() and not calls and json.loads(state.read_text()) == replacement


def test_old_watchdog_never_adopts_a_replacement_before_its_first_read(tmp_path, monkeypatch):
    task_id, old, new = uuid.uuid4().hex, uuid.uuid4().hex, uuid.uuid4().hex
    state = worker.state_path(tmp_path, task_id)
    replacement = {"name": "replacement", "labels": {"pilot.infra.launch": new}, "deadline": time.time() + 60}
    worker.atomic(state, replacement)
    monkeypatch.setattr(worker, "cancelled", lambda *_: pytest.fail("old watcher must not adopt a new launch"))
    worker.watch_service(tmp_path, task_id, old)
    assert json.loads(state.read_text()) == replacement


@pytest.mark.skipif(os.name == "nt", reason="Node mutation locking uses Linux fcntl")
def test_failed_old_launch_cleanup_does_not_touch_replacement(tmp_path, monkeypatch):
    import fcntl
    import threading
    from types import SimpleNamespace

    task_id, old, new = uuid.uuid4().hex, uuid.uuid4().hex, uuid.uuid4().hex
    state = worker.state_path(tmp_path, task_id)
    worker.atomic(state, {"name": "old", "labels": {"pilot.infra.launch": old}, "resources": []})
    row = worker.journal(tmp_path, old)
    worker.atomic(row, {"operation_id": old, "status": "submitted", "pid": 1, "request": {
        "action": "launch", "task_id": task_id, "deadline": time.time() + 60,
        "machine_identity": "machine", "boot_id": "boot"}})
    waiting, resume = threading.Event(), threading.Event()
    real_flock, acquisitions = fcntl.flock, 0
    def flock(lock, operation):
        nonlocal acquisitions
        acquisitions += 1
        if acquisitions == 2:
            waiting.set()
            assert resume.wait(5)
        return real_flock(lock, operation)
    monkeypatch.setattr(worker, "fcntl", SimpleNamespace(flock=flock, LOCK_EX=fcntl.LOCK_EX))
    monkeypatch.setattr(worker, "identity", lambda: "machine")
    monkeypatch.setattr(worker, "boot", lambda: "boot")
    monkeypatch.setattr(worker, "alive", lambda _: True)
    monkeypatch.setattr(worker, "perform", lambda *_: (_ for _ in ()).throw(ValueError("launch failed")))
    calls = []
    monkeypatch.setattr(worker, "inspect", lambda name: calls.append(name))
    thread = threading.Thread(target=worker.run_operation, args=(tmp_path, old))
    thread.start()
    assert waiting.wait(5)
    replacement = {"name": "replacement", "labels": {"pilot.infra.launch": new}, "resources": []}
    with (tmp_path / "node-mutation.lock").open("a") as lock:
        real_flock(lock, fcntl.LOCK_EX)
        worker.atomic(state, replacement)
        real_flock(lock, fcntl.LOCK_UN)
    resume.set()
    thread.join(timeout=5)
    assert not thread.is_alive() and not calls and json.loads(state.read_text()) == replacement
    assert json.loads(row.read_text())["status"] == "unknown"


@pytest.mark.parametrize("python_path", ["/opt/engine/python", "/opt/pilot-deps:/opt/engine/python"])
def test_image_probe_runs_with_configured_image_path_and_records_it(tmp_path, monkeypatch, python_path):
    from types import SimpleNamespace

    op = uuid.uuid4().hex
    image_id = "sha256:" + "a" * 64
    worker.atomic(worker.journal(tmp_path, op), {"operation_id": op})
    commands = []

    def docker(args, **_):
        commands.append(args)
        if args[:2] == ["image", "inspect"]:
            image = image_fixture()
            image.update(Id=image_id, Size=100, RepoDigests=[])
            return SimpleNamespace(returncode=0, stdout=json.dumps([image]))
        assert args[0] == "run"
        return SimpleNamespace(returncode=0, stdout=json.dumps({"modules": {"sglang": True}}))

    monkeypatch.setattr(worker, "docker", docker)
    result = worker.image_asset(tmp_path, {"source": {"kind": "existing", "location": image_id},
        "max_bytes": 1024, "probe_python_path": python_path}, op)
    command = next(args for args in commands if args[0] == "run")
    assert "PYTHONPATH=" + python_path in command
    assert "p.resolve()==p" in command[-1]
    assert repr(python_path.split(":")) in command[-1]
    assert result["environment"]["python_path"] == python_path
    assert result["runtime_fingerprint"] == worker.image_runtime_fingerprint(image_fixture())


@pytest.mark.parametrize("profile", ["sglang_pd", "sglang_ngram"])
def test_extended_pd_probe_is_bounded_and_never_gets_gpu_or_network(tmp_path, monkeypatch, profile):
    from types import SimpleNamespace

    op = uuid.uuid4().hex
    image = image_fixture()
    image.update(Size=100, RepoDigests=[])
    worker.atomic(worker.journal(tmp_path, op), {"operation_id": op})
    calls, capacity_checks = [], []
    monkeypatch.setattr(worker, "require_extended_image_probe_resources", lambda deadline: capacity_checks.append(deadline))
    def docker(args, **kwargs):
        calls.append((args, kwargs))
        if args[:2] == ["image", "inspect"]:
            return SimpleNamespace(returncode=0, stdout=json.dumps([image]))
        return SimpleNamespace(returncode=0, stdout=json.dumps({"modules": {"sglang": True},
            "cli_checks": {"sglang_rdma_map_import": True}}))
    monkeypatch.setattr(worker, "docker", docker)
    deadline = time.time() + 180
    result = worker.image_asset(tmp_path, {"source": {"kind": "existing", "location": image["Id"]},
        "max_bytes": 1024, "probe_profile": profile, "deadline": deadline}, op)
    command, options = next((args, kwargs) for args, kwargs in calls if args[0] == "run")
    assert capacity_checks == [deadline, deadline]
    assert command[command.index("--network") + 1] == "none" and "--read-only" in command
    assert command[command.index("--memory") + 1] == "4g"
    assert command[command.index("--cpus") + 1] == "2" and command[command.index("--pids-limit") + 1] == "128"
    assert "--gpus" not in command and "--device" not in command
    assert "MUSA_VISIBLE_DEVICES=-1" in command and "PILOT_IMAGE_PROBE_PROFILE=" + profile in command
    assert any(item.startswith("/jit:rw,nosuid,nodev,exec,") for item in command)
    assert options["timeout"] == 150 and result["environment"]["probe_profile"] == profile


@pytest.mark.parametrize("available,cpus,remaining,accepted", [
    (6 * 1024**3, 2, 180, True), (6 * 1024**3 - 1, 2, 180, False),
    (8 * 1024**3, 1, 180, False), (8 * 1024**3, 2, 154, False),
])
def test_extended_probe_requires_host_capacity_and_deadline(monkeypatch, available, cpus, remaining, accepted):
    from types import SimpleNamespace

    monkeypatch.setattr(worker, "Path", lambda _: SimpleNamespace(read_text=lambda: f"MemAvailable: {available // 1024} kB\n"))
    monkeypatch.setattr(worker.os, "sched_getaffinity", lambda _: set(range(cpus)), raising=False)
    monkeypatch.setattr(worker.time, "time", lambda: 1000)
    if accepted:
        worker.require_extended_image_probe_resources(1000 + remaining)
    else:
        with pytest.raises(ValueError):
            worker.require_extended_image_probe_resources(1000 + remaining)


@pytest.mark.parametrize("defect", ["missing", "symlink"])
def test_image_probe_rejects_a_bad_second_directory(tmp_path, monkeypatch, defect):
    from types import SimpleNamespace

    op = uuid.uuid4().hex
    image = image_fixture()
    image.update(Size=100, RepoDigests=[])
    worker.atomic(worker.journal(tmp_path, op), {"operation_id": op})
    commands = []
    def docker(args, **_):
        commands.append(args)
        if args[:2] == ["image", "inspect"]:
            return SimpleNamespace(returncode=0, stdout=json.dumps([image]))
        return SimpleNamespace(returncode=0, stdout=json.dumps({"modules": {"sglang": True}}))
    monkeypatch.setattr(worker, "docker", docker)
    worker.image_asset(tmp_path, {"source": {"kind": "existing", "location": image["Id"]},
        "max_bytes": 1024, "probe_python_path": "/opt/good:/opt/bad"}, op)
    code = next(args[-1] for args in commands if args[0] == "run").split(worker.IMAGE_PROBE, 1)[0]
    checked = []
    class ImagePath:
        def __init__(self, path):
            self.path = path
            checked.append(path)
        def is_dir(self):
            return self.path != "/opt/bad" or defect != "missing"
        def resolve(self):
            return object() if self.path == "/opt/bad" and defect == "symlink" else self
    with monkeypatch.context() as patch:
        patch.setitem(sys.modules, "pathlib", SimpleNamespace(Path=ImagePath))
        with pytest.raises(AssertionError, match="unavailable or symbolic"):
            exec(code, {})
    assert checked == ["/opt/good", "/opt/bad"]


@pytest.mark.parametrize(("requested", "checked"), [
    ("/opt/engine/python", "/opt/other"),
    ("/opt/deps:/opt/engine", "/opt/engine:/opt/deps"),
])
def test_remote_launch_rejects_path_not_checked_with_image(tmp_path, monkeypatch, requested, checked):
    monkeypatch.setattr(worker, "docker", lambda *_a, **_k: pytest.fail("unverified image must not run"))
    request = {"task_id": uuid.uuid4().hex, "recipe": {"python_path": requested},
               "candidate": {"serving": {}}, "image": {"environment": {"python_path": checked}}}
    with pytest.raises(ValueError, match="differs from its non-root probe"):
        worker.launch(tmp_path, request, uuid.uuid4().hex)


@pytest.mark.parametrize("mode", ["resume", "ignored", "wrong_range", "corrupt_prefix", "expired",
    pytest.param("rate_limited", marks=pytest.mark.pilot_scenario("resource_selection", workflow="asset_lifecycle"))])
def test_interrupted_model_download_resumes_only_approved_pinned_content(tmp_path, monkeypatch, mode):
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from threading import Thread

    data = b'{"model_type":"llama"}'
    material = {"config.json": data, "tokenizer.json": b"{}", "model.safetensors": b"weights" * 200}
    files = [{"path": name, "bytes": len(blob), "hash": hashlib.sha256(blob).hexdigest()} for name, blob in material.items()]
    revision = "a" * 40
    manifest = {"files": files, "revision": revision, "bytes": sum(map(len, material.values()))}
    monkeypatch.setattr(worker, "resolve_model", lambda *_: manifest)
    requests = []

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            name = self.path.rsplit("/", 1)[-1]
            byte_range = self.headers.get("Range")
            requests.append((name, byte_range))
            blob = material[name]
            if mode == "rate_limited" and len(requests) == 2:
                self.send_response(429)
                self.send_header("Retry-After", "60")
                self.end_headers()
                return
            if byte_range and mode != "ignored":
                self.send_response(206)
                start = 3 if mode == "wrong_range" else 4
                self.send_header("Content-Range", f"bytes {start}-{len(blob)-1}/{len(blob)}")
                blob = blob[4:]
            else:
                self.send_response(200)
            self.send_header("Content-Length", str(len(blob)))
            self.end_headers()
            self.wfile.write(blob[:4] if len(requests) == 1 else blob)

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Source) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            source = {"kind": "huggingface", "endpoint": f"http://127.0.0.1:{server.server_port}",
                      "location": "owner/model", "revision": revision}
            request = {"source": source, "asset_id": "model", "max_bytes": 2048, "allow_download": True,
                       "deadline": time.time() + 30}
            def prepare(**changes):
                op = uuid.uuid4().hex
                worker.atomic(worker.journal(tmp_path, op), {"operation_id": op})
                return worker.download_model(tmp_path, {**request, **changes}, op)

            with pytest.raises(EOFError):
                prepare()
            partial, = (tmp_path / "assets").rglob("*.part")
            assert partial.read_bytes() == data[:4]
            with pytest.raises(worker.AssetUnavailable):
                prepare(allow_download=False)
            with pytest.raises(ValueError, match="scope"):
                prepare(max_bytes=manifest["bytes"]-1)
            if mode == "expired":
                with pytest.raises(InterruptedError):
                    prepare(deadline=time.time()-1)
                assert len(requests) == 1
                return
            if mode == "wrong_range":
                with pytest.raises(worker.AssetIntegrityError, match="range"):
                    prepare()
                assert partial.read_bytes() == data[:4]
                return
            if mode == "corrupt_prefix":
                partial.write_bytes(b"xxxx")
                with pytest.raises(worker.AssetIntegrityError, match="hash mismatch"):
                    prepare()
                assert not partial.exists()
            if mode == "rate_limited":
                with pytest.raises(worker.urllib.error.HTTPError) as failure:
                    prepare()
                assert worker.model_source_retry(failure.value, 1000.1) == {"http_status": 429, "not_before_epoch": 1061}
                failure.value.close()
                assert partial.read_bytes() == data[:4]
            result = prepare()
            assert (Path(result["path"]) / "config.json").read_bytes() == data
            assert requests[:2] == [("config.json", None), ("config.json", "bytes=4-")]
            assert result["resumed_bytes"] == (4 if mode in ("resume", "rate_limited") else 0)
            assert result["downloaded_bytes"] == manifest["bytes"] - result["resumed_bytes"]
            assert not list((tmp_path / "assets").rglob("*.part"))
        finally:
            server.shutdown()
            thread.join()


def test_model_source_throttling_settles_the_original_operation_with_verified_progress(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from urllib.error import HTTPError

    op = uuid.uuid4().hex
    request = {"action": "asset_prepare", "kind": "model", "source": {"kind": "huggingface"},
               "deadline": time.time() + 60, "boot_id": "boot", "machine_identity": "node"}
    path = worker.journal(tmp_path, op)
    worker.atomic(path, {"request": request, "pid": 1, "status": "submitted"})
    monkeypatch.setattr(worker, "alive", lambda _: True)
    monkeypatch.setattr(worker, "identity", lambda: "node")
    monkeypatch.setattr(worker, "boot", lambda: "boot")
    monkeypatch.setattr(worker, "fcntl", SimpleNamespace(flock=lambda *_: None, LOCK_EX=1))
    def throttled(*_):
        worker.atomic(path, {**json.loads(path.read_text()), "progress": {"downloaded_bytes": 300}})
        raise HTTPError("https://example.invalid/model", 429, "Too Many Requests", {"Retry-After": "60"}, None)
    monkeypatch.setattr(worker, "perform", throttled)
    worker.run_operation(tmp_path, op)
    row = json.loads(path.read_text())
    assert row["status"] == "failed" and row["progress"] == {"downloaded_bytes": 300}
    assert row["source_retry"]["http_status"] == 429 and row["ended_at"] + 59 <= row["source_retry"]["not_before_epoch"] <= row["ended_at"] + 61


@pytest.mark.parametrize(("corrupt", "slow"), [(False, False), (True, False), ("low_disk", False), (False, True)])
def test_fixed_download_checks_bytes_hash_and_reuses_verified_cache(tmp_path, monkeypatch, corrupt, slow):
    contents = {
        "config.json": b'{"model_type":"llama"}',
        "tokenizer.json": b"{}",
        "model.safetensors": b"fixture weights",
    }
    files = [
        {"path": name, "bytes": len(data), "hash": hashlib.sha256(data).hexdigest()}
        for name, data in contents.items()
    ]
    manifest = {
        "revision": "a" * 40,
        "bytes": sum(len(b) for b in contents.values()),
        "files": files,
    }
    monkeypatch.setattr(worker, "resolve_model", lambda *_: manifest)
    calls = []
    snapshots = []
    if slow:
        from itertools import count
        from types import SimpleNamespace

        clock = count(0, 3)
        monkeypatch.setattr(worker, "time", SimpleNamespace(time=time.time, sleep=time.sleep, monotonic=lambda: next(clock)))
        save = worker.atomic
        def capture(path, value):
            if "progress" in value:
                snapshots.append(dict(value["progress"]))
            return save(path, value)
        monkeypatch.setattr(worker, "atomic", capture)
    if corrupt == "low_disk":
        from types import SimpleNamespace

        readings = iter([1024**3, 64])
        monkeypatch.setattr(
            worker.shutil, "disk_usage", lambda _: SimpleNamespace(free=next(readings))
        )

    def fetch(request, **_):
        name = request.full_url.rsplit("/", 1)[-1]
        calls.append(name)
        data = contents[name]
        class SlowResponse(io.BytesIO):
            def read(self, size=-1):
                return super().read(min(4, size))
        response = SlowResponse if slow else io.BytesIO
        return response(b"x" * len(data) if corrupt is True else data)

    monkeypatch.setattr(worker.urllib.request, "urlopen", fetch)
    op = uuid.uuid4().hex
    worker.atomic(worker.journal(tmp_path, op), {"operation_id": op})
    request = {
        "source": {
            "kind": "huggingface",
            "endpoint": "https://huggingface.co",
            "location": "owner/model",
            "revision": "a" * 40,
        },
        "asset_id": "model",
        "max_bytes": 1024,
        "allow_download": True,
        "deadline": time.time() + 30,
    }
    if corrupt:
        with pytest.raises(
            ValueError, match="reserve exhausted" if corrupt == "low_disk" else "hash mismatch"
        ):
            worker.download_model(tmp_path, request, op)
        assert not list((tmp_path / "assets").rglob("*.safetensors"))
    else:
        first = worker.download_model(tmp_path, request, op)
        if slow:
            assert any(row["downloaded_bytes"] < row["received_bytes"] < row["expected_bytes"] for row in snapshots)
            assert snapshots[-1] == {"downloaded_bytes": manifest["bytes"], "received_bytes": manifest["bytes"],
                                     "expected_bytes": manifest["bytes"]}
        monkeypatch.setattr(worker, "resolve_model", lambda *_: pytest.fail("upstream metadata accessed"))
        with monkeypatch.context() as patch:
            patch.setattr(worker.shutil, "disk_usage", lambda *_: pytest.fail("cache hit requested storage"))
            second = worker.download_model(tmp_path, {**request, "asset_id": "another", "allow_download": False}, op)
        assert first["manifest"] == second["manifest"] and len(calls) == len(files)
        assert (first["acquisition"], second["acquisition"]) == ("downloaded", "reused")
        assert first["manifest"]["bytes"] == manifest["bytes"]
        assert first["path"] == second["path"] and second["downloaded_bytes"] == 0
        path = Path(first["path"]) / "tokenizer.json"
        path.chmod(0o644)
        path.write_bytes(b"[]")
        with pytest.raises(worker.AssetIntegrityError):
            worker.download_model(tmp_path, request, op)
        path.unlink()
        with pytest.raises(worker.AssetUnavailable):
            worker.download_model(tmp_path, {**request, "allow_download": False}, op)
        from types import SimpleNamespace

        monkeypatch.setattr(worker.shutil, "disk_usage", lambda *_: SimpleNamespace(free=512*1024**2 + 2))
        repaired = worker.download_model(tmp_path, request, op)
        assert repaired["downloaded_bytes"] == 2 and repaired["manifest"] == first["manifest"]
        assert calls == list(contents) + ["tokenizer.json"]


@pytest.mark.parametrize("case", ["present", "absent", "denied", "wrong_repo", "approved_miss"])
def test_oci_local_identity_precedes_upstream_access(tmp_path, monkeypatch, case):
    from types import SimpleNamespace

    ref = "org/engine@sha256:" + "b" * 64
    image = image_fixture()
    image.update(RepoDigests=["docker.io/" + ref] if case != "wrong_repo" else [], Size=100)
    op = uuid.uuid4().hex
    worker.atomic(worker.journal(tmp_path, op), {})
    commands = []
    def docker(args, **_):
        commands.append(args)
        if args[:2] == ["image", "inspect"]:
            if case in {"absent", "approved_miss", "denied"}:
                error = "permission denied" if case == "denied" else "Error: No such image: " + ref
                return SimpleNamespace(returncode=1, stderr=error)
            return SimpleNamespace(returncode=0, stdout=json.dumps([image]))
        if args[:2] == ["manifest", "inspect"] and case == "approved_miss":
            return SimpleNamespace(stdout=json.dumps({"layers": [{"size": 2048}]}))
        assert case == "present" and args[0] == "run" and args[args.index("--pull")+1] == "never"
        return SimpleNamespace(stdout="{}")
    monkeypatch.setattr(worker, "docker", docker)
    request = {"source":{"kind":"oci","location":ref},"allow_download":case in {"approved_miss","denied"},
               "max_bytes":1024}
    if case == "present":
        result = worker.image_asset(tmp_path, request, op)
        assert result["owned"] is False and result["acquisition"] == "reused"
    else:
        with pytest.raises(ValueError, match={"absent":"approval","denied":"inventory","wrong_repo":"manifest",
                                             "approved_miss":"budget"}[case]):
            worker.image_asset(tmp_path, request, op)
    assert len(commands) == (2 if case in {"present","approved_miss"} else 1)


@pytest.mark.parametrize("case", ["available", "busy", "reserved", "network"])
def test_device_probe_rechecks_occupancy_and_binds_only_reviewed_devices(tmp_path, monkeypatch, case):
    from types import SimpleNamespace
    image = {**image_fixture(), "Size": 100}
    op = uuid.uuid4().hex
    worker.atomic(worker.journal(tmp_path, op), {})
    request = {"source": {"kind":"existing", "location": image["Id"]}, "probe_profile":"sglang_pd",
               "deadline":time.time()+600, "allow_download":case == "network", "max_bytes":1024,
               "probe_gpu":{"id":3, "device_templates":["/dev/mtgpu.{index}"], "shared_devices":[]}}
    monkeypatch.setattr(worker, "local_image", lambda _: image)
    monkeypatch.setattr(worker, "require_extended_image_probe_resources", lambda *_: None)
    monkeypatch.setattr(worker, "musa_capacity", lambda: ({3: 16384}, {3} if case == "busy" else set()))
    if case == "reserved":
        worker.atomic(tmp_path / "locks/musa-3.json", {"task_id":"other"})
    def bindings(ids, templates, shared):
        assert ids == [3] and templates == ["/dev/mtgpu.{index}"] and shared == []
        return {"devices":["/dev/mtgpu.3","/dev/dri/renderD130"],"visible_ids":["0"],"groups":[27]}
    monkeypatch.setattr(worker, "musa_device_bindings", bindings)
    monkeypatch.setattr(worker, "inspect", lambda _: None)
    calls = []
    def docker(argv, **kwargs):
        calls.append(argv)
        return SimpleNamespace(stdout=json.dumps({"cli_checks":{"sglang_server_help":True}}))
    monkeypatch.setattr(worker, "docker", docker)
    if case != "available":
        with pytest.raises(ValueError, match="occupied|local-only"):
            worker.image_asset(tmp_path, request, op)
        assert not calls
        return
    out = worker.image_asset(tmp_path, request, op)
    assert out["probe_gpu_id"] == 3 and out["environment"]["probe_accelerator"] == "musa"
    argv, = calls
    for flag, value in [("--network","none"),("--user","65534:65534"),("--pull","never"),("--cap-drop","ALL")]:
        assert argv[argv.index(flag)+1] == value
    assert argv.count("--device") == 2 and "MUSA_VISIBLE_DEVICES=0" in argv
    assert worker.LEASE_SUPERVISOR in argv and "torch.musa.device_count()==1" in argv[-1]


@pytest.mark.parametrize("defect", ["valid", "hash", "escape", "link", "mounted", "wrong_image"])
def test_reviewed_runtime_packages_are_verified_before_publication(tmp_path, monkeypatch, defect):
    cid = "a" * 64
    image = "sha256:" + "2" * 64
    folder = tmp_path / "fixture"
    folder.mkdir()
    (folder / "fixed.py").write_bytes(b"integer = 42\n")
    signature, size = worker.package_manifest(folder)
    material = {"container_id":cid, "image_id":image, "entries":["fixed.py"], "max_bytes":size,
                "manifest_sha256":signature, "site_packages":"/opt/.venv/lib/python3.10/site-packages"}
    source = {"Id":cid, "Image":image, "Mounts":[]}
    if defect == "mounted":
        source["Mounts"] = [{"Destination":"/opt/.venv"}]
    if defect == "wrong_image":
        source["Image"] = "sha256:" + "3" * 64
    monkeypatch.setattr(worker, "inspect", lambda _: source)
    def copy_archive(_cid, _location, output, _limit, _timeout):
        with tarfile.open(fileobj=output, mode="w") as archive:
            entry = tarfile.TarInfo("fixed.py" if defect != "escape" else "fixed.py/../foreign")
            if defect == "link":
                entry.type = tarfile.SYMTYPE
            data = b"integer = 43\n" if defect == "hash" else b"integer = 42\n"
            entry.size = 0 if defect == "link" else len(data)
            archive.addfile(entry, io.BytesIO(data))
        output.seek(0)
    monkeypatch.setattr(worker, "copy_package_archive", copy_archive)
    if defect == "valid":
        path = worker.prepare_packages(tmp_path, material, image, time.time()+30)
        assert path.joinpath("fixed.py").read_bytes() == (folder / "fixed.py").read_bytes()
        monkeypatch.setattr(worker, "inspect", lambda *_: pytest.fail("verified local bundle must be reusable"))
        assert worker.prepare_packages(tmp_path, material, image, time.time()+30) == path
    else:
        with pytest.raises(ValueError):
            worker.prepare_packages(tmp_path, material, image, time.time()+30)
        assert not (tmp_path / "runtime-packages" / signature).exists()


def test_selected_wheel_records_only_index_reviewed_files(tmp_path, monkeypatch):
    from importlib.metadata import Distribution

    cid, image = "c"*64, "sha256:"+"a"*64
    info = "grammar-1.0.dist-info"
    rows = {info+"/METADATA": b"Name: grammar\nVersion: 1.0\n",
            info+"/RECORD": b"grammar/libgrammar.so,,\n../../../bin/tool,,\nother/private,,\ngrammar/libgrammar.so,,\n",
            "grammar/libgrammar.so": b"fixture"}
    def archive_for(_cid, location, output, _limit, _timeout):
        with tarfile.open(fileobj=output, mode="w") as archive:
            for name, data in rows.items():
                if name.split("/")[0] == Path(location).name:
                    member = tarfile.TarInfo(name)
                    member.size = len(data)
                    archive.addfile(member, io.BytesIO(data))
        output.seek(0)
    monkeypatch.setattr(worker,"copy_package_archive",archive_for)
    monkeypatch.setattr(worker,"inspect",lambda _: {"Id":cid,"Image":image,"Mounts":[]})
    material = {"image_id":image,"container_id":cid,"site_packages":"/env/site-packages",
                "entries":[info,"grammar"],"max_bytes":1024}
    def prepare(spec):
        measured = worker.prepare_packages(tmp_path,spec,image,time.time()+30,preview=True)
        target = worker.prepare_packages(tmp_path,{**spec,"max_bytes":measured["bytes"],
            "manifest_sha256":measured["manifest_sha256"]},image,time.time()+30)
        return measured,target
    old,old_path = prepare(material)
    assert not (old_path/info/"RECORD").exists()
    current,path = prepare({**material,"include_wheel_records":True})
    assert old["manifest_sha256"] != current["manifest_sha256"] and current["files"] == 3
    files = Distribution.at(path/info).files
    assert [str(item) for item in files] == ["grammar/libgrammar.so",info+"/RECORD"]
    assert files[0].locate().read_bytes() == b"fixture" and files[0].size == 7
    with pytest.raises(ValueError, match="budget"):
        worker.prepare_packages(tmp_path,{**material,"include_wheel_records":True,"max_bytes":old["bytes"]},
                                image,time.time()+30,preview=True)


def test_package_manifest_accepts_reviewed_large_geometry_and_rejects_overages_before_hashing(tmp_path, monkeypatch):
    # Exercise file-count and byte budgets independently using a synthetic large package.
    files, total = 32_001, 1_374_000_017
    size, extra = divmod(total, files)
    tree = {f"chosen/{i}.py": (1, i+1, 0o100444, size + (i < extra), 1, 1) for i in range(files)}
    calls = []
    def snapshot(_directory, *, max_entries):
        calls.append(max_entries)
        return tree

    monkeypatch.setattr(worker, "model_tree_snapshot", snapshot)
    hashes = []
    def hash_file(path, _, *, max_bytes):
        hashes.append(max_bytes)
        return "a"*64

    monkeypatch.setattr(worker, "sha", hash_file)
    bounds = {"max_files":files, "max_bytes":total, "max_file_bytes":150_000_000}
    for key, too_small in (("max_bytes", total-1), ("max_files", files-1), ("max_file_bytes", size)):
        with pytest.raises(ValueError, match="budget"):
            worker.package_manifest(tmp_path, **{**bounds, key:too_small})
        assert not hashes
    signature, used = worker.package_manifest(tmp_path, **bounds)
    assert len(signature) == 64 and used == total == sum(hashes)
    assert len(hashes) == files and all(c == 2 * files or c == 2 * (files-1) for c in calls)


@pytest.mark.parametrize("case", ["file_count", "single_file", "disk_budget", "archive_headers", "reuse_tighter"])
def test_expanded_package_staging_enforces_each_budget_and_publishes_only_verified_bytes(tmp_path, monkeypatch, case):
    from types import SimpleNamespace

    cid, image = "a"*64, "sha256:"+"b"*64
    material = {"container_id":cid, "image_id":image, "site_packages":"/env/site-packages",
                "entries":["chosen"], "max_bytes":1_400_000_000, "max_file_bytes":150_000_000, "max_files":32_001}
    monkeypatch.setattr(worker, "inspect", lambda _: {"Id":cid, "Image":image, "Mounts":[]})
    monkeypatch.setattr(worker.shutil, "disk_usage", lambda _: SimpleNamespace(free=(1 if case=="disk_budget" else 6*1024**3)))
    def copy_archive(_cid, _location, stream, limit, _timeout):
        assert case != "disk_budget"
        with tarfile.open(fileobj=stream, mode="w") as archive:
            for name in ["chosen/first.py", "chosen/second.py"]:
                item = tarfile.TarInfo(name)
                item.size = 3
                archive.addfile(item, io.BytesIO(b"abc"))
        assert stream.tell() <= limit
        stream.seek(0)

    monkeypatch.setattr(worker, "copy_package_archive", copy_archive)
    if case == "archive_headers":
        stream = io.BytesIO()
        copy_archive(cid,"/env/site-packages/chosen",stream,1024**2,10)
        with pytest.raises(ValueError, match="member budget"):
            worker.unpack_package(stream, "chosen", tmp_path, {"bytes":20, "file_bytes":5, "files":3, "members":1})
        return
    if case == "file_count":
        material["max_files"] = 1
    if case == "single_file":
        material["max_file_bytes"] = 2
    if case != "reuse_tighter":
        with pytest.raises(ValueError):
            worker.prepare_packages(tmp_path, material, image, time.time()+30, preview=True)
        assert not (tmp_path / "runtime-packages").exists()
        return
    preview = worker.prepare_packages(tmp_path, material, image, time.time()+30, preview=True)
    source = {**material,"manifest_sha256":preview["manifest_sha256"]}
    target = worker.prepare_packages(tmp_path, source, image, time.time()+30)
    monkeypatch.setattr(worker, "copy_package_archive", lambda *_:pytest.fail("cache hit must not copy"))
    assert worker.prepare_packages(tmp_path, source, image, time.time()+30) == target
    with pytest.raises(ValueError, match="budget"):
        worker.prepare_packages(tmp_path, {**source, "max_files":1}, image, time.time()+30)
    with pytest.raises(ValueError, match="unselected"):
        worker.prepare_packages(tmp_path, {**source, "entries":["different"]}, image, time.time()+30)
    assert (target/"chosen"/"second.py").read_bytes() == b"abc"


@pytest.mark.parametrize("case", ["cancel", "deadline", "unknown"])
def test_orphaned_worker_does_not_wait_forever_or_launch(tmp_path, monkeypatch, case):
    from threading import Thread

    root = tmp_path / "pilot-executor"
    root.mkdir()
    op, task_id = uuid.uuid4().hex, uuid.uuid4().hex
    request = {"action": "launch", "task_id": task_id,
               "deadline": time.time() - 1 if case == "deadline" else time.time() + 30}
    path = worker.journal(root, op)
    worker.atomic(path, {"operation_id": op, "request": request,
                         "status": "unknown" if case == "unknown" else "submitted"})
    if case == "cancel":
        (root / "operations" / (op + ".cancel")).touch()
    effects = []
    monkeypatch.setattr(worker, "perform", lambda *_: effects.append("effect"))
    thread = Thread(target=worker.run_operation, args=(root, op), daemon=True)
    thread.start()
    thread.join(timeout=1)
    assert not thread.is_alive()
    assert json.loads(path.read_text())["status"] in {"cancelled", "failed"}
    assert not effects and not (root / "services").exists()
