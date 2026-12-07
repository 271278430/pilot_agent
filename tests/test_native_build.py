"""Native dependency source, authority, sandbox, artifact and original-operation contracts."""

import hashlib
import io
import json
import sys
import tarfile
from contextlib import contextmanager, nullcontext
from types import SimpleNamespace

import pytest

from pilot_core.storage import StorageLayout
from pilot_infra import native_build as owner
from pilot_infra import native_build_guest as guest
from pilot_infra import native_build_worker as worker
from pilot_infra.fleet_transport import cleanup_blocker


def packed(tmp_path, name="release/src/file.cc", kind=tarfile.REGTYPE):
    path = tmp_path / "upstream.tar.gz"
    with tarfile.open(path, "w:gz") as tar:
        m = tarfile.TarInfo(name)
        m.type = kind
        if kind == tarfile.REGTYPE:
            m.size = 3
            tar.addfile(m, io.BytesIO(b"abc"))
        else:
            m.linkname = "unrelated"
            tar.addfile(m)
    return path, {
        "key": "library",
        "root_directory": "release",
        "sha256": worker.checksum(path),
        "size_bytes": path.stat().st_size,
    }


@pytest.mark.parametrize(
    "name,kind",
    [
        ("release/../outside", tarfile.REGTYPE),
        ("release/x", tarfile.SYMTYPE),
        ("release/x", tarfile.LNKTYPE),
        ("wrong/src", tarfile.REGTYPE),
        ("release/dev", tarfile.CHRTYPE),
    ],
)
def test_verified_archive_cannot_escape_source_or_introduce_links(tmp_path, name, kind):
    path, row = packed(tmp_path, name, kind)
    with pytest.raises(ValueError, match="archive"):
        worker.unpack(path, row, tmp_path / "source", {"bytes": 0, "entries": 0})
    assert not (tmp_path / "outside").exists()


def test_source_extraction_pins_bytes_and_uncompressed_budget(tmp_path):
    path, row = packed(tmp_path)
    with pytest.raises(ValueError, match="SHA-256"):
        worker.unpack(
            path, {**row, "sha256": "0" * 64}, tmp_path / "bad", {"bytes": 0, "entries": 0}
        )
    with pytest.raises(ValueError, match="budget"):
        worker.unpack(path, row, tmp_path / "large", {"bytes": 480 * worker.MIB, "entries": 0})
    budget = {"bytes": 0, "entries": 0}
    worker.unpack(path, row, tmp_path / "source", budget)
    assert (tmp_path / "source/src/file.cc").read_bytes() == b"abc" and budget["bytes"] == 3


def scope():
    return {
        "task_id": "2" * 32,
        "owner_namespace": "3" * 64,
        "image_id": "sha256:" + "a" * 64,
        "python": "/usr/bin/python3",
    }


def test_exact_sandbox_has_no_writable_host_mount_or_devices(tmp_path):
    plan = scope()
    args = worker.create_args(plan, tmp_path, 0, 0, 1750)
    for arg in (
        "--network=none",
        "--ipc=none",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--runtime=runc",
        "--pull=never",
        "--cpus=2",
        "--memory=8g",
        "--memory-swap=8g",
        "--pids-limit=256",
        "--log-driver=none",
        "--restart=no",
        "65534:65534",
        "MUSA_VISIBLE_DEVICES=-1",
    ):
        assert arg in args
    mounts = [args[i + 1] for i, v in enumerate(args) if v == "--mount"]
    assert len(mounts) == 4 and all(",readonly," in v for v in mounts)
    assert not any(v.startswith(("--privileged", "--device", "--gpus")) for v in args)
    assert args[-6:] == [plan["python"], plan["image_id"], "-I", "-B", "/native-build.py", "1750"]


@pytest.mark.parametrize(
    "drift",
    [None, "writable_bind", "gpu", "quota", "network", "unbounded", "foreign_volume", "root"],
)
def test_created_daemon_sandbox_is_verified_before_start(tmp_path, monkeypatch, drift):
    monkeypatch.setattr(worker.os, "getuid", lambda: 1000, raising=False)
    monkeypatch.setattr(worker.os, "getgid", lambda: 1001, raising=False)
    host = {
        "Privileged": False,
        "ReadonlyRootfs": True,
        "NetworkMode": "none",
        "IpcMode": "none",
        "Runtime": "runc",
        "CapDrop": ["ALL"],
        "SecurityOpt": ["no-new-privileges:true"],
        "LogConfig": {"Type": "none"},
        "NanoCpus": 2_000_000_000,
        "Memory": 8 * 1024**3,
        "MemorySwap": 8 * 1024**3,
        "PidsLimit": 256,
        "Tmpfs": {"/workspace": "rw,nosuid,nodev,size=5g", "/tmp": "rw,nosuid,nodev,size=96m"},
    }
    data = {
        "Config": {"User": "1000:1001"},
        "HostConfig": host,
        "Mounts": [
            {"Type": "bind", "RW": False, "Destination": dest, "Source": str(tmp_path / key)}
            for key, dest in [
                ("mooncake", "/source"),
                ("pybind11", "/source/extern/pybind11"),
                ("yalantinglibs", "/ylt"),
                ("guest.py", "/native-build.py"),
            ]
        ],
    }
    if drift == "writable_bind":
        data["Mounts"][0]["RW"] = True
    elif drift == "gpu":
        host["DeviceRequests"] = [{"Capabilities": [["gpu"]]}]
    elif drift == "quota":
        host["PidsLimit"] = 0
    elif drift == "network":
        host["NetworkMode"] = "bridge"
    elif drift == "unbounded":
        host["Tmpfs"]["/workspace"] = "rw,nosuid,nodev"
    elif drift == "foreign_volume":
        data["Mounts"].append({"Type": "volume", "Destination": "/other"})
    elif drift == "root":
        data["Config"]["User"] = "0:0"
    with pytest.raises(ValueError) if drift else nullcontext():
        assert worker.sandbox_receipt(data, tmp_path)["gpu_devices"] == 0


def header():
    rows, data = [], []
    for name in ("engine.cpython-310-x86_64-linux-gnu.so", "libasio.so"):
        content = b"\x7fELF" + name.encode()
        rows.append(
            {
                "name": name,
                "size_bytes": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
            }
        )
        data.append(content)
    return {
        "ok": True,
        "stage": "import",
        "artifacts": rows,
        "closure": ["libmusart.so.4"],
        "transfer_engine_methods": {"batch_transfer_sync_write": True},
        "package_initializer_sha256": "1157d52b8718ac07fbc1a38af57f6943c26e97c6eca87c6b44449bf52bb73b10",
        "session_header_abi": {
            "size_bytes": 24,
            "opcode_offset": 16,
            "v2_opcode_flag": 128,
            "ack_magic": "MCTV",
            "header_sha256": "9597a6595db0a15b9789ffa031cbb3db5bc0fe709b1ee3ce8caafb928383c245",
            "definition_sha256": "52c00588f4b57d34589ec49008466907f10e70c9659d14742949e70754b0599a",
            "compile_command_sha256": "1" * 64,
        },
        "python": "3.10.12",
    }, data


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "truncated",
        "changed",
        "extra",
        "path",
        "oversize",
        "not_elf",
        "missing_abi",
        "opcode_layout",
    ],
)
def test_export_validates_exact_artifacts_and_complete_framing(tmp_path, fault):
    h, bins = header()
    rows = h["artifacts"]
    if fault == "truncated":
        bins.pop()
    elif fault == "changed":
        rows[0]["sha256"] = "0" * 64
    elif fault == "extra":
        bins.append(b"surprise")
    elif fault == "path":
        rows[0]["name"] = "../engine.so"
    elif fault == "oversize":
        rows[0]["size_bytes"] = 100 * worker.MIB
    elif fault == "not_elf":
        bins[0] = b"!!!!" + bins[0][4:]
    elif fault == "missing_abi":
        del h["session_header_abi"]
    elif fault == "opcode_layout":
        h["session_header_abi"]["opcode_offset"] = 20
    payload = io.BytesIO(json.dumps(h).encode() + b"\n" + b"".join(bins))
    partial = tmp_path / "partial"
    with pytest.raises(ValueError) if fault else nullcontext():
        result = worker.read_guest(payload, partial)
        assert result["status"] == "completed" and len(list(partial.iterdir())) == 2
        assert all(worker.checksum(partial / r["name"]) == r["sha256"] for r in rows)


def test_failed_build_returns_bounded_diagnostics_without_artifacts(tmp_path):
    data = json.dumps({"ok": False, "stage": "configure", "log_tail": "x" * 9000}).encode() + b"\n"
    result = worker.read_guest(io.BytesIO(data), tmp_path / "partial")
    assert result["status"] == "failed" and result["stage"] == "configure"
    assert len(result["log_tail"]) == 8000 and not (tmp_path / "partial").exists()


def test_abi_assertions_compile_inside_the_reviewed_tcp_translation_unit(tmp_path, monkeypatch):
    source = tmp_path / "tcp_transport.cpp"
    source.write_text("fixture")
    definition = b"struct SessionHeader { uint64_t size; uint64_t addr; uint8_t opcode; };"
    source.with_name("tcp_transport_session_impl.h").write_bytes(definition)
    commands = tmp_path / "compile_commands.json"
    flags = ["c++", "-std=c++20", "-DUSE_MUSA", "-O2", "-o", "original.o", "-c", str(source)]
    commands.write_text(
        json.dumps([{"arguments": flags, "file": str(source), "directory": str(tmp_path)}])
    )
    called = []

    def compiler(argv, cwd):
        wrapper = tmp_path / "tcp-session-layout.cpp"
        assert argv == ["c++", "-std=c++20", "-DUSE_MUSA", "-O2", "-fsyntax-only", str(wrapper)]
        assert f'#include "{source.as_posix()}"' in wrapper.read_text()
        assert "offsetof(mooncake::SessionHeader,opcode)==16" in wrapper.read_text()
        called.append(cwd)

    with pytest.raises(ValueError, match="source identity"):
        guest.session_header_abi(source, commands, tmp_path, compiler)
    monkeypatch.setattr(guest, "SESSION_HEADER_SHA256", worker.sha(definition))
    result = guest.session_header_abi(source, commands, tmp_path, compiler)
    assert called == [str(tmp_path)] and result["definition_sha256"] == worker.sha(definition)


@pytest.mark.parametrize(
    "change", ["software", "containers", "assets", "cpu", "ram", "disk", "duration", "stale", None]
)
def test_native_admission_enforces_each_node_permission_and_limit(monkeypatch, change):
    grants = ["software", "containers", "assets"]
    if change in grants:
        grants.remove(change)
    policy = {
        "mode": "review",
        "operations": grants,
        "max_cpu_cores": 2,
        "max_memory_gib": 8,
        "max_disk_gib": 6,
        "max_duration_seconds": 1800,
    }
    for key, field in (
        ("cpu", "max_cpu_cores"),
        ("ram", "max_memory_gib"),
        ("disk", "max_disk_gib"),
        ("duration", "max_duration_seconds"),
    ):
        if key == change:
            policy[field] -= 1
    monkeypatch.setattr(owner, "current_node_check", lambda *_: change != "stale")
    with pytest.raises(ValueError) if change else nullcontext():
        owner.software_admission({"enabled": True, "policy": policy}, {})


@pytest.mark.parametrize("field", ["Name", "Image", "Id", "label", None])
def test_recovery_stops_only_original_named_and_labelled_container(monkeypatch, field):
    plan = scope()
    cid = "c" * 64
    data = {
        "Name": "/pilot-native-" + plan["task_id"],
        "Id": cid,
        "Image": plan["image_id"],
        "Config": {"Labels": worker.labels(plan)},
    }
    if field == "label":
        data["Config"]["Labels"]["pilot.native-scope"] = "other"
    elif field:
        data[field] = "other"
    monkeypatch.setattr(
        worker, "docker", lambda *_, **__: SimpleNamespace(returncode=0, stdout=json.dumps([data]))
    )
    with pytest.raises(ValueError) if field else nullcontext():
        assert worker.container(plan, cid) == cid


def test_registry_cannot_delete_an_unsettled_native_build(tmp_path):
    (tmp_path / "workspaces" / "pilot-native-example").mkdir(parents=True)
    assert cleanup_blocker(tmp_path) == "native_build_workspace_present"


def test_registry_preserves_staged_external_native_assets_before_container_creation(tmp_path):
    root, asset = tmp_path / "owner", tmp_path / "assets"
    root.mkdir()
    (asset / "native-build" / "runs" / ("a" * 32)).mkdir(parents=True)
    (root / "pilot-executor.json").write_text(json.dumps({"asset_root": str(asset)}))
    assert cleanup_blocker(root) == "native_build_registration_present"


def test_owner_fails_closed_on_changed_receipt_and_recovers_only_original_worker(
    tmp_path, monkeypatch
):
    svc = owner.NativeBuild.__new__(owner.NativeBuild)
    svc.layout = StorageLayout(tmp_path)
    plan = {
        **scope(),
        "node_identity": "4" * 64,
        "executor_epoch": "5" * 32,
        "archives": [{"key": "src", "sha256": "6" * 64}],
    }
    directory = svc.directory(plan["task_id"])
    directory.mkdir(parents=True)
    (directory / "scope.json").write_text(json.dumps(plan))
    (directory / "node.json").write_text("{}")
    (directory / "worker.py").write_bytes(b"replacement")
    with pytest.raises(ValueError, match="plan differs"):
        svc.recover({**plan, "image_id": "other"})
    plan["worker_sha256"] = "0" * 64
    (directory / "scope.json").write_text(json.dumps(plan))
    with pytest.raises(ValueError, match="Frozen worker changed"):
        svc.recover(plan)
    monkeypatch.setattr(svc, "_call", lambda *_, **__: {"status": "completed", "task_id": "other"})
    with pytest.raises(ValueError, match="receipt"):
        svc.recover(plan)
    assert not (directory / "receipt.json").exists()


def test_source_lock_has_complete_repository_and_archive_identities():
    rows = owner.source_lock()
    assert [r["commit"][:8] for r in rows] == ["e1ea5d31", "58c382a8", "45c6463c"]
    assert rows[2]["sha256"] == "baa6b5c9ffcc0af8252742bba8f0fb9c6d37387c13b2ff5b26d29c6aaff6ee37"


@pytest.fixture
def registered_build(tmp_path, monkeypatch):
    service = owner.NativeBuild.__new__(owner.NativeBuild)
    service.layout = StorageLayout(tmp_path)
    service.transport = owner.FleetTransport(tmp_path)
    server = {
        "id": "node",
        "revision": 1,
        "enabled": True,
        "connection": {"transport": "ssh", "target": {"host": "fixture.invalid"}},
        "policy": {
            "mode": "review",
            "operations": ["assets", "software", "containers"],
            "max_duration_seconds": 1800,
            "max_disk_gib": 6,
            "max_memory_gib": 8,
            "max_cpu_cores": 2,
        },
    }
    executor = {
        "node_identity": "5" * 64,
        "owner_namespace": "3" * 64,
        "probe": {"executor_epoch": "e" * 32, "worker_sha256": "7" * 64},
        "root": "/registered/node",
        "asset_root": "/registered/assets",
        "storage_devices": {"root": 7, "asset_root": 7},
    }
    image = {
        "kind": "image",
        "server_id": "node",
        "revision": 3,
        "source": {"kind": "existing", "location": "sha256:" + "a" * 64},
    }
    service.assets = SimpleNamespace(
        registry=SimpleNamespace(get=lambda _: server),
        executor=lambda _: executor,
        asset=lambda _: image,
    )
    monkeypatch.setattr(owner, "current_node_check", lambda *_: True)
    monkeypatch.setattr(owner, "source_lock", lambda: [])
    return service, server, executor, image


@pytest.mark.parametrize("drift", ["epoch", "node", "image", "revision", "software"])
def test_owner_rechecks_frozen_node_image_and_authority_before_any_remote_write(
    registered_build, drift
):
    service, server, executor, image = registered_build
    plan = service.plan(server_id="node", image_asset_id="image", task_id="3" * 32)
    assert service.status(plan)["plan"]["limits"] == worker.DEFAULT_LIMITS
    if drift == "epoch":
        executor["probe"]["executor_epoch"] = "f" * 32
    elif drift == "node":
        executor["node_identity"] = "6" * 64
    elif drift == "image":
        image["source"]["location"] = "sha256:" + "b" * 64
    elif drift == "revision":
        server["revision"] += 1
    else:
        server["policy"]["operations"].remove("software")
    with pytest.raises(ValueError):
        service.run(plan)
    assert not (service.directory(plan["task_id"]) / "receipt.json").exists()


@pytest.mark.parametrize(
    "case", ["own", "preexisting", "another_task", "changed_bytes", "foreign_files"]
)
def test_retirement_preserves_shared_archives_unknown_files_and_original_directories(
    tmp_path, monkeypatch, case
):
    root, asset = tmp_path / "node", tmp_path / "assets"
    root.mkdir()
    asset.mkdir()
    data = b"frozen upstream"
    row = {"key": "mooncake", "sha256": worker.sha(data), "size_bytes": len(data)}
    plan = {**scope(), "archives": [row]}
    cached = worker.archive_path(asset, row)
    if case == "preexisting":
        cached.parent.mkdir(parents=True)
        cached.write_bytes(data)
    staged = worker.stage(plan, root, asset)
    run = asset / "native-build" / "runs" / plan["task_id"]
    assert staged["archives"][0]["present"] == (case == "preexisting")
    if case != "preexisting":
        (run / "mooncake.upload").write_bytes(data)
    published = worker.publish(plan, asset, "mooncake")
    if case == "another_task":
        worker.stage({**plan, "task_id": "9" * 32}, root, asset)
    receipt = {"status": "failed", "detail": "compiler result archived"}
    worker.write_record(run / "receipt.json", receipt)
    monkeypatch.setattr(worker, "container", lambda *_: None)
    if case == "changed_bytes":
        cached.write_bytes(b"someone changed this")
    if case == "foreign_files":
        (run / "unregistered").write_text("keep")
    args = {
        "scope": plan,
        "receipt_sha256": worker.sha(worker.canonical(receipt)),
        "layout": published["layout"],
    }
    if case in ("changed_bytes", "foreign_files"):
        with pytest.raises(ValueError):
            worker.retire(args, root, asset)
        assert cached.exists()
        return
    assert worker.retire(args, root, asset)["retired"]
    assert worker.retire(args, root, asset)["retired"]
    assert not run.exists()
    if case == "own":
        assert not (asset / "native-build").exists() and not (root / "workspaces").exists()
    else:
        assert cached.read_bytes() == data


def test_source_upload_fails_before_replacing_existing_bytes(tmp_path):
    root, asset = tmp_path / "node", tmp_path / "assets"
    root.mkdir()
    asset.mkdir()
    data = b"good"
    row = {"key": "mooncake", "sha256": worker.sha(data), "size_bytes": len(data)}
    plan = {**scope(), "archives": [row]}
    staged = worker.stage(plan, root, asset)["archives"][0]
    from pathlib import Path

    Path(staged["upload_path"]).write_bytes(b"fake")
    with pytest.raises(ValueError, match="SHA-256"):
        worker.publish(plan, asset, "mooncake")
    assert not Path(staged["path"]).exists()


@pytest.mark.parametrize("later_stage", [False, True])
@pytest.mark.parametrize("publisher_first", [False, True])
@pytest.mark.parametrize("creator_publishes", [False, True])
def test_last_native_retirement_releases_shared_ownership_in_either_order(
    tmp_path, monkeypatch, later_stage, publisher_first, creator_publishes,
):
    root, asset = tmp_path / "node", tmp_path / "assets"
    root.mkdir()
    asset.mkdir()
    service = owner.NativeBuild.__new__(owner.NativeBuild)
    service.layout = StorageLayout(tmp_path)
    data = b"registered pinned archive"
    row = {"key": "mooncake", "sha256": worker.sha(data), "size_bytes": len(data)}
    plans = [{**scope(), "task_id": char * 32, "archives": [row]} for char in "ab"]
    publisher, reader = plans if creator_publishes else plans[::-1]
    receipt = {"status": "failed", "detail": "archived outcome"}

    def node_run(plan):
        return asset / "native-build" / "runs" / plan["task_id"]

    def stage(plan):
        local = service.directory(plan["task_id"])
        local.mkdir(parents=True)
        worker.write_record(local / "scope.json", plan)
        worker.write_record(local / "materials.json", worker.stage(plan, root, asset)["layout"])

    stage(plans[0])
    if not later_stage or not creator_publishes:
        stage(plans[1])
    (node_run(publisher) / "mooncake.upload").write_bytes(data)
    published = worker.publish(publisher, asset, row["key"])
    worker.write_record(service.directory(publisher["task_id"]) / "materials.json", published["layout"])
    if later_stage and creator_publishes:
        stage(plans[1])
    for plan in plans:
        worker.write_record(node_run(plan) / "receipt.json", receipt)
        worker.write_record(service.directory(plan["task_id"]) / "receipt.json", receipt)
    monkeypatch.setattr(worker, "container", lambda *_: None)
    def retire_node(plan, action, **args):
        assert action == "retire" and args["reconcile_shared"] is True
        return worker.retire({**args, "scope": plan}, root, asset)

    monkeypatch.setattr(service, "_call", retire_node)
    first, last = (publisher, reader) if publisher_first else (reader, publisher)
    early = service.retire(first)
    assert early["retired"] and not node_run(first).exists() and node_run(last).is_dir()
    assert (root / "workspaces").is_dir() and worker.archive_path(asset, row).read_bytes() == data
    assert service.retire(last)["retired"]
    assert not (asset / "native-build").exists() and not (root / "workspaces").exists()
    for plan in plans:
        assert not (service.directory(plan["task_id"]) / "retirement-intent.json").exists()
        assert service.retire(plan)["shared_cleanup_pending"] is False


@pytest.mark.parametrize("replacement", [None, "different_inode", "changed_bytes", "foreign_directory"])
def test_deferred_cleanup_survives_lost_reply_and_preserves_external_content(tmp_path, monkeypatch, replacement):
    root, asset = tmp_path / "node", tmp_path / "assets"
    root.mkdir()
    asset.mkdir()
    service = owner.NativeBuild.__new__(owner.NativeBuild)
    service.layout = StorageLayout(tmp_path)
    data = b"original source"
    row = {"key": "mooncake", "sha256": worker.sha(data), "size_bytes": len(data)}
    a, b = ({**scope(), "task_id": char * 32, "archives": [row]} for char in "ab")
    archive = worker.archive_path(asset, row)
    receipt = {"status": "failed"}
    for plan in (a, b):
        local = service.directory(plan["task_id"])
        local.mkdir(parents=True)
        staged = worker.stage(plan, root, asset)
        remote = archive.parent.parent / "runs" / plan["task_id"]
        layout = staged["layout"]
        if plan is a:
            (remote / "mooncake.upload").write_bytes(data)
            layout = worker.publish(plan, asset, row["key"])["layout"]
        for key, value in (("scope", plan), ("materials", layout), ("receipt", receipt)):
            worker.write_record(local / (key + ".json"), value)
        worker.write_record(remote / "receipt.json", receipt)
    monkeypatch.setattr(worker, "container", lambda *_: None)
    replies = []
    def retire_node(plan, action, **args):
        result = worker.retire({"scope": plan, **args}, root, asset)
        replies.append(plan["task_id"])
        if len(replies) == 1:
            raise ConnectionResetError("first retirement acknowledgement lost")
        return result

    monkeypatch.setattr(service, "_call", retire_node)
    with pytest.raises(ConnectionResetError):
        service.retire(a)
    if replacement == "different_inode":
        archive.rename(tmp_path / "original-inode")
        archive.write_bytes(data)
    if replacement == "changed_bytes":
        archive.write_bytes(b"different bytes")
    if replacement == "foreign_directory":
        (archive.parent / "keep.txt").write_bytes(b"external data")
    if replacement in {"different_inode", "changed_bytes"}:
        with pytest.raises(ValueError, match="identity changed"):
            service.retire(b)
        assert archive.read_bytes() == (data if replacement == "different_inode" else b"different bytes")
        assert (service.directory(a["task_id"]) / "retirement-intent.json").is_file()
    else:
        assert service.retire(b)["retired"]
        assert not (root / "workspaces").exists() and not archive.exists()
        if replacement:
            assert (archive.parent / "keep.txt").read_bytes() == b"external data"
        else:
            assert not (asset / "native-build").exists()
        assert not (service.directory(a["task_id"]) / "retirement-intent.json").exists()
    assert replies[:2] == [a["task_id"], b["task_id"]]


def test_legacy_native_build_can_recover_under_its_original_protocol_without_lending_its_cache(tmp_path, monkeypatch):
    root, asset = tmp_path / "node", tmp_path / "assets"
    root.mkdir()
    asset.mkdir()
    a, b = ({**scope(), "task_id": char * 32, "archives": []} for char in "ab")
    layout = worker.stage(a, root, asset)["layout"]
    layout.pop("shared_cleanup_version")
    run = asset / "native-build" / "runs" / a["task_id"]
    worker.write_record(run / "materials.json", layout)
    with pytest.raises(ValueError, match="earlier native build"):
        worker.stage(b, root, asset)
    assert not (run.parent / b["task_id"]).exists()
    receipt = {"status": "interrupted"}
    worker.write_record(run / "receipt.json", receipt)
    monkeypatch.setattr(worker, "container", lambda *_: None)
    assert worker.retire({"scope": a, "layout": layout, "receipt_sha256": worker.sha(worker.canonical(receipt))},
                         root, asset)["retired"]
    assert worker.stage(b, root, asset)["layout"]["shared_cleanup_version"] == 1


def test_owner_upload_resumes_original_prefix_and_skips_verified_node_assets(tmp_path, monkeypatch):
    svc = owner.NativeBuild.__new__(owner.NativeBuild)
    svc.layout = StorageLayout(tmp_path)
    svc.transport = owner.FleetTransport(tmp_path)
    root, asset = tmp_path / "node", tmp_path / "assets"
    root.mkdir()
    asset.mkdir()
    content = b"previous" + b"x" * (worker.MIB + 12)
    row = {
        "key": "mooncake",
        "size_bytes": len(content),
        "commit": "d" * 40,
        "sha256": worker.sha(content),
    }
    plan = {**scope(), "archives": [row]}
    svc.directory(plan["task_id"]).mkdir(parents=True)
    stages = []

    def call(plan, action, **args):
        stages.append(action)
        if action == "stage":
            return worker.stage(plan, root, asset)
        if action == "append_source":
            return worker.append_source(plan, asset, args)
        return worker.publish(plan, asset, args["key"])

    monkeypatch.setattr(svc, "_call", call)
    worker.stage(plan, root, asset)
    prefix = {
        "key": "mooncake",
        "offset": 0,
        "block": worker.base64.b64encode(b"previous").decode(),
    }
    worker.append_source(plan, asset, prefix)
    with pytest.raises(ValueError, match="offset"):
        worker.append_source(plan, asset, prefix)
    local = tmp_path / ("mooncake-" + row["commit"] + ".tar.gz")
    local.write_bytes(content)
    assert svc.stage(plan, source_dir=tmp_path)["archives"][0]["present"]
    assert stages.count("append_source") == 2 and stages.count("publish") == 1
    local.unlink()
    assert svc.stage(plan, source_dir=tmp_path)["archives"][0]["present"]
    assert stages.count("append_source") == 2


class SourceChannel:
    """SSH channel double that acknowledges only after the real node staging handler returns."""

    def __init__(self, dispatch):
        self.dispatch = dispatch
        self.input = bytearray()
        self.output = b""
        self.closed = self.eof_received = False

    def exec_command(self, command):
        assert command.startswith("python3")

    def sendall(self, data):
        self.input.extend(data)

    def settimeout(self, timeout):
        assert 0 < timeout <= 60

    def send(self, data):
        partial = data[:32768]
        self.input.extend(partial)
        return len(partial)

    def shutdown_write(self):
        self.output = json.dumps(self.dispatch(json.loads(self.input))).encode()
        self.input.clear()
        self.eof_received = True

    def recv_ready(self):
        return bool(self.output)

    def recv(self, size):
        data, self.output = self.output[:size], self.output[size:]
        return data

    def recv_stderr_ready(self):
        return False

    def exit_status_ready(self):
        return self.eof_received

    def recv_exit_status(self):
        return 0

    def close(self):
        self.closed = True


@pytest.fixture
def source_node(tmp_path, monkeypatch, registered_build, request):
    service, server, executor, _ = registered_build
    node, asset = tmp_path / "node", tmp_path / "assets"
    node.mkdir()
    asset.mkdir()
    rows = []
    files = {}
    sizes = getattr(request, "param", [("mooncake", 2 * worker.MIB + 17), ("pybind11", 257)])
    for key, size in sizes:
        row = {"key": key, "size_bytes": size, "commit": "b" * 40}
        path = tmp_path / (key + "-" + row["commit"] + ".tar.gz")
        with path.open("wb") as out:
            for offset in range(0, size, worker.MIB):
                out.write(b"a" * min(worker.MIB, size - offset))
        row["sha256"] = worker.checksum(path)
        files[key] = path
        rows.append(row)
    monkeypatch.setattr(owner, "source_lock", lambda: rows)
    plan = service.plan(server_id="node", image_asset_id="image", task_id="a" * 32)
    state = SimpleNamespace(chains=[], releases=[], actions=[], after=lambda *_: None, secrets=0)

    def access(*_):
        state.secrets += 1
        return "sudo_password", str(state.secrets)

    def dispatch(envelope):
        args = envelope["payload"]
        assert envelope["docker_password"] == str(len(state.actions) + 1)
        action, scope = args["action"], args["scope"]
        state.actions.append((action, args.get("key"), args.get("offset")))
        if action == "stage":
            value = worker.stage(scope, node, asset)
        elif action == "append_source":
            value = worker.append_source(scope, asset, args)
        else:
            assert action == "publish"
            value = worker.publish(scope, asset, args["key"])
        state.after(args, value)
        return {"ok": True, "value": value}

    @contextmanager
    def connect(_):
        channels = []
        state.chains.append(channels)

        def open_session(timeout):
            assert timeout > 0
            channel = SourceChannel(dispatch)
            channels.append(channel)
            return channel

        try:
            yield SimpleNamespace(open_session=open_session)
        finally:
            assert all(c.closed for c in channels)
            state.releases.append(channels)

    monkeypatch.setattr(service.transport.transport, "connect", connect)
    monkeypatch.setattr("pilot_infra.node_docker.access", access)
    return service, plan, server, executor, state, files


@pytest.mark.parametrize("source_node", [[("mooncake", 53118622), ("pybind11", 801323), ("yalantinglibs", 9841636)]], indirect=True)
def test_native_recipe_size_handshake_count(source_node, tmp_path):
    service, plan, _, _, state, _ = source_node
    service.stage(plan, tmp_path)
    assert [len(chain) for chain in state.chains] == [1, 51, 1, 1, 1, 10, 1, 1]
    assert sum(a == "append_source" for a, _, _ in state.actions) == 62
    assert state.secrets == len(state.actions) == 67
    assert len(state.chains) == len(state.releases) == 8


@pytest.mark.parametrize("change", [None, "already_failed", "future", "past_storage", "fingerprint", "probe_epoch", "probe_error",
                                   "still_expired", "new_mount", "new_policy", "revoked_quota", "new_epoch"])
def test_slow_staging_refreshes_only_expired_evidence_for_the_same_review(source_node, tmp_path, monkeypatch, change):
    from pilot_infra.node_authority import current_node_check

    service, plan, server, executor, state, _ = source_node
    monkeypatch.setattr(owner, "current_node_check", current_node_check)
    clock = [1000]
    monkeypatch.setattr(owner.time, "time", lambda: clock[0])
    check = {"ready": True, "server_revision": server["revision"], "node_identity": executor["node_identity"], "received_at": clock[0],
             "paths": {k: {"ready": True, "path": executor[k], "device": executor["storage_devices"][k]} for k in ("root", "asset_root")}}
    server["last_node_check"] = check
    observations = []

    def expire(args, _):
        if args["action"] == "append_source" and args["offset"] == 0 and args["key"] == "mooncake":
            clock[0] += 601
            if change == "already_failed":
                check["ready"] = False
            elif change == "future":
                check["received_at"] = clock[0] + 1
            elif change == "past_storage":
                check["paths"]["asset_root"]["device"] += 1
            elif change == "fingerprint":
                server["connection"]["target"]["fingerprint"] = "changed"

    def probe(node, lease, action, payload):
        assert node == server and lease == executor and action == "probe" and payload == {}
        observations.append("probe")
        if change == "probe_error":
            raise TimeoutError("observation timed out")
        return {**{k: executor[k] for k in ("root", "asset_root", "node_identity")}, **executor["probe"],
                "executor_epoch": "0" * 32 if change == "probe_epoch" else executor["probe"]["executor_epoch"]}

    def inspect(args):
        assert args == {"server_id": server["id"], "expected_revision": plan["server_revision"],
                        "root": plan["root"], "asset_root": plan["asset_root"]}
        observations.append("storage")
        if change != "still_expired":
            check["received_at"] = clock[0]
        if change == "new_mount":
            check["paths"]["asset_root"]["device"] += 1
        elif change == "new_policy":
            server["policy"]["operations"].remove("assets")
        elif change == "revoked_quota":
            server["policy"]["max_disk_gib"] = 1
        elif change == "new_epoch":
            executor["probe"]["executor_epoch"] = "e" * 31 + "a"

    state.after = expire
    monkeypatch.setattr(service.transport, "call", probe)
    monkeypatch.setattr(service.assets, "inspect_executor", inspect, raising=False)
    if change is None:
        assert all(r["present"] for r in service.stage(plan, tmp_path)["archives"])
        assert observations == ["probe", "storage"]
    else:
        with pytest.raises((ValueError, TimeoutError)):
            service.stage(plan, tmp_path)
        assert state.actions == [("stage", None, None), ("append_source", "mooncake", 0)]
        if change in {"already_failed", "future", "past_storage", "fingerprint"}:
            assert observations == []
        elif change in {"probe_epoch", "probe_error"}:
            assert observations == ["probe"]
        else:
            assert observations == ["probe", "storage"]
    assert state.releases == state.chains


def test_staging_reuses_one_chain_per_missing_archive_and_releases_every_channel(source_node, tmp_path):
    service, plan, _, _, state, _ = source_node
    assert all(r["present"] for r in service.stage(plan, tmp_path)["archives"])
    # Probe, three appends on one chain, publish, one append, publish, final probe.
    assert [len(chain) for chain in state.chains] == [1, 3, 1, 1, 1, 1]
    assert state.chains == state.releases
    assert state.secrets == len(state.actions) == 8
    second = service.plan(server_id="node", image_asset_id="image", task_id="b" * 32)
    assert all(r["present"] for r in service.stage(second)["archives"])
    assert state.actions[-1] == ("stage", None, None)
    assert len(state.chains) == len(state.releases) == 7


@pytest.mark.parametrize("drift", ["epoch", "revision", "route", "software", "assets", "containers", "source"])
def test_staging_rechecks_authority_route_and_local_chunk_before_each_append(source_node, tmp_path, drift):
    service, plan, server, executor, state, files = source_node

    def after(args, _):
        if args["action"] != "append_source":
            return
        if drift == "epoch":
            executor["probe"]["executor_epoch"] = "f" * 32
        elif drift == "revision":
            server["revision"] += 1
        elif drift == "route":
            server["connection"]["target"]["host"] = "changed.invalid"
        elif drift == "source":
            with files[args["key"]].open("r+b") as out:
                out.seek(worker.MIB + 1000)
                out.write(b"x")
        else:
            server["policy"]["operations"].remove(drift)

    state.after = after
    with pytest.raises(ValueError):
        service.stage(plan, tmp_path)
    assert state.actions == [("stage", None, None), ("append_source", "mooncake", 0)]
    assert state.releases == state.chains


@pytest.mark.parametrize("corrupt_prefix", [False, True])
def test_lost_append_ack_requires_new_probe_and_matching_prefix(source_node, tmp_path, corrupt_prefix):
    service, plan, _, _, state, _ = source_node

    def lose_ack(args, _):
        if args["action"] == "append_source":
            raise ConnectionResetError("response lost after commit")

    state.after = lose_ack
    with pytest.raises(ConnectionResetError):
        service.stage(plan, tmp_path)
    assert state.actions == [("stage", None, None), ("append_source", "mooncake", 0)]
    assert state.chains == state.releases
    state.after = lambda *_: None
    if corrupt_prefix:
        upload = tmp_path / "assets" / "native-build" / "runs" / plan["task_id"] / "mooncake.upload"
        with upload.open("r+b") as out:
            out.write(b"x")
        with pytest.raises(ValueError, match="prefix"):
            service.stage(plan, tmp_path)
        assert len(state.actions) == 3 and state.actions[-1] == ("stage", None, None)
    else:
        assert all(r["present"] for r in service.stage(plan, tmp_path)["archives"])
        assert state.actions[2:5] == [("stage", None, None), ("append_source", "mooncake", worker.MIB), ("append_source", "mooncake", 2 * worker.MIB)]
    assert state.chains == state.releases


@pytest.mark.parametrize("interrupted", [False, True])
def test_node_journal_with_export_recovery_and_exactly_once_build(
    tmp_path, monkeypatch, interrupted
):
    import os

    # The suite runs on Windows too. Only the OS lock and alarm are substituted there.
    if os.name == "nt":
        monkeypatch.setitem(
            sys.modules,
            "fcntl",
            SimpleNamespace(LOCK_SH=1, LOCK_EX=2, LOCK_NB=4, flock=lambda *_: None),
        )
        monkeypatch.setattr(
            worker,
            "signal",
            SimpleNamespace(SIGALRM=14, signal=lambda *_: None, alarm=lambda *_: None),
        )
    root, asset = tmp_path / "node", tmp_path / "assets"
    root.mkdir()
    asset.mkdir()
    plan = {
        **scope(),
        "recipe": owner.RECIPE,
        "node_identity": "4" * 64,
        "executor_epoch": "5" * 32,
        "guest_sha256": worker.sha(b"reviewed guest"),
        "archives": [],
    }
    h, bins = header()
    launches = []

    def build(scope, job, run, asset, guest, deadline):
        launches.append(guest)
        if interrupted:
            raise KeyboardInterrupt
        payload = io.BytesIO(json.dumps(h).encode() + b"\n" + b"".join(bins))
        return worker.read_guest(payload, run / "partial")

    monkeypatch.setattr(worker, "build", build)
    monkeypatch.setattr(worker, "container", lambda *_: None)
    worker.stage(plan, root, asset)
    reply = {
        "action": "run",
        "scope": plan,
        "guest": worker.base64.b64encode(b"reviewed guest").decode(),
    }
    if interrupted:
        with pytest.raises(KeyboardInterrupt):
            worker._dispatch(reply, root, asset)
        with pytest.raises(ValueError, match="recover"):
            worker._dispatch(reply, root, asset)
        result = worker._dispatch({"action": "recover", "scope": plan}, root, asset)
        assert result["status"] == "interrupted"
    else:
        result = worker._dispatch(reply, root, asset)
        assert result["status"] == "completed"
        for row, content in zip(h["artifacts"], bins, strict=True):
            data = worker._dispatch(
                {"action": "read", "scope": plan, "name": row["name"], "offset": 0}, root, asset
            )
            assert worker.base64.b64decode(data["block"]) == content
        with pytest.raises(ValueError, match="Export verification"):
            worker._dispatch({"action": "purge", "scope": plan, "verified": {}}, root, asset)
        expected = {r["name"]: r["sha256"] for r in h["artifacts"]}
        removed = worker._dispatch(
            {"action": "purge", "scope": plan, "verified": expected}, root, asset
        )
        assert removed["exported_artifacts_removed"]
    assert result == worker._dispatch(reply, root, asset) and launches == [b"reviewed guest"]
    assert result["cleanup"] == {"container_absent": True, "workspace_absent": True}
