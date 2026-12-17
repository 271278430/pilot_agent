import base64
import copy
import hashlib
import json
import os
import stat
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

from pilot_infra import pd_site_dp_sources as sources
from pilot_infra.pd_engine_inventory import engine_inventory_bytes
from pilot_infra.pd_site_candidates import export_site_runtime
from tests.test_pd_site_docker import fixture


def checked_fixture(tmp_path, monkeypatch, purpose="cross_dp", role="prefill", image_label="one"):
    f = fixture(tmp_path, monkeypatch, role)
    task = f.scope["task_id"]
    f.image = "sha256:" + hashlib.sha256(image_label.encode()).hexdigest()
    f.profile["image_digest"] = f.image
    for key in ("relay_container_id", "relay_image_digest", "relay_command_digest"):
        del f.profile[key]
    site = sources.site
    original_read = site._read
    monkeypatch.setattr(site, "_read", lambda path, *, root_owned=False: original_read(path, root_owned=root_owned and path != f.approved))
    monkeypatch.setattr(site.worker, "boot", lambda: "11111111-1111-1111-1111-111111111111")
    record = {k: f.profile[k] for k in f.scope if k != "run_id"}
    record.update(daemon=f.profile["daemon_id"], root=str(f.root), claim="c"*32, id=None,
                  deadline=int(sources.time.time() + f.recipe["duration_seconds"] + 120), phase="running")
    f.holder = f.docker(site._relay_argv(record))
    f.docker(["container", "start", f.holder])
    record["id"] = f.holder
    site.worker.atomic(f.backend._relay_path(task), record)
    receipt = site._relay_output(record)
    f.docker.rows[f.holder]["State"].update(Pid=322, Status="running", StartedAt="2026-01-01T00:00:00Z")
    f.target = tmp_path / "export"
    f.target.mkdir(mode=0o700)
    f.package = tmp_path / "package" / "sglang"
    f.pins, f.contents = {}, {}
    for name in sources.source_paths(purpose, role):
        data = (repr(name + image_label) + "\n").encode()
        path = f.package / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        f.contents[name] = data
        f.pins[name] = (len(data), hashlib.sha256(data).hexdigest(), bool(path.stat().st_mode & 0o111))
    folder = f.state / "source-inventories"
    folder.mkdir(mode=0o755)
    rows = [{"path": name, "bytes": size, "sha256": sha, "executable": mode} for name, (size, sha, mode) in f.pins.items()]
    rows.append({"path": "other.py", "bytes": 0, "sha256": hashlib.sha256(b"").hexdigest(), "executable": False})
    rows.sort(key=lambda r: r["path"])
    f.reference = {"schema": 1, "source": "pd_batch_proof", "role": role, "image_digest": f.image, "task_id": "a"*32,
                   "run_id": "b"*32, "server_id": "measured", "container_id": "c"*64, "evidence_sha256": "d"*64,
                   "tree_sha256": sources.worker.digest(rows), "snapshot_sha256": hashlib.sha256(engine_inventory_bytes(rows)).hexdigest(),
                   "count": len(rows), "files": rows}
    def register_reference(value):
        raw = json.dumps(value).encode()
        sha = hashlib.sha256(raw).hexdigest()
        path = folder / (sha + ".json")
        path.write_bytes(raw)
        return sha
    f.register_reference = register_reference
    if os.name == "nt":
        monkeypatch.setattr(sources, "_trusted_inventory_entry", lambda info, owners: info.st_uid in owners)
    if os.name == "posix" and os.geteuid() != 0:
        f.profile["capture"] = {"root": "/srv/observe", "observer_uid": os.geteuid(), "writer_gid": 31}
        monkeypatch.setattr(sources, "_inventory_owners", lambda _: {os.geteuid()})
    f.profile.update(receipt, source_qualification={"package": "/opt/sglang", "output_dir": "/srv/qualification",
                     "purposes": [purpose], "reference_sha256": f.register_reference(f.reference)})
    site.worker.atomic(f.approved, f.profile)
    site.worker.atomic(f.root / "pilot-executor.json", {"executor_epoch": f.scope["executor_epoch"]})
    def output(path):
        assert path == "/srv/qualification"
        return f.target
    monkeypatch.setattr(sources, "_output_directory", output)
    f.operations = []
    f.after_read = lambda result: result
    def docker(args):
        f.operations.append(args[:2])
        if args[:2] != ["container", "exec"]:
            assert args[:2] in (["info", "--format"], ["image", "inspect"], ["container", "inspect"], ["container", "ls"])
            return f.docker(args)
        assert args[:10] == ["container", "exec", "--user", "65534:65534", f.holder, "python3", "-I", "-S", "-B", "-c"]
        assert args[11] == "/opt/sglang" and json.loads(args[12]) == {name: list(row) for name, row in f.pins.items()}
        returned = subprocess.run([sys.executable, *args[6:11], str(f.package), args[12]], capture_output=True,
                                  text=True, check=True, timeout=10)
        return json.dumps(f.after_read(json.loads(returned.stdout)))
    f.backend.docker = docker
    f.task = task
    f.purpose = purpose
    return f


@pytest.mark.parametrize(("purpose", "role", "image_label"), [("cross_dp", "prefill", "one"), ("cross_dp", "prefill", "two"),
                                                                   ("cross_dp", "decode", "one"), ("decode_host_cache", "decode", "three"),
                                                                   ("cross_dp_transport", "prefill", "two"), ("cross_dp_transport", "decode", "three")])
def test_qualified_sources_from_original_holder_are_published_once(tmp_path, monkeypatch, purpose, role, image_label):
    f = checked_fixture(tmp_path, monkeypatch, purpose, role, image_label)
    result = sources.export(f.backend, f.task, purpose)
    exported = Path(result["output"])
    assert result["formal_acceptance"] is False and result["files"] == 5
    assert exported.parent == f.target and hashlib.sha256(exported.read_bytes()).hexdigest() == result["archive_sha256"]
    with zipfile.ZipFile(exported) as archive:
        assert set(archive.namelist()) == {*f.pins, "manifest.json"}
        if purpose == "cross_dp_transport":
            assert set(f.pins) == {f"srt/disaggregation/{role}.py", "srt/disaggregation/base/conn.py",
                                   "srt/disaggregation/common/utils.py", "srt/disaggregation/mooncake/conn.py", "srt/disaggregation/utils.py"}
        assert {k: archive.read(k) for k in f.pins} == f.contents
        manifest = json.loads(archive.read("manifest.json"))
    assert manifest["holder"]["container_id"] == f.holder and manifest["holder"]["pid"] == 322
    with pytest.raises(ValueError, match="purpose"):
        sources.export(f.backend, f.task, "cross_dp" if purpose == "cross_dp_transport" else "cross_dp_transport")
    assert manifest["scope"]["image_digest"] == f.image and manifest["scope"]["role"] == role
    assert manifest["reference"]["tree_sha256"] == f.reference["tree_sha256"] and manifest["formal_acceptance"] is False
    with pytest.raises(FileExistsError):
        sources.export(f.backend, f.task, purpose)
    assert f.operations.count(["container", "exec"]) == 1 and list(f.target.iterdir()) == [exported]


@pytest.mark.parametrize("fault", ["wrong_tree", "wrong_image", "claim_role", "daemon", "task", "ungranted", "arbitrary_path",
                                   "host_cache_prefill", "package_alias", "lease", "unregistered_holder", "mount"])
def test_unenrolled_source_or_holder_is_rejected_before_exec(tmp_path, monkeypatch, fault):
    f = checked_fixture(tmp_path, monkeypatch)
    profile = f.profile
    grant = profile["source_qualification"]
    task, purpose = f.task, f.purpose
    claim = f.state / "relay-claims" / (f.task + ".json")
    changes = {"wrong_tree": lambda: grant.update(reference_sha256="0"*64),
               "wrong_image": lambda: profile.update(relay_image_digest="sha256:" + "1"*64),
               "claim_role": lambda: sources.site.worker.atomic(claim, {**sources.site._read(claim), "role": "decode"}),
               "daemon": lambda: setattr(f.docker, "id", "another-daemon"),
               "ungranted": lambda: grant.update(purposes=[]),
               "arbitrary_path": lambda: grant.update(files=["srt/other.py"]),
               "host_cache_prefill": lambda: grant.update(purposes=["decode_host_cache"]),
               "package_alias": lambda: grant.update(package="/opt/x/../sglang"),
               "lease": lambda: sources.site.worker.atomic(claim, {**sources.site._read(claim), "deadline": 0}),
               "unregistered_holder": lambda: profile.update(relay_container_id="2"*64),
               "mount": lambda: f.docker.rows[f.holder].update(Mounts=[{"Type": "bind"}])}
    if fault == "task":
        task = "other/task"
    else:
        changes[fault]()
    if fault == "host_cache_prefill":
        purpose = "decode_host_cache"
    sources.site.worker.atomic(f.approved, profile)
    with pytest.raises((KeyError, OSError, ValueError)):
        sources.export(f.backend, task, purpose)
    assert ["container", "exec"] not in f.operations and not list(f.target.iterdir())


@pytest.mark.parametrize("fault", ["restart", "new_boot", "executor", "approval", "retired", "missing_file", "extra_file", "content", "inode"])
def test_drift_during_read_cannot_publish_partial_or_unbound_sources(tmp_path, monkeypatch, fault):
    f = checked_fixture(tmp_path, monkeypatch)
    def after_read(result):
        if fault == "restart":
            f.docker.rows[f.holder]["State"]["StartedAt"] = "later"
        elif fault == "new_boot":
            monkeypatch.setattr(sources.worker, "boot", lambda: "22222222-2222-2222-2222-222222222222")
        elif fault == "executor":
            sources.worker.atomic(f.root / "pilot-executor.json", {"executor_epoch": "8"*32})
        elif fault == "approval":
            edited = copy.deepcopy(f.profile)
            edited["source_qualification"]["purposes"] = []
            sources.worker.atomic(f.approved, edited)
        elif fault == "retired":
            path = f.state / "relay-claims" / (f.task + ".json")
            sources.worker.atomic(path, {**sources.site._read(path), "phase": "retired"})
        elif fault == "missing_file":
            result["files"].pop(next(iter(f.pins)))
        elif fault == "extra_file":
            result["files"]["srt/other.py"] = ""
        elif fault == "content":
            name = next(iter(f.pins))
            result["files"][name] = base64.b64encode(b"x" * f.pins[name][0]).decode()
        elif fault == "inode":
            result["package_identity"][1] = 0
        return result
    f.after_read = after_read
    with pytest.raises((OSError, ValueError)):
        sources.export(f.backend, f.task, f.purpose)
    assert f.operations.count(["container", "exec"]) == 1 and not list(f.target.iterdir())


@pytest.mark.parametrize("fault", ["size", "hardlink", "directory_link", "mode", "digest"])
def test_image_reader_rejects_aliased_or_changed_source(tmp_path, fault):
    package = tmp_path / "sglang"
    directory = package / "srt"
    directory.mkdir(parents=True)
    path = directory / "module.py"
    path.write_bytes(b"old")
    pins = {"srt/module.py": (3, hashlib.sha256(b"old").hexdigest(), bool(path.stat().st_mode & 0o111))}
    if fault == "size":
        path.write_bytes(b"long")
    elif fault == "hardlink":
        os.link(path, tmp_path / "other")
    elif fault == "directory_link":
        other = tmp_path / "moved"
        directory.rename(other)
        try:
            directory.symlink_to(other, target_is_directory=True)
        except OSError:
            if os.name != "nt":
                raise
            import _winapi
            _winapi.CreateJunction(str(other), str(directory))
    elif fault == "mode":
        size, sha, executable = pins["srt/module.py"]
        pins["srt/module.py"] = (size, sha, not executable)
    else:
        path.write_bytes(b"new")
    with pytest.raises((OSError, ValueError)):
        sources._read_sources(package, pins)


def image_fixture(tmp_path, monkeypatch, role="decode"):
    f = checked_fixture(tmp_path, monkeypatch, "cross_dp_transport", role)
    rows = {row["path"]: row for row in f.reference["files"]}
    inputs = {}
    for name in sources.REBUILT_INPUTS:
        raw = f.contents.get(name, b"original")
        staged = raw + b"patched"
        info = {"bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest(),
                "staged_bytes": len(staged), "staged_sha256": hashlib.sha256(staged).hexdigest()}
        actual_mode = f.pins.get(name, (0, "", False))[2]
        rows[name] = {"path": name, "bytes": info["staged_bytes"], "sha256": info["staged_sha256"], "executable": not actual_mode}
        inputs[name] = info
        if name in f.pins:
            f.pins[name] = (info["bytes"], info["sha256"], None)
    rows = sorted(rows.values(), key=lambda row: row["path"])
    f.reference.update(schema=2, image_inputs=inputs, files=rows, count=len(rows), tree_sha256=sources.worker.digest(rows),
                       snapshot_sha256=hashlib.sha256(engine_inventory_bytes(rows)).hexdigest())
    return f


def approve_reference(f):
    f.profile["source_qualification"]["reference_sha256"] = f.register_reference(f.reference)
    sources.worker.atomic(f.approved, f.profile)


@pytest.mark.parametrize("role", ["prefill", "decode"])
def test_holder_exports_raw_image_sources_and_observed_modes(tmp_path, monkeypatch, role):
    f = image_fixture(tmp_path, monkeypatch, role)
    approve_reference(f)
    with zipfile.ZipFile(sources.export(f.backend, f.task, f.purpose)["output"]) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest["reference"]["image_inputs"] == f.reference["image_inputs"]
        for name, entry in manifest["files"].items():
            assert archive.read(name) == f.contents[name]
            assert entry["sha256"] == hashlib.sha256(f.contents[name]).hexdigest()
            assert entry["executable"] == bool((f.package / name).stat().st_mode & 0o111)


@pytest.mark.parametrize("fault", ["staged_sha", "staged_bytes", "extra", "missing", "boolean_size", "role", "legacy_with_inputs"])
def test_unbound_image_references_fail_before_collection(tmp_path, monkeypatch, fault):
    f = image_fixture(tmp_path, monkeypatch)
    inputs = f.reference["image_inputs"]
    item = inputs[sources.CHAT]
    if fault == "staged_sha":
        item["staged_sha256"] = "0" * 64
    elif fault == "staged_bytes":
        item["staged_bytes"] += 1
    elif fault == "extra":
        inputs["other.py"] = item.copy()
    elif fault == "missing":
        inputs.pop(sources.CHAT)
    elif fault == "boolean_size":
        item["bytes"] = True
    elif fault == "role":
        f.reference["role"] = "prefill"
    else:
        f.reference["schema"] = 1
    approve_reference(f)
    with pytest.raises(ValueError):
        sources.export(f.backend, f.task, f.purpose)
    assert ["container", "exec"] not in f.operations and not list(f.target.iterdir())


@pytest.mark.parametrize("fault", ["legacy", "raw_length", "raw_content", "unchanged_source", "missing_mode", "mode_type"])
def test_holder_requires_the_approved_view_and_actual_image_bytes(tmp_path, monkeypatch, fault):
    f = image_fixture(tmp_path, monkeypatch)
    if fault == "legacy":
        del f.reference["image_inputs"]
        f.reference["schema"] = 1
        f.pins.update({r["path"]: (r["bytes"], r["sha256"], r["executable"]) for r in f.reference["files"] if r["path"] in f.pins})
    elif fault in {"missing_mode", "mode_type"}:
        def change(result):
            if fault == "missing_mode":
                result.pop("executable")
            else:
                result["executable"][sources.DECODE] = 1
            return result
        f.after_read = change
    else:
        name = next(n for n in f.pins if n not in sources.REBUILT_INPUTS) if fault == "unchanged_source" else sources.DECODE
        size = f.pins[name][0]
        (f.package / name).write_bytes(b"x" * (size + int(fault == "raw_length")))
    approve_reference(f)
    with pytest.raises((subprocess.CalledProcessError, ValueError)):
        sources.export(f.backend, f.task, f.purpose)
    assert ["container", "exec"] in f.operations and not list(f.target.iterdir())


@pytest.mark.skipif(os.name != "posix", reason="site output directory ownership and modes require POSIX")
def test_output_requires_direct_private_control_account_directory(tmp_path):
    target = tmp_path / "out"
    target.mkdir(mode=0o700)
    assert sources._output_directory(str(target)) == target
    assert stat.S_IMODE(target.stat().st_mode) == 0o700
    link = tmp_path / "alias"
    link.symlink_to(target, target_is_directory=True)
    with pytest.raises(ValueError):
        sources._output_directory(str(link))
    target.chmod(0o750)
    with pytest.raises(ValueError):
        sources._output_directory(str(target))


def test_packaged_site_command_uses_only_its_serialized_reader(tmp_path):
    output = tmp_path / "runtime.pyz"
    export_site_runtime(output)
    command = [sys.executable, "-I", "-S", "-B"]
    usage = subprocess.run([*command, str(output), "qualify-sources", "--help"], capture_output=True, text=True, check=True, timeout=15)
    assert "--purpose {cross_dp,decode_host_cache,cross_dp_transport}" in usage.stdout and "--source" not in usage.stdout
    snippet = """import sys,json,base64,hashlib
sys.path.insert(0,sys.argv[1])
from pilot_infra.pd_site_dp_sources import _collect

def docker(argv):
    assert 'def _read_sources' in argv[10]
    return json.dumps({'package_identity':[1,2],'files':{'srt/fixed.py':'YWJj'}})
print(_collect(docker, 'holder', '/opt/sglang', {'srt/fixed.py':(3,hashlib.sha256(b'abc').hexdigest(),False)})[1]['srt/fixed.py'].decode())
"""
    result = subprocess.run([*command, "-c", snippet, str(output)], capture_output=True, text=True, check=True, timeout=15)
    assert result.stdout.strip() == "abc"

@pytest.mark.parametrize("fault", ["image", "role", "changed_other_file", "changed_wire", "partial", "unordered",
                                  "arbitrary_hex", "unregistered_digest", "hardlink", "reader_tamper"])
def test_only_an_enrolled_complete_owner_inventory_can_supply_source_pins(tmp_path, monkeypatch, fault):
    f = checked_fixture(tmp_path, monkeypatch)
    value = copy.deepcopy(f.reference)
    grant = f.profile["source_qualification"]
    path = f.state / "source-inventories" / (grant["reference_sha256"] + ".json")
    if fault == "image":
        value["image_digest"] = "sha256:" + "2"*64
    elif fault == "role":
        value["role"] = "decode"
    elif fault == "changed_other_file":
        value["files"][0]["bytes"] += 1
    elif fault == "changed_wire":
        value["snapshot_sha256"] = "c"*64
    elif fault == "partial":
        value["files"].pop()
        value["count"] -= 1
        value["tree_sha256"] = sources.worker.digest(value["files"])
        value["snapshot_sha256"] = hashlib.sha256(engine_inventory_bytes(value["files"])).hexdigest()
    elif fault == "unordered":
        value["files"].reverse()
        value["tree_sha256"] = sources.worker.digest(value["files"])
        value["snapshot_sha256"] = hashlib.sha256(engine_inventory_bytes(value["files"])).hexdigest()
    elif fault == "arbitrary_hex":
        value["tree_sha256"] = "5"*64
    elif fault == "unregistered_digest":
        grant["reference_sha256"] = value["tree_sha256"]
    elif fault == "hardlink":
        os.link(path, tmp_path / "other-inventory")
    else:
        path.write_bytes(path.read_bytes() + b" ")
    if value != f.reference:
        grant["reference_sha256"] = f.register_reference(value)
    sources.site.worker.atomic(f.approved, f.profile)
    with pytest.raises((OSError, ValueError)):
        sources.export(f.backend, f.task, f.purpose)
    assert not list(f.target.iterdir()) and ["container", "exec"] not in f.operations

@pytest.mark.parametrize(("uid", "mode", "eligible"), [(0, 0o640, True), (401, 0o644, True), (402, 0o644, False),
                                                     (401, 0o664, False), (0, 0o606, False)])
def test_reference_can_be_owned_by_registered_observer_or_administrator(monkeypatch, uid, mode, eligible):
    from types import SimpleNamespace

    monkeypatch.setattr(sources.os, "geteuid", lambda: 402, raising=False)
    trusted = sources._inventory_owners({"capture": {"observer_uid": 401}})
    assert trusted == {0, 401}
    assert sources._trusted_inventory_entry(SimpleNamespace(st_uid=uid, st_mode=mode), trusted) is eligible
    assert sources._inventory_owners({"capture": {"observer_uid": 402}}) == {0}
