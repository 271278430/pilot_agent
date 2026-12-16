"""Check the Owner's offline export, including the exact archived SGLang originals when present."""

import ast
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_host.business_cli import main
from pilot_infra import pd_site_aux as aux
from pilot_infra import pd_site_bundle as site_bundle
from pilot_infra import pd_site_candidates as exporter
from pilot_infra import pd_site_decode as decode
from pilot_infra import pd_site_prefill as prefill


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def write_sources(root, contents):
    for name, raw in contents.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(raw)


@pytest.fixture
def sample(tmp_path, monkeypatch):
    raw = {name: f"# fixture for {name}\n".encode() for name in {*prefill.PREFILL_ORIGINAL, *decode.ORIGINAL}}
    root = tmp_path / "private-owner-directory"
    write_sources(root, raw)
    monkeypatch.setattr(prefill, "PREFILL_ORIGINAL", {name: sha(raw[name]) for name in prefill.PREFILL_ORIGINAL})
    monkeypatch.setattr(decode, "ORIGINAL", {name: sha(raw[name]) for name in (decode.CHAT, decode.DECODE)})
    monkeypatch.setattr(prefill, "build_slice_sources", lambda data: {k: v + "# prefill\n" for k, v in data.items()})
    monkeypatch.setattr(decode, "build_site_decode_sources", lambda sources, *, paged, ranked: {k: v + "# decode\n" for k, v in sources.items()} if paged else {})
    monkeypatch.setattr(aux, "build_receiver", lambda source, *, ranked: source + "# decode\n")
    return root, raw


def argv(owner, root, target):
    return ["--root", str(owner), "distributed", "export-site-candidates", "--source-root", str(root), "--output", str(target)]


def test_export_contains_only_role_candidates_and_reproducible_public_metadata(tmp_path, sample, capsys):
    root, raw = sample
    (root / "private.json").write_text("unrelated-local-data", encoding="utf-8")
    owner, first, second = (tmp_path / name for name in ("unused", "one.zip", "two.zip"))
    main(argv(owner, root, first))
    receipt = json.loads(capsys.readouterr().out)
    assert not owner.exists() and receipt["formal_acceptance"] is False
    with zipfile.ZipFile(first) as bundle:
        manifest = json.loads(bundle.read("manifest.json"))
        assert manifest["formal_acceptance"] is False
        assert set(manifest["observation_scope"]) == {"prefill", "decode"}
        assert set(bundle.namelist()) == {*manifest["files"], "manifest.json"}
        assert receipt["manifest_sha256"] == sha(bundle.read("manifest.json"))
        assert manifest["files"] == receipt["files"] and len(manifest["files"]) == 6
        assert manifest["decode_aux_required_originals"] == {aux.CODEC: aux.ORIGINAL_CODEC}
        for entry, item in manifest["files"].items():
            role, name = entry.split("/", 1)
            assert role == item["role"] and name in (prefill.PREFILL_ORIGINAL if role == "prefill" else {*decode.ORIGINAL, aux.CONNECTOR})
            assert sha(raw[name]) == item["source_sha256"]
            assert bundle.read(entry) == raw[name] + f"# {role}\n".encode()
            assert sha(bundle.read(entry)) == item["candidate_sha256"]
    assert b"unrelated-local-data" not in first.read_bytes() and root.name.encode() not in first.read_bytes()
    assert exporter.export_site_candidates(root, second) == receipt
    assert first.read_bytes() == second.read_bytes() and sha(first.read_bytes()) == receipt["archive_sha256"]


@pytest.mark.parametrize("defect", ["missing", "newline", "oversize", "directory"])
def test_exports_require_all_pinned_bytes_before_publishing(tmp_path, sample, defect):
    root, _ = sample
    target, path = tmp_path / "result.zip", root / decode.CHAT
    if defect == "newline":
        path.write_bytes(path.read_bytes().replace(b"\n", b"\r\n"))
    elif defect == "oversize":
        with path.open("wb") as stream:
            stream.truncate(exporter.MAX_SOURCE_BYTES + 1)
    else:
        path.unlink()
        if defect == "directory":
            path.mkdir()
    with pytest.raises((ValueError, FileNotFoundError)):
        exporter.export_site_candidates(root, target)
    assert list(tmp_path.iterdir()) == [root]


@pytest.mark.parametrize("directory", ["source", "nested", "output"])
def test_directory_alias_cannot_redirect_an_export(tmp_path, sample, directory):
    root, _ = sample
    target = tmp_path / "result.zip"
    if directory == "source":
        real, alias = root, tmp_path / "link"
        root = alias
    elif directory == "nested":
        alias = root / "srt" / "disaggregation"
        real = root / "moved"
        alias.rename(real)
    else:
        real, alias = tmp_path / "out", tmp_path / "link"
        real.mkdir()
        target = alias / "result.zip"
    if os.name == "nt":
        import _winapi
        _winapi.CreateJunction(str(real), str(alias))
    else:
        alias.symlink_to(real, target_is_directory=True)
    with pytest.raises(ValueError):
        exporter.export_site_candidates(root, target)
    assert not target.exists()


def test_concurrent_export_only_one_writer_can_publish(tmp_path, sample):
    root, _ = sample
    target = tmp_path / "race.zip"

    def publish(_):
        try:
            return exporter.export_site_candidates(root, target)["archive_sha256"]
        except FileExistsError:
            return None

    with ThreadPoolExecutor(max_workers=4) as pool:
        winners = [value for value in pool.map(publish, range(4)) if value]
    assert winners == [sha(target.read_bytes())]
    assert set(tmp_path.iterdir()) == {target, root}


def test_write_failure_leaves_no_output_or_partial_zip(tmp_path, sample, monkeypatch):
    root, _ = sample

    def fail(_):
        raise OSError("local output unavailable")

    monkeypatch.setattr(exporter.os, "fsync", fail)
    with pytest.raises(OSError, match="local output unavailable"):
        exporter.export_site_candidates(root, tmp_path / "result.zip")
    assert list(tmp_path.iterdir()) == [root]


def test_traversal_and_wrong_output_type_are_rejected(tmp_path, sample):
    root, _ = sample
    for source, output in [(root / ".." / root.name, tmp_path / "result.zip"), (root, tmp_path / "result.whl")]:
        with pytest.raises(ValueError):
            exporter.export_site_candidates(source, output)
    assert list(tmp_path.iterdir()) == [root]


def test_existing_outputs_and_unrelated_owner_options_are_rejected(tmp_path, sample, capsys):
    root, _ = sample
    owner, target = tmp_path / "unused", tmp_path / "existing.zip"
    target.write_bytes(b"owner's original")
    with pytest.raises(SystemExit) as failure:
        main(argv(owner, root, target))
    assert failure.value.code == 2 and "already exists" in capsys.readouterr().err
    assert target.read_bytes() == b"owner's original" and not owner.exists()
    for extra in (["--task-id", "task"], ["--file", str(tmp_path / "absent")], ["--run-id", "run"], ["--phase", "cold"]):
        with pytest.raises(SystemExit) as failure:
            main(argv(owner, root, target) + extra)
        assert failure.value.code == 2 and "requires only" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        main(["--root", str(owner), "distributed", "readiness", "--source-root", str(root)])
    assert "applies to" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        main(["--root", str(owner), "distributed", "readiness", "--aux-protocol", "source_rank_v1"])
    assert "--aux-protocol applies to" in capsys.readouterr().err
    assert set(tmp_path.iterdir()) == {root, target}


def _exported_site_archive(protocol):
    from tests.test_pd_site_prefill import read_archived_sources

    project = Path(__file__).resolve().parents[1]
    names = {**prefill.PREFILL_ORIGINAL, **decode.ORIGINAL}
    original = read_archived_sources(names)
    prefill_pins = prefill.RANKED_SLICE_SOURCES if protocol else prefill.SLICE_SOURCES
    decode_pins = decode.RANKED_AUX_SOURCES if protocol else decode.PAGED_AUX_SOURCES
    pins = {"prefill/" + name: pin for name, pin in prefill_pins.items()}
    pins.update({"decode/" + name: decode_pins[name] for name in (*decode.ORIGINAL, aux.CONNECTOR)})
    cli = Path(sys.executable).with_name("pilot-harness.exe" if os.name == "nt" else "pilot-harness")
    command = [str(cli)] if cli.is_file() else [sys.executable, "-m", "pilot_host.cli"]
    with tempfile.TemporaryDirectory() as work:
        base = Path(work).resolve()
        root, target = base / "sglang", base / "observations.zip"
        write_sources(root, {name: original[name].encode() for name in names})
        args = [*command, "business", *argv(base / "unused-owner", root, target)]
        if protocol:
            args.extend(["--aux-protocol", protocol])
        result = subprocess.run(args, capture_output=True, text=True, cwd=project, timeout=45, check=True)
        receipt = json.loads(result.stdout)
        assert receipt["archive_sha256"] == sha(target.read_bytes())
        checked = site_bundle.checked_archive(target, receipt["archive_sha256"])
        assert sha(checked["manifest.json"]) == receipt["manifest_sha256"]
        with zipfile.ZipFile(target) as bundle:
            manifest = json.loads(bundle.read("manifest.json"))
            assert manifest["formal_acceptance"] is False
            assert manifest.get("pd_aux_protocol") == protocol and ("pd_aux_protocol" in manifest) == bool(protocol)
            assert len(bundle.namelist()) == 7 and receipt["manifest_sha256"] == sha(bundle.read("manifest.json"))
            for entry, pin in pins.items():
                _, name = entry.split("/", 1)
                assert sha(bundle.read(entry)) == manifest["files"][entry]["candidate_sha256"] == pin
                assert sha((root / name).read_bytes()) == manifest["files"][entry]["source_sha256"]
                compile(bundle.read(entry), name, "exec")
        retry = subprocess.run(args, capture_output=True, text=True, cwd=project, timeout=45)
        assert retry.returncode == 2 and "already exists" in retry.stderr
        assert sha(target.read_bytes()) == receipt["archive_sha256"] and set(base.iterdir()) == {root, target}
        if protocol:
            repeated = base / "second.zip"
            assert exporter.export_site_candidates(root, repeated, aux_protocol=protocol) == receipt
            assert repeated.read_bytes() == target.read_bytes()
        yield receipt["archive_sha256"], checked, original
    assert not base.exists()


@pytest.fixture(scope="module")
def exported_site_archive():
    yield from _exported_site_archive(None)


@pytest.fixture(scope="module")
def ranked_site_archive():
    yield from _exported_site_archive("source_rank_v1")


@pytest.mark.parametrize("defect", ["unknown", "unset", "old_tagged", "old_prefill", "old_decode"])
def test_checked_ranked_archive_requires_matching_both_roles_and_protocol(exported_site_archive, ranked_site_archive, tmp_path, defect):
    _, legacy, _ = exported_site_archive
    _, ranked, _ = ranked_site_archive
    entries = dict(legacy if defect == "old_tagged" else ranked)
    manifest = json.loads(entries["manifest.json"])
    if defect == "unset":
        del manifest["pd_aux_protocol"]
    elif defect in ("old_prefill", "old_decode"):
        prefix = defect.removeprefix("old_") + "/"
        for name in manifest["files"]:
            if name.startswith(prefix):
                entries[name] = legacy[name]
                manifest["files"][name]["candidate_sha256"] = sha(entries[name])
    else:
        manifest["pd_aux_protocol"] = "unknown" if defect == "unknown" else "source_rank_v1"
    entries["manifest.json"] = json.dumps(manifest).encode()
    path = tmp_path / "changed.zip"
    path.write_bytes(site_bundle.archive_bytes(entries))
    with pytest.raises(ValueError):
        site_bundle.checked_archive(path, sha(path.read_bytes()))


@pytest.mark.parametrize("role", ["prefill", "decode"])
@pytest.mark.parametrize("widths,page", [((2, 2), None), ((2, 4), None), ((2, 4), 4), ((4, 2), 1)])
def test_single_export_is_admitted_for_both_roles_and_frozen_widths(exported_site_archive, ranked_site_archive, tmp_path, monkeypatch, widths, page, role):
    from pilot_infra import pd_site_control, pd_site_docker, pd_site_overlay
    from tests.test_pd_site_docker import candidate_fixture, launch

    archives = {item[0]: item[1] for item in (exported_site_archive, ranked_site_archive)}
    ranked = widths == (4, 2)
    archive = (ranked_site_archive if ranked else exported_site_archive)[0]
    f = candidate_fixture(tmp_path, monkeypatch, role)
    raw = f.profile["plan"]
    for node in raw["nodes"]:
        node["gpu_ids"] = list(range(widths[0] if node["role"] == "prefill" else widths[1]))
    if page:
        raw["pd_page_size"] = page
    if ranked:
        with pytest.raises(ValueError):
            pd_site_docker.freeze_recipe(raw, role, "/srv/model")
        raw["pd_aux_protocol"] = "source_rank_v1"
    frozen = pd_site_docker.freeze_recipe(raw, role, "/srv/model")
    f.profile.update(frozen, candidates={"archive_sha256":archive}, capture={"root":"/published", "observer_uid":5001, "writer_gid":5002})
    f.scope["plan_digest"] = frozen["plan_digest"]
    f.docker.rows[f.docker.holder]["Config"]["Labels"]["pilot.pd.plan"] = frozen["plan_digest"]
    monkeypatch.setattr(pd_site_docker.worker, "musa_capacity", lambda: (dict.fromkeys(range(4), 10000), set()))
    installed_folders = {checksum: tmp_path / str(index) for index, checksum in enumerate(archives)}
    for checksum, entries in archives.items():
        write_sources(installed_folders[checksum], entries)
    monkeypatch.setattr(site_bundle, "_trusted", lambda *_, **__: None)
    def installed(state, archive_sha256, role, *, with_pins):
        assert with_pins
        assert state == f.state
        files = site_bundle._installed(installed_folders[archive_sha256], archive_sha256)
        pins = {name.split("/", 1)[1]: item["candidate_sha256"] for name, item in files.items() if name.startswith(role + "/")}
        return {name: f"/installed/{archive_sha256}/{role}/{name}" for name in pins}, pins
    monkeypatch.setattr(site_bundle, "verified_sources", installed)
    recipe = frozen["recipe"]
    assert pd_site_control._recipe(f.scope, recipe)
    other, = set(archives) - {archive}
    f.profile["candidates"]["archive_sha256"] = other
    pd_site_docker.worker.atomic(f.approved, f.profile)
    with pytest.raises(pd_site_docker.AdmissionIssue):
        f.backend.admit(f.scope, recipe)
    f.recipe = recipe
    with pytest.raises(pd_site_docker.AdmissionIssue):
        launch(f)
    assert not f.docker.started
    f.profile["candidates"]["archive_sha256"] = archive
    pd_site_docker.worker.atomic(f.approved, f.profile)
    assert all(f.backend.admit(f.scope, recipe).values())
    if ranked:
        assert recipe["pd_aux_protocol"] == "source_rank_v1"
        with pytest.raises(ValueError):
            pd_site_control._recipe(f.scope, {k: v for k, v in recipe.items() if k != "pd_aux_protocol"})
        monkeypatch.setattr(pd_site_docker, "_channel", lambda *_: Path("/published/channel"))
        assert launch(f)
        engine, = [f.docker.rows[i] for i in f.docker.started if f.docker.rows[i]["Config"]["Labels"]["pilot.pd.component"] == role]
        args = engine["Config"]["Cmd"]
        assert json.loads(args[args.index(pd_site_overlay.INSPECT) + 1]) == recipe["head_slice_sources"]
        mounts = [m for m in engine["HostConfig"]["Mounts"] if m["Target"].startswith(f.package + "/")]
        assert len(mounts) == 3 and all(m["ReadOnly"] and (archive + "/" + role + "/") in m["Source"] for m in mounts)
    if widths[0] != widths[1]:
        command = recipe["material"]["commands"][role]
        assert command[command.index("--page-size") + 1] == str(page or 1)


@pytest.mark.parametrize("hybrid", [False, True])
def test_exported_decode_hooks_accept_equal_width_kv_and_mamba_and_read_only_request_tokens(exported_site_archive, monkeypatch, hybrid):
    from tests.test_pd_site_content import Buffer, _request

    _, members, _ = exported_site_archive
    events = []
    hooks = {"_pilot_decode_active":lambda _:True, "_pilot_emit_site_decode":lambda slot,event:events.append(event)}
    tree = ast.parse(members["decode/" + decode.DECODE])
    names = {"_pilot_pd_content", "_pilot_pd_ranges", "_pilot_decode_mapping", "_pilot_decode_before", "_pilot_decode_after",
             "_pilot_slice_leaf", "_pilot_slice_received"}
    exec("\n".join(ast.unparse(fn) for fn in tree.body if isinstance(fn, ast.FunctionDef) and fn.name in names), hooks)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(is_tensor=lambda x:isinstance(x, Buffer), uint8=Buffer.dtype, strided=Buffer.layout))
    dst, dr, pages, slot, blocks = _request(0, 71, "r", source=False, hybrid=hybrid)
    _, _, _, _, source = _request(0, 71, "r", source=True, hybrid=hybrid)
    hooks["_pilot_decode_before"](dst, dr, pages, [[SimpleNamespace(item=lambda:slot)]] if hybrid else [], 0)
    for before, after in zip(source, blocks, strict=True):
        after.numpy()[:] = before.numpy()
    hooks["_pilot_decode_after"](dst.transfer_queue, dr, 71)
    assert [e["kind"] for e in events] == ["receive_before", "receive_after"]
    for event in events:
        decode._receive_event(event, 0)
    proof = decode._received_content(list(enumerate(events, 1)), 3, {"rank":0, "rid":"r", "room":71}, [])
    assert bool(proof["received_content"]["state_buffers"]) is hybrid
    if hybrid:
        assert "received_tokens" not in proof
    else:
        logical_leaves = [hashlib.sha256(block.numpy()[:2] if i % 2 else block.numpy()).digest() for i, block in enumerate(blocks)]
        assert proof["received_tokens"] == {"input_tokens":3, "page_size":2, "request_payload_sha256":sha(b"".join(logical_leaves))}


def test_previous_direct_archive_still_opens_with_its_original_decode_and_prefill_pins(exported_site_archive, tmp_path):
    _, current, originals = exported_site_archive
    legacy = dict(current)
    manifest = json.loads(legacy["manifest.json"])
    for role, pins, build in (("decode", decode.ORIGINAL, decode.build_site_decode_sources),
                              ("prefill", prefill.PREFILL_ORIGINAL, prefill.build_site_prefill_sources)):
        for name, source in build({k:originals[k] for k in pins}).items():
            key = role + "/" + name
            legacy[key] = source.encode()
            manifest["files"][key]["candidate_sha256"] = sha(legacy[key])
    legacy["manifest.json"] = json.dumps(manifest).encode()
    archive = tmp_path / "previous.zip"
    archive.write_bytes(site_bundle.archive_bytes(legacy))
    assert site_bundle.checked_archive(archive, sha(archive.read_bytes())) == legacy


def test_installed_runtime_export_and_isolated_role_startup(tmp_path):
    project = Path(__file__).resolve().parents[1]
    cli = Path(sys.executable).with_name("pilot-harness.exe" if os.name == "nt" else "pilot-harness")
    command = [str(cli)] if cli.is_file() else [sys.executable, "-m", "pilot_host.cli"]
    first, second = tmp_path / "site.pyz", tmp_path / "copy.pyz"
    unused = tmp_path / "owner"
    args = [*command, "business", "--root", str(unused), "distributed", "export-site-runtime", "--output", str(first)]
    proc = subprocess.run(args, cwd=project, capture_output=True, text=True, check=True, timeout=45)
    receipt = json.loads(proc.stdout)
    assert not unused.exists() and receipt["archive_sha256"] == sha(first.read_bytes())
    assert exporter.export_site_runtime(second) == receipt and first.read_bytes() == second.read_bytes()
    with zipfile.ZipFile(first) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest == {"schema": 1, "protocol": "pilot-pd-site-v1", "files": receipt["files"]}
        assert set(archive.namelist()) == {*manifest["files"], "manifest.json"}
        for name, checksum in manifest["files"].items():
            assert name == "__main__.py" or (name.startswith("pilot_infra/") and name.endswith(".py") and name.count("/") == 1)
            assert sha(archive.read(name)) == checksum
    code = """
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from pilot_infra.pd_site_control import PDSiteControl
from pilot_infra.pd_site_docker import PDSiteDocker
from pilot_infra.pd_site_observer import PDSiteObserver
from pilot_infra.pd_site_observer_store import PDObserverStore
from pilot_infra.pd_site_server import main
root = Path(sys.argv[2])
for role in ("control", "observer"):
    (root / role).mkdir(mode=0o700)
control = PDSiteControl(root / "control", PDSiteDocker(root / "control"), initialize=True)
control.sweep_expired()
PDObserverStore(root / "observer", initialize=True)
PDSiteObserver(root / "observer").close()
assert all("site-packages" not in entry for entry in sys.path)
assert all(sys.argv[1] in obj.__file__ for name, obj in sys.modules.items() if name.startswith("pilot_infra"))
"""
    subprocess.run([sys.executable, "-I", "-S", "-B", "-c", code, str(first), str(tmp_path)],
                   cwd=tmp_path, check=True, timeout=30)
    help_result = subprocess.run([sys.executable, "-I", "-S", "-B", str(first), "--help"], cwd=tmp_path,
                                 capture_output=True, text=True, check=True, timeout=30)
    assert "--client-uid" in help_result.stdout and "--state-dir" in help_result.stdout
    for command, option in (("attest-node", "--help"), ("fingerprint-model", "--max-bytes"), ("install-candidates", "--sha256"),
                            ("observer-store", "capture-baseline")):
        result = subprocess.run([sys.executable, "-I", "-S", "-B", str(first), command, "--help"], cwd=tmp_path,
                                capture_output=True, text=True, check=True, timeout=30)
        assert option in result.stdout
    observer = tmp_path / "private-observer"
    observer.mkdir(mode=0o700)
    init = subprocess.run([sys.executable, "-I", "-S", "-B", str(first), "observer-store", "--state-dir",
                           str(observer), "init"], cwd=tmp_path, capture_output=True, text=True, check=True, timeout=30)
    assert json.loads(init.stdout) == {"initialized": True} and (observer / "observer.sqlite3").is_file()
    with pytest.raises(FileExistsError):
        exporter.export_site_runtime(first)
    assert sha(first.read_bytes()) == receipt["archive_sha256"]


@pytest.mark.parametrize("extra", [["--server-id", "unused"], ["--run-id", "run"], ["--source-root", "."], ["--file", "absent"]])
def test_runtime_export_rejects_unrelated_owner_arguments_and_suffix(tmp_path, extra):
    output = tmp_path / "runtime.pyz"
    with pytest.raises(SystemExit) as error:
        main(["--root", str(tmp_path), "distributed", "export-site-runtime", "--output", str(output), *extra])
    assert error.value.code == 2 and not output.exists()
    with pytest.raises(ValueError, match="pyz"):
        exporter.export_site_runtime(tmp_path / "wrong.zip")
