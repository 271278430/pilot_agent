"""Check the installed site archive against the original and candidate bytes pinned in the runtime."""

import hashlib
import json
import os
import stat
import sys
import tempfile
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from pilot_infra import pd_site_bundle as bundle


def sha(data):
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def archive(tmp_path, monkeypatch):
    raw = {}
    expected = {"prefill": {}, "decode": {}}
    files = {}
    for role in expected:
        for name in bundle.selected_sources(role):
            entry = role + "/" + name
            raw[entry] = (entry + "\n").encode()
            original, candidate = sha(name.encode()), sha(raw[entry])
            expected[role][name] = original, candidate
            files[entry] = {"role": role, "source_sha256": original, "candidate_sha256": candidate}
    monkeypatch.setattr(bundle, "selected_sources", lambda role, *, aux_protocol=None: expected[role])
    raw["manifest.json"] = json.dumps({
        "schema": 1, "artifact": "sglang_pd_site_candidates", "formal_acceptance": False, "files": files,
        "decode_aux_required_originals": {bundle.aux.CODEC: bundle.aux.ORIGINAL_CODEC},
        "observation_scope": {"prefill": "diagnostic", "decode": "diagnostic"},
    }).encode()
    path = tmp_path / "candidates.zip"
    path.write_bytes(bundle.archive_bytes(raw))
    return raw, path


def test_checked_bytes_are_complete_without_loading_candidate_code(archive):
    raw, path = archive
    assert bundle.checked_archive(path, sha(path.read_bytes())) == raw
    with pytest.raises(ValueError, match="SHA-256"):
        bundle.checked_archive(path, "f" * 64)
    for hint in [None, "../elsewhere", "F" * 64]:
        with pytest.raises(ValueError, match="SHA-256"):
            bundle.checked_archive(path, hint)


@pytest.mark.parametrize("defect", [
    "payload", "subset", "unknown", "traversal", "alias", "source", "pin", "role", "codec",
    "formal", "duplicate_key", "compression", "duplicate_entry", "trailing_bytes",
])
def test_archive_digest_alone_cannot_authorize_foreign_content(archive, defect):
    raw, path = archive
    name = next(iter(raw))
    manifest = json.loads(raw["manifest.json"])
    if defect == "payload":
        raw[name] += b"another byte"
    elif defect == "subset":
        raw.pop(name)
    elif defect in {"unknown", "traversal"}:
        raw[{"unknown": "extra.py", "traversal": "../changed.py"}[defect]] = raw.pop(name)
    elif defect in {"source", "pin", "role"}:
        key = {"source": "source_sha256", "pin": "candidate_sha256", "role": "role"}[defect]
        manifest["files"][name][key] = "unreviewed"
    elif defect == "codec":
        manifest["decode_aux_required_originals"][bundle.aux.CODEC] = "0" * 64
    elif defect == "formal":
        manifest["formal_acceptance"] = True
    raw["manifest.json"] = json.dumps(manifest).encode()
    if defect == "duplicate_key":
        raw["manifest.json"] = b'{"schema":1,' + raw["manifest.json"][1:]
    path.write_bytes(bundle.archive_bytes(raw, compressed=(defect == "compression")))
    if defect == "alias":
        # Windows' ZIP writer normalizes backslashes, so change the stored names.
        with zipfile.ZipFile(path) as z:
            offset = z.getinfo(name).header_offset + 30
            central = z.start_dir
        encoded = name.encode()
        data = bytearray(path.read_bytes())
        offset2 = data.index(encoded, central)
        for start in (offset, offset2):
            data[start:start + len(encoded)] = encoded.replace(b"/", b"\\")
        path.write_bytes(data)
    if defect == "duplicate_entry":
        with zipfile.ZipFile(path, "a") as z, pytest.warns(UserWarning):
            z.writestr("manifest.json", raw["manifest.json"])
    if defect == "trailing_bytes":
        with path.open("ab") as stream:
            stream.write(b"extra")
    with pytest.raises(ValueError):
        bundle.checked_archive(path, sha(path.read_bytes()))


def test_runtime_requires_all_original_sources_and_the_later_decode_reader():
    assert len(bundle.selected_sources("prefill")) == len(bundle.selected_sources("decode")) == 3
    assert bundle.selected_sources("decode")[bundle.aux.CONNECTOR] == (bundle.aux.ORIGINAL_CONNECTOR, bundle.aux.RECEIVER_PIN)
    with pytest.raises(ValueError):
        bundle.selected_sources("router")


@pytest.mark.parametrize("perms,nlink,uid,dir_ok", [
    (stat.S_IFREG | 0o644, 1, 0, False), (stat.S_IFREG | 0o444, 2, 0, False),
    (stat.S_IFREG | 0o444, 1, 9, False), (stat.S_IFLNK | 0o444, 1, 0, False),
    (stat.S_IFDIR | 0o777, 1, 0, True), (stat.S_IFDIR | 0o755, 1, 9, True),
])
def test_installed_sources_reject_wrong_mode_owner_or_link(perms, nlink, uid, dir_ok):
    from types import SimpleNamespace

    with pytest.raises(ValueError):
        bundle._trusted(SimpleNamespace(st_mode=perms, st_nlink=nlink, st_uid=uid), directory=dir_ok)


def test_nonadministrator_cannot_create_local_mount_sources(tmp_path, monkeypatch):
    if sys.platform == "linux":
        monkeypatch.setattr(os, "geteuid", lambda: 1001)
    with pytest.raises(ValueError, match="administrator"):
        bundle.install_candidates(tmp_path, tmp_path / "absent", "a" * 64)
    assert list(tmp_path.iterdir()) == []


@pytest.mark.skipif(sys.platform != "linux" or getattr(os, "geteuid", lambda: 1)() != 0,
                    reason="Requires root-owned POSIX files and directory-fd installation")
def test_atomic_repeat_recovery_and_tampered_installed_mount(tmp_path, archive):
    raw, path = archive
    checksum = sha(path.read_bytes())
    state = tmp_path / "control"
    state.mkdir(mode=0o700)
    store = state / "docker-candidates"
    store.mkdir(mode=0o700)
    stage = store / (".install-" + checksum)
    stage.mkdir(mode=0o700)
    (stage / "interrupted-part").write_text("incomplete")
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda _: bundle.install_candidates(state, path, checksum), range(4)))
    assert all(r == results[0] for r in results)
    assert results[0]["manifest_sha256"] == sha(raw["manifest.json"]) and results[0]["formal_acceptance"] is False
    assert set(store.iterdir()) == {store / checksum}
    for role in ("prefill", "decode"):
        mounted = bundle.verified_sources(state, checksum, role)
        for name, source in mounted.items():
            assert source == store / checksum / role / name
            assert source.read_bytes() == raw[role + "/" + name] and stat.S_IMODE(source.stat().st_mode) == 0o444
    first = next(iter(mounted.values()))
    unrelated = tmp_path / "link"
    os.link(first, unrelated)
    with pytest.raises(ValueError, match="read-only"):
        bundle.verified_sources(state, checksum, "decode")
    unrelated.unlink()
    first.chmod(0o644)
    first.write_bytes(b"modified")
    first.chmod(0o444)
    with pytest.raises(ValueError, match="bytes"):
        bundle.install_candidates(state, path, checksum)
    assert first.read_bytes() == b"modified"


def test_installed_bundle_checks_complete_tree_and_archive_identity_on_any_platform(archive, tmp_path, monkeypatch):
    raw, path = archive
    folder = tmp_path / "content"
    for name, data in raw.items():
        item = folder / name
        item.parent.mkdir(parents=True, exist_ok=True)
        item.write_bytes(data)
    # Windows has a different ACL model. Mode and ownership rules are checked
    # independently above; exercise the complete filesystem/content path here.
    monkeypatch.setattr(bundle, "_trusted", lambda *_, **__: None)
    bundle._installed(folder, sha(path.read_bytes()))
    with pytest.raises(ValueError, match="reproduce"):
        bundle._installed(folder, "0" * 64)
    (folder / "decode" / "foreign.txt").write_text("wrong")
    with pytest.raises(ValueError, match="unexpected"):
        bundle._installed(folder, sha(path.read_bytes()))


@pytest.mark.skipif(sys.platform != "linux" or getattr(os, "geteuid", lambda: 1)() != 0,
                    reason="Checks the Linux non-root control account after a real uid drop")
def test_control_service_only_needs_traversal_through_root_ancestor(archive):
    _, path = archive
    checksum = sha(path.read_bytes())
    with tempfile.TemporaryDirectory(dir="/tmp") as parent:
        base = Path(parent)
        base.chmod(0o711)
        state = base / "control"
        state.mkdir(mode=0o700)
        os.chown(state, 65534, 65534)
        bundle.install_candidates(state, path, checksum)
        pid = os.fork()
        if pid == 0:
            try:
                os.setgroups([])
                os.setgid(65534)
                os.setuid(65534)
                assert not os.access(base, os.R_OK)
                assert len(bundle.verified_sources(state, checksum, "decode")) == 3
            except BaseException:
                os._exit(1)
            os._exit(0)
        _, status = os.waitpid(pid, 0)
        assert os.waitstatus_to_exitcode(status) == 0
