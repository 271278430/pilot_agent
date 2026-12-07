import hashlib
import json
import os

import pytest

from pilot_infra import pd_engine_inventory as inventory


def setup_package(root):
    package = root / "engine"
    package.mkdir()
    (package / "layers").mkdir()
    for name in ("config.py", "model.py", "empty", "layers/block.py"):
        (package / name).write_bytes(b"" if name == "empty" else name.encode())
    return package


def capture(package, *, implementation=inventory.capture_engine_inventory, check=None):
    def stable():
        return (package, 12, "fixture-generation", package.stat().st_ino)
    return implementation(check or stable, role="decode", container_id="a"*64, recipe_sha256="b"*64)


def test_portable_collector_returns_same_canonical_wire_format_as_node_witness(tmp_path, monkeypatch):
    package = setup_package(tmp_path)
    # An existing source can have different birth and change times on Windows.
    (package / "model.py").write_text("# revised model")
    namespace = {}
    monkeypatch.setattr(inventory.inspect, "getsource", lambda _: pytest.fail("Active Owner reread updated collector source"))
    exec(inventory.engine_inventory_source(), namespace)
    installed, exported = capture(package), capture(package, implementation=namespace["capture_engine_inventory"])
    assert installed["files"] == exported["files"]
    rows = installed["files"]
    assert [r["path"] for r in rows] == ["config.py", "empty", "layers/block.py", "model.py"]
    assert [r["sha256"] for r in rows] == [hashlib.sha256((package / r["path"]).read_bytes()).hexdigest() for r in rows]
    reference = json.dumps(rows, separators=(",", ":"), ensure_ascii=True).encode()
    for result in (installed, exported):
        witness = result["witness"]
        assert witness["encoded_sha"] == hashlib.sha256(reference).hexdigest() and witness["count"] == 4
        assert witness["role"] == "decode" and witness["container_id"] == result["container_id"]
        assert witness["recipe_sha256"] == result["recipe_sha256"]
    assert inventory.engine_inventory_bytes([{k: r[k] for k in reversed(r)} for r in rows]) == reference


@pytest.mark.parametrize("fault", ["changed_generation", "added_file", "oversize", "replaced_inode", "deadline", "missing_check", "alias"])
def test_collector_rejects_incomplete_or_unstable_snapshots(tmp_path, monkeypatch, fault):
    package = setup_package(tmp_path)
    seen = 0

    def check():
        nonlocal seen
        seen += 1
        if fault == "missing_check":
            raise PermissionError("read-only mount not authorized")
        return (package, 12 + (seen if fault == "changed_generation" else 0), "started", package.stat().st_ino)

    original = inventory._read_engine_file

    def read(path, signature, deadline):
        if path.name == "model.py":
            if fault == "added_file":
                (package / "other.py").touch()
            elif fault == "replaced_inode":
                replacement = package / "replacement"
                replacement.write_text("replacement")
                replacement.replace(path)
            elif fault == "deadline":
                deadline = -1
        return original(path, signature, deadline)

    monkeypatch.setattr(inventory, "_read_engine_file", read)
    if fault == "oversize":
        with (package / "model.py").open("wb") as stream:
            stream.truncate(4_000_001)
    if fault == "alias":
        # Path.resolve differs even when creating OS symlinks needs special Windows privileges.
        package = package / "layers" / ".."
    with pytest.raises((ValueError, OSError)):
        capture(package, check=check)


def test_node_denies_symlink_entries(tmp_path):
    package = setup_package(tmp_path)
    target = package / "empty-directory"
    target.mkdir()
    try:
        (package / "link").symlink_to(target, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            raise
        import _winapi

        _winapi.CreateJunction(str(target), str(package / "link"))
    with pytest.raises(ValueError, match="symlink|aliased"):
        capture(package)


def test_node_denies_file_with_an_alias_outside_the_inventory(tmp_path):
    package = setup_package(tmp_path)
    os.link(package / "model.py", tmp_path / "another-name")
    with pytest.raises(ValueError, match="hard link"):
        capture(package)
