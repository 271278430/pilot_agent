"""Static wheel requirements compared with the Owner's recorded target-image inventory."""

import hashlib
import json
import struct
import zipfile
from pathlib import Path

import pytest

from pilot_host.asset_cli import main
from pilot_infra.store import digest
from pilot_infra.wheel_abi import elf_requirements, inspect_wheel
from pilot_infra.wheel_cache import BASE


def shared_object(tags=None, names=b"\0libsample.so.5\0"):
    # ELF64 ET_DYN with two program headers, one dynamic table and no section table.
    ident = b"\x7fELF\x02\x01\x01" + bytes(9)
    dynamic_at = 64 + 2 * 56
    tags = [(5, None), (10, len(names)), (1, 1), (0, 0)] if tags is None else tags
    table_size = len(tags) * 16
    strings_at = dynamic_at + table_size
    size = strings_at + len(names)
    header = struct.pack("<16sHHIQQQIHHHHHH", ident, 3, 62, 1, 0, 64, 0, 0, 64, 56, 2, 64, 0, 0)
    load = struct.pack("<IIQQQQQQ", 1, 4, 0, 0, 0, size, size, 4096)
    dynamic = struct.pack("<IIQQQQQQ", 2, 4, dynamic_at, dynamic_at, dynamic_at, table_size, table_size, 8)
    tags = b"".join(struct.pack("<qQ", k, strings_at if v is None else v) for k, v in tags)
    return header + load + dynamic + tags + names


@pytest.fixture
def cached(tmp_path):
    filename = "sample-1.0-cp310-cp310-manylinux_2_35_x86_64.whl"
    source = tmp_path / filename
    with zipfile.ZipFile(source, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("sample/engine.so", shared_object())
    checksum = hashlib.sha256(source.read_bytes()).hexdigest()
    folder = tmp_path / BASE / "sha256" / checksum
    folder.mkdir(parents=True)
    source.rename(folder / filename)
    return tmp_path, filename, checksum


@pytest.mark.parametrize("soname,missing", [("libsample.so.4", ["libsample.so.5"]), ("libsample.so.5", [])])
def test_cli_compares_the_pinned_member_without_loading_it(cached, capsys, soname, missing):
    root, filename, checksum = cached
    inventory = {"image_id": "sha256:" + "a" * 64, "library_families": {"libsample.so": [soname]}}
    source = root / "target.json"
    source.write_text(json.dumps(inventory), encoding="utf-8")
    main(["--root", str(root), "inspect-wheel", filename, "--sha256", checksum,
          "--member", "sample/engine.so", "--inventory", str(source)])
    report = json.loads(capsys.readouterr().out)
    assert report["architecture"] == "EM_X86_64" and report["dt_needed"] == ["libsample.so.5"]
    assert report["checks"][0]["missing_from_inventory"] == missing
    assert report["status"] == ("soname_missing_from_inventory" if missing else "inspected")
    assert report["inventory_source"] == "owner_supplied" and not report["runtime_compatibility_verified"]
    saved = json.loads(Path(report["receipt_path"]).read_text(encoding="utf-8"))
    assert digest(saved) == report["review_sha256"] and saved["checks"] == report["checks"]


def test_rejects_changed_archive_and_invalid_selection(cached):
    root, filename, checksum = cached
    inventory = {"image_id": "sha256:" + "a" * 64, "library_families": {"libsample.so": []}}
    with pytest.raises(ValueError, match="shared object"):
        inspect_wheel(root, filename, checksum, "../engine.so", inventory)
    with pytest.raises(ValueError, match="observed library names"):
        inspect_wheel(root, filename, checksum, "sample/engine.so",
                      {**inventory, "library_families": {"libsample.so": ["libanother.so.5"]}})
    (root / BASE / "sha256" / checksum / filename).write_bytes(b"other wheel")
    with pytest.raises(ValueError, match="digest"):
        inspect_wheel(root, filename, checksum, "sample/engine.so", inventory)


@pytest.mark.parametrize("tags", [
    [(5, None), (10, 1), (1, 1), (0, 0)],
    [(5, None), (10, 5), (1, 1), (0, 0)],
    [(5, None), (10, 16), (10, 1), (1, 1), (0, 0)],
    [(5, None), (5, None), (10, 16), (1, 1), (0, 0)],
    [(5, None), (10, 16), (1, 1)],
    [(5, 999999), (10, 16), (1, 1), (0, 0)],
])
def test_incomplete_or_conflicting_dynamic_tables_do_not_produce_dependency_evidence(tags):
    with pytest.raises(ValueError):
        elf_requirements(shared_object(tags))


def test_duplicate_target_inventory_keys_cannot_override_observed_libraries(cached):
    root, filename, checksum = cached
    path = root / "target.json"
    path.write_text('{"image_id":"sha256:' + "a" * 64 + '","library_families":{"libsample.so":[],"libsample.so":["libsample.so.5"]}}')
    with pytest.raises(ValueError, match="Duplicate"):
        main(["--root", str(root), "inspect-wheel", filename, "--sha256", checksum, "--member", "sample/engine.so", "--inventory", str(path)])
    assert not (root / BASE / "inspections").exists()


def test_native_export_recomputes_manifest_before_purging_source(tmp_path, monkeypatch):
    from pilot_core.storage import StorageLayout
    from pilot_infra.native_build import NativeBuild

    service = NativeBuild.__new__(NativeBuild)
    service.layout = StorageLayout(tmp_path)
    tid = "c" * 32
    plan = {"task_id": tid}
    dest = service.directory(tid) / "artifacts"
    dest.mkdir(parents=True)
    data = shared_object()
    rows = [{"name": n, "size_bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(), "needed": ["libsample.so.5"]}
            for n in ("engine.cpython-310-x86_64-linux-gnu.so", "libasio.so")]
    for row in rows:
        (dest / row["name"]).write_bytes(data)
    monkeypatch.setattr(service, "recover", lambda plan: {"status": "completed", "artifacts": rows})
    calls = []
    monkeypatch.setattr(service, "_call", lambda plan, action, **kwargs: calls.append(action) or {})
    assert len(service.export(plan, remove_remote=True)["verified"]) == 2 and calls == ["purge"]
    calls.clear()
    rows[0]["needed"] = ["libsample.so.4"]
    with pytest.raises(ValueError, match="dependencies differ"):
        service.export(plan, remove_remote=True)
    rows[0]["name"] = rows[1]["name"]
    with pytest.raises(ValueError, match="two distinct"):
        service.export(plan, remove_remote=True)
    assert not calls
