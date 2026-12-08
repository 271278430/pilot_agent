"""Freeze the per-node package source and budget, and exercise the site's offline cache."""

import copy
import hashlib
import io
import tarfile
import time
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from pilot_infra import fleet_worker as worker
from pilot_infra import pd_site_docker
from pilot_infra import pd_site_packages as packages
from pilot_infra.pd_site_protocol import AdmissionIssue


@pytest.fixture
def selected(tmp_path):
    src = tmp_path / "source"
    src.mkdir()
    (src / "fixture.py").write_bytes(b"fixture = 1\n")
    signature = worker.package_manifest(src)[0]
    image = "sha256:" + "c" * 64
    mat = {"entries": ["fixture.py"], "manifest_sha256": signature, "site_packages": "/usr/lib/site-packages",
           "container_id": "a" * 64, "image_id": image, "max_bytes": 1024}
    profile = {"recipe": {"runtime_packages": mat, "duration_seconds": 300, "node": {"limits": {"disk_gib": 1, "duration_seconds": 300}}},
               "executor_root": str(tmp_path / "exec"), "daemon_id": "fixture"}
    (tmp_path / "exec").mkdir()
    scope = {"image_digest": image, "executor_epoch": "f" * 32}
    return src, profile, scope


@pytest.mark.parametrize("case", ["valid", "bad_source", "bad_image", "foreign_image", "unknown_key",
                                  "bad_signature", "wrong_path", "over_disk", "wrong_role", "dup_entries"])
def test_frozen_package_spec(selected, case):
    _, profile, scope = selected
    material = profile["recipe"]["runtime_packages"]
    errors = {
        "bad_source": ("container_id", "tag"), "bad_image": ("image_id", "latest"),
        "foreign_image": ("image_id", "sha256:" + "9" * 64), "unknown_key": ("command", ["test"]),
        "bad_signature": ("manifest_sha256", "4" * 63), "wrong_path": ("site_packages", "/opt/../site-packages"),
        "wrong_role": ("include_wheel_records", 1), "dup_entries": ("entries", ["a", "a"]),
    }
    if case in errors:
        key, value = errors[case]
        material[key] = value
    if case == "valid":
        assert packages.validate_material(material, scope["image_digest"], 1)["allowed_entries"] == ["fixture.py"]
    else:
        with pytest.raises(ValueError):
            packages.validate_material(material, scope["image_digest"], 0.01 if case == "over_disk" else 1)


@pytest.mark.parametrize("case", ["valid", "stale", "wrong_node", "wrong_manifest", "old_asset", "foreign_proof"])
def test_host_only_freezes_material_from_the_verified_image_revision(selected, case):
    _, profile, scope = selected
    material = profile["recipe"]["runtime_packages"]
    env = {"runtime_packages_sha256": material["manifest_sha256"]}
    image = {"digest": scope["image_digest"], "environment": env, "fleet_asset_revision": 6}
    node = SimpleNamespace(server_id="node", image_asset="image", limits=SimpleNamespace(disk_gib=1))
    asset = {"asset_id": "image", "server_id": "node", "kind": "image", "status": "ready", "revision": 6,
             "prepared": {"digest": image["digest"], "environment": dict(env)}, "runtime_packages": material}
    if case == "valid":
        assert packages.reviewed_material(image, asset, node) == material
        return
    if case == "stale":
        asset["status"] = "registered"
    elif case == "wrong_node":
        asset["server_id"] = "elsewhere"
    elif case == "wrong_manifest":
        asset["prepared"]["environment"]["runtime_packages_sha256"] = "8" * 64
    elif case == "old_asset":
        asset["revision"] -= 1
    else:
        asset["prepared"]["digest"] = "sha256:" + "9" * 64
    with pytest.raises(ValueError):
        packages.reviewed_material(image, asset, node)


def test_preparation_reads_frozen_source_once_and_admission_only_rechecks_bytes(selected, monkeypatch):
    src, profile, scope = selected
    # Node root parsing and Linux flock are covered by the Docker site tests.
    monkeypatch.setattr(pd_site_docker, "_local_path", lambda _: src.parent / "exec")
    monkeypatch.setattr(pd_site_docker, "_node_lock", lambda *_: nullcontext())
    monkeypatch.setenv("DOCKER_HOST", "unix:///var/run/docker.sock")
    monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
    monkeypatch.delenv("PILOT_NODE_DOCKER_SUDO_PASSWORD", raising=False)
    monkeypatch.delenv("PILOT_NODE_DOCKER_USE_SUDO", raising=False)
    material = profile["recipe"]["runtime_packages"]
    used = []
    monkeypatch.setattr(worker, "inspect", lambda ident: {"Id": ident, "Image": scope["image_digest"], "Mounts": []})
    def copy_archive(ident, loc, out, cap, timeout):
        assert ident == material["container_id"] and loc.replace("\\", "/") == material["site_packages"] + "/fixture.py" and timeout <= 30
        used.append(ident)
        data = (src / "fixture.py").read_bytes()
        with tarfile.open(fileobj=out, mode="w:") as archive:
            info = tarfile.TarInfo("fixture.py")
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    monkeypatch.setattr(worker, "copy_package_archive", copy_archive)
    backend = SimpleNamespace(_admin_scope=lambda _: (copy.deepcopy(profile), scope), _daemon=lambda ident: ident == "fixture")
    with pytest.raises(AdmissionIssue) as issue:
        packages.verified_cache(profile, scope)
    assert issue.value.code == "runtime_packages" and not used
    with pytest.raises(ValueError, match="duration"):
        packages.prepare(backend, "task", int(time.time()) + 900)
    deadline = int(time.time()) + 20
    assert packages.prepare(backend, "task", deadline)["reused"] is False
    assert packages.prepare(backend, "task", deadline)["reused"] is True and len(used) == 1
    cache = packages.verified_cache(profile, scope)
    changed = cache / "fixture.py"
    changed.chmod(0o644)
    changed.write_bytes(hashlib.sha256(b"changed").digest())
    with pytest.raises(AdmissionIssue):
        packages.verified_cache(profile, scope)
    assert len(used) == 1
    assert packages.verified_cache({"recipe": {}}, scope) is None
