import io
import json
import os
import stat
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from pilot_infra import fleet_worker as worker
from pilot_infra.asset_service import AssetService
from pilot_infra.container_runtime import runtime_digest
from pilot_infra.docker_inventory import image_storage
from pilot_infra.fleet_contracts import ExecutorInspect, require_shared_backend
from tests.test_fleet_assets import Transport, model_request, recipe
from tests.test_fleet_worker import image_fixture
from tests.test_resource_authority import fixture


def test_pinned_store_identity_and_every_docker_command_use_explicit_socket(tmp_path, monkeypatch):
    root = tmp_path / "pilot-store"
    data, endpoint = root / "data", root / "engine.sock"
    data.mkdir(parents=True)
    endpoint.touch()
    namespace, daemon = "b" * 64, "dedicated-image-daemon"
    setting = {"root": str(root), "daemon_id": daemon}
    current = {"ID": daemon, "Driver": "overlay2", "DockerRootDir": str(data), "Labels": ["pilot.image-store=" + namespace],
               "DriverStatus": [["Backing Filesystem", "xfs"]]}
    commands, original_stat, original_lstat, original_open = [], Path.stat, Path.lstat, Path.open
    mount = "123 1 8:2 / " + str(tmp_path).replace(" ", "\\040") + " rw - xfs /dev/fixture rw\n"

    def identity_stat(path, *args, **kwargs):
        value = original_stat(path, *args, **kwargs)
        if path in {data, root}:
            fields = list(value)
            fields[2] = value.st_dev + 10
            return os.stat_result(fields)
        return value

    def lstat(path):
        value = original_lstat(path)
        if path == endpoint:
            fields = list(value)
            fields[0] = stat.S_IFSOCK | 0o600
            return os.stat_result(fields)
        return value

    def run(cmd, **kwargs):
        commands.append(cmd)
        assert "--host" in cmd and "DOCKER_CONTEXT" not in kwargs["env"] and "DOCKER_HOST" not in kwargs["env"]
        return SimpleNamespace(returncode=0, stdout=json.dumps(current), stderr="")

    monkeypatch.setattr(Path, "stat", identity_stat)
    monkeypatch.setattr(Path, "lstat", lstat)
    monkeypatch.setattr(Path, "open", lambda path, *a, **k: io.BytesIO(mount.encode()) if path == Path("/proc/self/mountinfo") else original_open(path, *a, **k))
    monkeypatch.setattr(Path, "exists", (lambda old: lambda path: False if path == Path("/var/run/docker.sock") else old(path))(Path.exists))
    monkeypatch.setattr(worker.subprocess, "run", run)
    monkeypatch.setenv("DOCKER_CONTEXT", "foreign-default")
    monkeypatch.setenv("DOCKER_HOST", "unix:///var/run/docker.sock")
    signature, _ = worker.image_store_info(setting, namespace, ["docker"], None)
    monkeypatch.setattr(worker, "_IMAGE_STORE", {**setting, "owner_namespace": namespace, "sha256": signature})
    worker.docker(["image", "inspect", "fixture"])
    assert commands[-1][-5:] == ["--host", "unix://" + str(root) + "/engine.sock", "image", "inspect", "fixture"]
    for key, bad in (("ID", "other"), ("Driver", "overlayfs"), ("Labels", []),
                     ("DriverStatus", [["driver-type", "io.containerd.snapshotter.v1"]]),
                     ("DockerRootDir", str(tmp_path / "shared"))):
        with monkeypatch.context() as context:
            context.setitem(current, key, bad)
            with pytest.raises(ValueError, match="Dedicated"):
                worker.docker(["image", "rm", "fixture"])
    assert not any("rm" in cmd for cmd in commands)
    mount += "125 123 8:2 /foreign " + str(data / "image") + " rw - xfs /dev/fixture rw\n"
    with pytest.raises(ValueError, match="nested mounts"):
        worker.docker(["image", "rm", "fixture"])


def test_cleanup_removes_only_new_unreferenced_digest_from_same_store(monkeypatch):
    signature, image_id, source = "a" * 64, "sha256:" + "b" * 64, "example/image@sha256:" + "c" * 64
    image = {"Id": image_id, "RepoDigests": [source], "RepoTags": []}
    images, containers, changes = {image_id: image, source: image}, [], []
    plan = {"pull_started": True, "pull_completed": True, "owned_image_plan": {
        "digest": image_id, "source": source, "store_sha256": signature}, "request": {"source": {"location": source}}}
    monkeypatch.setattr(worker, "_IMAGE_STORE", {"sha256": signature})
    monkeypatch.setattr(worker, "local_image", images.get)

    def docker(args):
        if args[0] == "ps":
            return SimpleNamespace(stdout="\n".join(containers))
        assert args == ["image", "rm", "--no-prune", image_id]
        changes.append(image_id)
        images.clear()

    monkeypatch.setattr(worker, "docker", docker)
    assert not worker.release_owned_images([{"result": {"owned": False}}])
    with pytest.raises(ValueError, match="settled"):
        worker.release_owned_images([{**plan, "pull_completed": False}])
    for case in ("container", "tag", "other digest"):
        containers[:] = ["running"] if case == "container" else []
        image.update(RepoTags=["foreign:latest"] if case == "tag" else [],
                     RepoDigests=[source, "external@sha256:" + "d"*64] if case == "other digest" else [source])
        with pytest.raises(ValueError, match="references"):
            worker.release_owned_images([plan])
    image.update(RepoDigests=[source])
    assert worker.release_owned_images([plan]) == [image_id] and changes == [image_id]
    assert worker.release_owned_images([plan]) == []


def test_worker_journals_exact_pulled_image_before_probe_and_rejects_existing_alias(tmp_path, monkeypatch):
    settings = {"root": str(tmp_path / "pilot-site"), "sha256": "a" * 64, "owner_namespace": "b" * 64}
    source = "example/image@sha256:" + "d"*64
    model = {**image_fixture(), "Id": "sha256:" + "c"*64, "RepoDigests": [source], "Size": 1024}
    installed = {}
    monkeypatch.setattr(worker, "_IMAGE_STORE", settings)
    monkeypatch.setattr(worker, "image_store_info", lambda *args, **kwargs: (settings["sha256"], {}))
    monkeypatch.setattr(worker, "local_image", installed.get)
    monkeypatch.setattr(worker.shutil, "disk_usage", lambda _: SimpleNamespace(free=4*1024**3))
    args = {"source":{"kind":"oci","location":source}, "max_bytes":4096,"allow_download":True,
            "image_store_sha256":settings["sha256"]}
    op = uuid.uuid4().hex
    journal = worker.journal(tmp_path, op)
    worker.atomic(journal, {"operation_id":op, "request":args})
    calls = []

    def command(cmd, **kwargs):
        calls.append(cmd)
        assert "--host" in cmd
        if "manifest" in cmd:
            result = {"layers":[{"size":1024}], "config":{"digest":model["Id"]}}
        elif "info" in cmd:
            return SimpleNamespace(returncode=0, stderr="", stdout=str(tmp_path))
        else:
            assert "run" in cmd
            result = {"modules":{"sglang":True}}
        return SimpleNamespace(returncode=0, stderr="", stdout=json.dumps(result))

    def pull(cmd, **kwargs):
        assert cmd[-2:] == ["pull",source] and "--host" in cmd
        assert json.loads(journal.read_text())["owned_image_plan"]["digest"] == model["Id"]
        installed.update({model["Id"]:model, source:model})
        return SimpleNamespace(poll=lambda:0, returncode=0)

    monkeypatch.setattr(worker.subprocess, "run", command)
    monkeypatch.setattr(worker.subprocess, "Popen", pull)
    installed[model["Id"]] = model
    with pytest.raises(ValueError, match="absent"):
        worker.image_asset(tmp_path, args, op)
    assert not json.loads(journal.read_text()).get("pull_started")
    installed.clear()
    prepared = worker.image_asset(tmp_path, args, op)
    assert prepared["owned"] and prepared["image_store_sha256"] == settings["sha256"]
    row = json.loads(journal.read_text())
    assert row["pull_completed"] and row["owned_image_plan"] == {"store_sha256":settings["sha256"],"digest":model["Id"],"source":source}
    assert any("run" in cmd and model["Id"] in cmd for cmd in calls)


def test_registered_storage_is_frozen_through_asset_preparation_and_runtime(tmp_path):
    signature = "c" * 64

    class PrivateTransport(Transport):
        def inspect_storage(self, server, request):
            assert request["image_store"]["daemon_id"] == "private-daemon-id"
            return {**super().inspect_storage(server, request), "image_store_sha256": signature}

        def bootstrap(self, server, executor):
            assert executor["image_store"]["sha256"] == signature
            return {**super().bootstrap(server, executor), "image_store_sha256": signature}

        def call(self, server, executor, action, payload):
            result = super().call(server, executor, action, payload)
            return {**result, "image_store_sha256": signature} if action == "probe" else result

    fixture(tmp_path)
    transport = PrivateTransport()
    service = AssetService(tmp_path, transport=transport)
    server = service.registry.catalog()[0]
    service.registry.connection_result(server["id"], server["revision"], {"ready": True})
    config = {"server_id": server["id"], "expected_revision": server["revision"], "enabled": True,
              "root": "/data/pilot-test-executor", "image_store": {"root": "/data/pilot-store", "daemon_id": "private-daemon-id"}}
    registered = service.configure_executor(config)
    with pytest.raises(ValueError, match="独立镜像仓"):
        require_shared_backend(registered)
    with pytest.raises(ValueError):
        ExecutorInspect.model_validate({**{k:v for k,v in config.items() if k!="enabled"},
                                        "image_store": {**config["image_store"], "root": config["root"]}})
    service.save_stack({"expected_revision":0, "recipe":recipe()})
    source = {"kind":"existing","location":"sha256:"+"d"*64}
    image_request = {**model_request(server["id"]), "kind":"image","asset_id":"private-image",
                     "source":source, "stack_id":recipe()["id"]}
    service.save(image_request)
    pending = service.prepare({"request_id":uuid.uuid4().hex, "asset_id":"private-image", "expected_revision":1})
    assert transport.calls[-1][1]["request"]["image_store_sha256"] == signature
    transport.jobs[pending["id"]] = {"status":"completed", "result":{"digest":source["location"],"image_store_sha256":signature,
                                    "environment":{"modules":{"sglang":True}}}}
    service.refresh(pending["id"])
    image = service.projected()[1][0]
    assert image["image_store_sha256"] == signature
    assert runtime_digest(image) != runtime_digest({k:v for k,v in image.items() if k!="image_store_sha256"})
    with pytest.raises(ValueError, match="storage"):
        worker.launch(tmp_path, {"task_id":"a"*32, "image":image}, uuid.uuid4().hex)
    assert image_storage({"image_store_sha256":signature})["isolation"]["content_store_verified"] is False
    assert image_storage({"image_store_sha256":signature}, expected_store=signature)["isolation"]["content_store_verified"] is True
