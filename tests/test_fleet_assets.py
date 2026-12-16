"""Registration never implies execution; node operations retain exact ownership."""

import copy
import json
import uuid
from types import SimpleNamespace

import pytest

from pilot_infra.asset_service import AssetService
from pilot_infra.fleet_contracts import AssetSave, ExecutorUpdate, StackRecipe
from pilot_infra.stack_catalog import select_stacks
from pilot_infra.store import InfraStore
from tests.test_resource_authority import fixture


def test_large_runtime_selection_checks_registered_worker_bounds():
    from pilot_infra.asset_service import check_package_limits
    from pilot_infra.fleet_contracts import MAX_PACKAGE_BYTES, MAX_PACKAGE_ENTRIES, PackageSelection

    data = {"container_id": "c"*64, "image_id": "sha256:"+"d"*64, "site_packages": "/env/site-packages",
            "entries": [f"package_{i}" for i in range(121)], "max_bytes": 270_000_012}
    selection = PackageSelection.model_validate(data).model_dump()
    old = {"fixed_runtime_packages": 1}
    with pytest.raises(ValueError, match="条目上限"):
        check_package_limits(old, selection)
    check_package_limits(old, {**selection, "entries": ["small"], "max_bytes": 1024})
    check_package_limits({**old, "runtime_package_limits": {"entries": MAX_PACKAGE_ENTRIES, "bytes": MAX_PACKAGE_BYTES}}, selection)
    with pytest.raises(ValueError):
        PackageSelection.model_validate({**data, "max_bytes": MAX_PACKAGE_BYTES + 1})
    with pytest.raises(ValueError):
        PackageSelection.model_validate({**data, "entries": [f"package_{i}" for i in range(MAX_PACKAGE_ENTRIES+1)]})


def test_expanded_package_allowlist_and_limits_require_matching_node_capabilities():
    from pilot_infra.asset_service import check_package_limits
    from pilot_infra.fleet_contracts import PackageSelection
    from pilot_infra.fleet_worker import package_preview_seconds

    legacy = {"fixed_runtime_packages": 1, "runtime_package_limits": {"bytes": 512 * 1024**2, "entries": 256}}
    current = {"fixed_runtime_packages": 1, "runtime_package_limits": {"bytes": 2 * 1024**3,
               "files": 48_000, "file_bytes": 192 * 1024**2, "entries": 1024}}
    data = {"container_id": "a"*64, "image_id": "sha256:"+"b"*64, "site_packages": "/venv/site-packages",
            "entries": ["reviewed_module"], "max_bytes": 1_400_000_000, "max_files": 32_001, "max_file_bytes": 150_000_000}
    selection = PackageSelection.model_validate(data).model_dump()
    check_package_limits(current, selection)
    assert package_preview_seconds(selection) == 600
    with pytest.raises(ValueError):
        check_package_limits(legacy, selection)
    small = {**selection, "max_bytes":1024, "max_files":5, "max_file_bytes":10}
    with pytest.raises(ValueError, match="限额"):
        check_package_limits(legacy, small)
    check_package_limits(current, small)
    for change in ({"entries":["*"]}, {"max_file_bytes": 193*1024**2}, {"max_files":48_001}):
        with pytest.raises(ValueError):
            PackageSelection.model_validate({**data, **change})


def recipe():
    return dict(
        id="sglang-musa",
        label="SGLang MUSA test recipe",
        vendor="Owner declared fixture",
        platform="musa",
        architecture="x86_64",
        engine="sglang",
        model_types=["qwen3"],
        capabilities=["chat", "completions"],
        evidence_url="https://github.com/MooreThreads/sglang",
        evidence_note="Pinned fixture support conditions, not an actual GPU result",
        minimum_driver="3.3.8",
        attention_backends=["torch_native"],
        device_templates=["/dev/mtgpu.{index}"],
        shared_devices=[],
        verified=False,
    )


def model_request(server):
    return dict(
        request_id=uuid.uuid4().hex,
        expected_revision=0,
        asset_id="qwen3-node",
        server_id=server,
        label="Qwen3 test node model",
        kind="model",
        source={"kind": "huggingface", "location": "Qwen/Qwen3-0.6B", "revision": "a" * 40},
        max_bytes=1024**3,
    )


class Transport:
    def __init__(self):
        self.observation = {
            "identity": {"machine_fingerprint": "f" * 64, "architecture": "x86_64"},
            "accelerator_platform": "musa",
            "gpus": [{"driver": "3.3.8"}],
        }
        self.transport = SimpleNamespace(observe=lambda _: self.observation)
        self.calls = []
        self.jobs = {}
        self.lost = False

    def bootstrap(self, server, executor):
        return {
            "machine_identity": "f" * 64,
            "boot_id": "boot",
            "docker": "fixture",
            "worker_sha256": "c" * 64,
        }

    def inspect_storage(self, server, request):
        return {"ready": True, "supported": True, "reasons": [],
                "paths": {k: {"path": request[k], "device": 42, "data_disk": True, "ready": True}
                          for k in ("root", "asset_root")}, "suggested": {}}

    def call(self, server, executor, action, payload):
        self.calls.append((action, payload))
        if action == "probe":
            return {"boot_id": "boot", "local_asset_reuse": 1, "fixed_runtime_packages": 1,
                    "musa_pd_device_probe": 1, "sglang_model_import_probe": 1, "sglang_ngram": 1}
        if action == "submit":
            self.jobs[payload["operation_id"]] = {
                "status": "running",
                "pid": 123,
                "boot_id": "boot",
            }
            if self.lost:
                raise TimeoutError("Response lost after durable submission")
            return self.jobs[payload["operation_id"]]
        return self.jobs[payload["operation_id"]]


def fleet(tmp_path):
    fixture(tmp_path)
    transport = Transport()
    service = AssetService(tmp_path, transport=transport)
    server = service.registry.catalog()[0]
    service.registry.connection_result(server["id"], server["revision"], {"ready": True})
    service.configure_executor(
        dict(
            server_id=server["id"],
            expected_revision=server["revision"],
            enabled=True,
            root="/data/pilot-test-executor",
        )
    )
    return service, transport, server


def test_catalog_matches_content_and_retains_local_acquisition_on_each_node(tmp_path, monkeypatch):
    service, _, _ = fleet(tmp_path)
    shared = {"kind": "existing", "location": "/data/model"}
    records = [dict(asset_id=node, server_id=node, kind="model", label="model", source=shared,
                    status="registered") for node in ("a", "b")]
    original_rows = service.rows
    monkeypatch.setattr(service, "rows", lambda table: records if table == "fleet_assets" else original_rows(table))
    assert len(service.catalog()["logical_assets"]) == 2
    for record in records:
        record["source"] = {"kind": "huggingface", "location": "org/model", "revision": "c" * 40}
    records[0].update(status="ready", prepared={"manifest":{"digest":"1"*64}, "downloaded_bytes":16,
                                                "acquisition":"downloaded", "owned":True})
    group, = service.catalog()["logical_assets"]
    assert group["identity_consistent"] is None and group["locations"][0]["downloaded_bytes"] == 16
    records[1].update(status="ready", prepared={"manifest":{"digest":"2"*64}, "downloaded_bytes":0,
                                                "acquisition":"reused", "owned":True})
    assert service.catalog()["logical_assets"][0]["identity_consistent"] is False
    records[1]["prepared"]["manifest"]["digest"] = "1"*64
    assert service.catalog()["logical_assets"][0]["identity_consistent"] is True


def test_contracts_require_fixed_sources_and_device_scope():
    from pilot_infra.fleet_worker import validate_image_python_path

    value = model_request("node")
    value["source"]["revision"] = "main"
    with pytest.raises(ValueError, match="40位"):
        AssetSave.model_validate(value)
    for directory in [
        "/",
        "/etc/pilot-executor",
        "/data/../pilot-executor",
        "relative/pilot-executor",
    ]:
        with pytest.raises(ValueError):
            ExecutorUpdate.model_validate(
                dict(server_id="node", expected_revision=1, root=directory)
            )
    value = recipe()
    value["shared_devices"] = ["/dev/mem"]
    with pytest.raises(ValueError, match="device"):
        StackRecipe.model_validate(value)
    value = recipe()
    value["verified"] = True
    with pytest.raises(ValueError, match="回执"):
        StackRecipe.model_validate(value)
    for path in ("relative/path", "/opt/../model", "/tmp/code", "/model/code", "/proc/code", "/opt/a:b",
                 "/opt/a:", ":/opt/a", "/opt/a::/opt/b", "/opt/a:/tmp/code", "/opt/a:/opt/a",
                 "/a:/b:/c:/d:/e"):
        with pytest.raises(ValueError):
            StackRecipe.model_validate({**recipe(), "python_path": path})
        with pytest.raises(ValueError):
            validate_image_python_path(path)
    assert StackRecipe.model_validate({**recipe(), "python_path": "/opt/engine/python"}).python_path == "/opt/engine/python"
    assert validate_image_python_path("/opt/engine/python") == "/opt/engine/python"
    paths = "/opt/pilot-deps:/opt/engine/python"
    assert StackRecipe.model_validate({**recipe(), "python_path": paths}).python_path == paths
    assert validate_image_python_path(paths) == paths
    with pytest.raises(ValueError, match="PD完整导入核验"):
        StackRecipe.model_validate({**recipe(), "image_probe_profile": "sglang_pd"})
    with pytest.raises(ValueError, match="PD完整导入核验"):
        StackRecipe.model_validate({**recipe(), "engine": "vllm", "capabilities": ["pd"],
                                    "image_probe_profile": "sglang_pd"})


def test_agent_asset_views_omit_node_connections_paths_and_foreign_operations(tmp_path):
    from pilot_infra.service import InfraService

    service, _, server = fleet(tmp_path)
    request = model_request(server["id"])
    request["source"] = {"kind": "existing", "location": "/private-server/secret-model"}
    asset = service.save(request)
    with service.registry.db() as db:
        executor = json.loads(db.execute("SELECT data FROM fleet_executors WHERE server_id=?", (server["id"],)).fetchone()[0])
        executor["server_snapshot"]["connection"] = {"host": "private-host.invalid", "username": "private-user"}
        db.execute("UPDATE fleet_executors SET data=? WHERE server_id=?", (json.dumps(executor), server["id"]))
        operation = {"id": "a" * 32, "asset_id": asset["asset_id"], "server_id": server["id"],
                     "status": "completed", "revision": 1, "root_session": "root-a",
                     "executor_snapshot": executor, "node": {"error": "private-error-path",
                     "progress": {"file": "/private-server/secret-file", "received_bytes": 18, "downloaded_bytes": 12, "expected_bytes": 20},
                     "result": {"path": "/private-server/secret-model", "manifest": {
                         "digest": "f" * 64, "bytes": 100, "files": [{"path": "secret-name"}],
                         "config": {"model_type": "qwen3", "private": "private-config"}}}}}
        db.execute("INSERT INTO fleet_operations VALUES(?,?,?,?)",
                   (operation["id"], "request-private", asset["asset_id"], json.dumps(operation)))
        other = {**operation, "id": "b" * 32, "root_session": "root-b"}
        db.execute("INSERT INTO fleet_operations VALUES(?,?,?,?)",
                   (other["id"], "request-other", asset["asset_id"], json.dumps(other)))
    infra = InfraService(tmp_path)
    owner = service.catalog()
    assert owner["executors"][0]["server_snapshot"]["connection"]["host"] == "private-host.invalid"
    catalog = infra.call_tool("asset_catalog", "root-a", "infra-lead", {})
    status = infra.call_tool("asset_status", "root-a", "infra-lead", {"operation_id": operation["id"]})
    encoded = json.dumps({"catalog": catalog, "status": status})
    assert all(secret not in encoded for secret in ("private-host.invalid", "private-user", "/private-server/",
                                                     "private-error-path", "private-config", "secret-name"))
    assert catalog["assets"][0]["source"] == {"kind": "existing"}
    assert [row["id"] for row in catalog["operations"]] == [operation["id"]]
    assert status["node"]["progress"] == {"received_bytes": 18, "downloaded_bytes": 12, "expected_bytes": 20}
    assert catalog["operations"][0]["node"]["progress"] == status["node"]["progress"]
    for invalid in (True, -1, 2**53, 1.5, "12"):
        progress = {"received_bytes": invalid, "downloaded_bytes": 0, "expected_bytes": 20}
        assert AssetService.agent_operation({"node": {"progress": progress}})["node"]["progress"] == {"downloaded_bytes": 0, "expected_bytes": 20}
    assert status["node"]["result"]["manifest"]["model_type"] == "qwen3"
    with pytest.raises(ValueError, match="不属于当前根会话"):
        infra.call_tool("asset_status", "root-b", "infra-lead", {"operation_id": operation["id"]})


def test_owner_registration_is_idle_data_and_prepare_is_idempotent(tmp_path):
    service, transport, server = fleet(tmp_path)
    request = model_request(server["id"])
    asset = service.save(request)
    assert asset["status"] == "registered" and not transport.calls
    with pytest.raises(ValueError, match="版本冲突"):
        service.save(request)
    args = dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex)
    first = service.prepare(args)
    second = service.prepare(args)
    assert first["id"] == second["id"]
    assert len([c for c in transport.calls if c[0] == "submit"]) == 1
    transport.jobs[first["id"]] = {
        "status": "completed",
        "result": {
            "path": "/data/pilot-test-executor/assets/model",
            "owned": True,
            "manifest": {
                "digest": "d" * 64,
                "config": {"model_type": "qwen3"},
                "files": [{"path": "model.safetensors", "bytes": 100, "sha256": "e" * 64}],
            },
        },
    }
    service.refresh(first["id"])
    assert service.asset(asset["asset_id"])["status"] == "ready"
    models, images = service.projected()
    assert models[0]["server_id"] == server["id"] and not images


def test_only_assets_referenced_by_unsettled_rehearsal_are_protected(tmp_path):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.service import InfraService

    service, _, server = fleet(tmp_path)
    trials = DistributedService(InfraService(tmp_path))
    model = model_request(server["id"])
    stack = recipe()
    service.save_stack({"expected_revision":0, "recipe":stack})
    image = {"asset_id":"reviewed-image", "kind":"image", "label":"Image", "server_id":server["id"],
             "stack_id":stack["id"], "source":{"kind":"existing","location":"sha256:"+"a"*64}}
    members = [model,image,{**model, "asset_id":"unrelated"}]
    for asset in members:
        service.save({**asset,"expected_revision":0,"request_id":uuid.uuid4().hex})
    draft = {"id":"d"*32, "status":"draft", "restored":True,
             "plan":{"nodes":[{"model_asset":model["asset_id"], "image_asset":image["asset_id"]}]}}
    run = "f"*32
    with trials.store.db() as db:
        db.execute("INSERT INTO pd_tasks VALUES(?,?,?)", (draft["id"], "rehearsal", json.dumps(draft)))
        db.execute("INSERT INTO pd_rehearsal_runs VALUES(?,?,?)",
                   (run,draft["id"],json.dumps({"container_cleanup_confirmed":False})))
        db.execute("INSERT INTO locks VALUES(?,?)",(server["id"]+":gpu:0","pd-rehearsal-"+run))
    def update(asset):
        return service.save({**asset,"expected_revision":1,"request_id":uuid.uuid4().hex})
    assert update(members[-1])["revision"] == 2
    for asset in members[:2]:
        with pytest.raises(ValueError,match="未清理的跨机任务"):
            update(asset)
    with pytest.raises(ValueError,match="未清理的跨机任务"):
        service.save_stack({"expected_revision":1, "recipe":stack})
    with trials.store.db() as db:
        db.execute("DELETE FROM locks WHERE task_id=?", ("pd-rehearsal-"+run,))
    with pytest.raises(ValueError,match="未清理的跨机任务"):
        update(model)
    with trials.store.db() as db:
        db.execute("UPDATE pd_rehearsal_runs SET receipt=? WHERE id=?",(json.dumps({"container_cleanup_confirmed":True}),run))
    assert all(update(asset)["revision"] == 2 for asset in members[:2])
    service.save_stack({"expected_revision":1,"recipe":stack})
    assert next(row for row in service.rows("fleet_stacks") if row["recipe"]["id"] == stack["id"])["revision"] == 2


@pytest.mark.parametrize("operations,acquisition,allowed", [
    (["assets"], "prefer_local", False), (["assets","downloads"], "local_only", False),
    (["assets","downloads"], "prefer_local", True)])
def test_one_time_review_and_worker_agree_on_download_authority(tmp_path, operations, acquisition, allowed):
    service, transport, server = fleet(tmp_path)
    # Keep the exact inspected executor generation while varying the test policy.
    with service.registry.db() as db:
        row = json.loads(db.execute("SELECT data FROM servers WHERE id=?", (server["id"],)).fetchone()[0])
        row["policy"]["operations"] = operations
        db.execute("UPDATE servers SET data=? WHERE id=?", (json.dumps(row),server["id"]))
    asset = service.save(model_request(server["id"]))
    review = service.request_prepare({"request_id":uuid.uuid4().hex,"asset_id":asset["asset_id"],
                                      "expected_revision":asset["revision"],"acquisition":acquisition}, "root")
    assert review["scope"]["allow_download"] is allowed
    service.decide_prepare({"review_id":review["id"], "expected_digest":review["digest"],
                            "decision":"allowed-once"}, "root")
    submit = next(p for name, p in transport.calls if name=="submit")
    assert submit["request"]["allow_download"] is allowed


def test_registration_with_disabled_executor_cannot_prepare(tmp_path):
    service, transport, server = fleet(tmp_path)
    executor = service.executor(server["id"])
    service.configure_executor({"server_id":server["id"], "expected_revision":server["revision"],
                                "enabled":False, "root":executor["root"]})
    asset = service.save(model_request(server["id"]))
    assert asset["status"] == "registered" and not transport.calls
    with pytest.raises(ValueError, match="停用"):
        service.request_prepare({"request_id":uuid.uuid4().hex, "asset_id":asset["asset_id"],
                                 "expected_revision":asset["revision"]}, "root")


def test_discovered_directory_is_rechecked_before_owner_registration(tmp_path, monkeypatch):
    service, transport, server = fleet(tmp_path)
    candidate = "a" * 64
    inventory = {"images":[], "containers":[], "truncated":False, "model_paths_truncated":False,
                 "model_directories":[{"candidate_id":candidate, "label":"fixture","path":"/private/models/fixture"}]}
    monkeypatch.setattr(transport, "exchange", lambda *args, **kwargs: {"ok": True, "value": inventory}, raising=False)
    view = service.discover_assets({"server_id":server["id"]})
    storage = view["image_storage"]
    assert storage["scope"] == "node_docker_daemon" and storage["shared_images_preserved"] is True
    assert storage["isolation"] == {
        "status": "unverified", "daemon_identity_sha256": None, "docker_root_on_data_disk": None,
        "observed_external_containers": 0, "inventory_complete": True, "dedicated_endpoint_verified": False,
        "content_store_verified": False, "snapshot_store_verified": False,
    }
    assert view["model_candidates"] == [{"candidate_id":candidate,"label":"fixture"}]
    assert "/private/" not in json.dumps(view)
    request = {**model_request(server["id"]), "source":{"kind":"node_model","location":candidate}}
    proposal = service.propose("asset", request, "root")
    assert proposal["payload"]["source"]["location"] == "/private/models/fixture"
    inventory["model_directories"].clear()
    with pytest.raises(ValueError, match="重新盘点"):
        service.propose("asset", {**request, "request_id":uuid.uuid4().hex}, "root")


@pytest.mark.parametrize(("containers", "truncated", "status", "count", "complete"), [
    ([], False, "unverified", 0, True),
    ([{"owned": True}], False, "unverified", 0, True),
    ([{"owned": False, "name": "private-service"}], True, "external_containers_observed", 1, False),
    ([{"owned": True}, {"name": "unknown-owner"}], False, "unverified", None, False),
])
def test_docker_inventory_reports_observations_without_attesting_exclusive_storage(
    tmp_path, monkeypatch, containers, truncated, status, count, complete,
):
    service, transport, server = fleet(tmp_path)
    inventory = {
        "images": [], "containers": containers, "truncated": truncated,
        "model_directories": [], "model_paths_truncated": False,
        "daemon": {"identity_sha256": "a" * 64, "root": "/private/docker", "data_disk": True},
        "image_storage": {"isolation": {"status": "dedicated", "content_store_verified": True}},
    }
    monkeypatch.setattr(transport, "exchange", lambda *args, **kwargs: {"ok": True, "value": inventory}, raising=False)
    owner = service.docker_inventory({"server_id": server["id"]})
    agent = service.discover_assets({"server_id": server["id"]})
    assert owner["image_storage"] == agent["image_storage"]
    assert agent["image_storage"]["isolation"] == {
        "status": status, "daemon_identity_sha256": "a" * 64, "docker_root_on_data_disk": True,
        "observed_external_containers": count, "inventory_complete": complete,
        "dedicated_endpoint_verified": False, "content_store_verified": False, "snapshot_store_verified": False,
    }
    assert "private" not in json.dumps(agent)


@pytest.mark.parametrize("python_path", ["/opt/engine/python", "/opt/pilot-deps:/opt/engine/python"])
def test_image_module_path_is_frozen_into_probe_and_invalidates_changed_stack(tmp_path, python_path):
    service, transport, server = fleet(tmp_path)
    configured = {**recipe(), "python_path": python_path}
    service.save_stack({"expected_revision": 0, "recipe": configured})
    image = service.save({"request_id": uuid.uuid4().hex, "asset_id": "image-node", "server_id": server["id"],
                          "label": "Image", "kind": "image", "stack_id": configured["id"],
                          "source": {"kind": "existing", "location": "sha256:" + "a" * 64}})
    op = service.prepare({"asset_id": image["asset_id"], "expected_revision": 1, "request_id": uuid.uuid4().hex})
    submitted = next(payload for action, payload in transport.calls if action == "submit")
    assert submitted["request"]["probe_python_path"] == configured["python_path"]
    fingerprint = {"schema_version": 1, "image_digest": "sha256:" + "a" * 64, "runtime_sha256": "b" * 64}
    transport.jobs[op["id"]] = {"status": "completed", "result": {
        "digest": "sha256:" + "a" * 64,
        "environment": {"modules": {"sglang": True}, "packages": {}, "python_path": configured["python_path"]},
        "runtime_fingerprint": fingerprint,
    }}
    service.refresh(op["id"])
    projected = service.projected()[1][0]
    assert projected["stack_recipe"]["python_path"] == configured["python_path"]
    assert projected["runtime_fingerprint"] == fingerprint
    service.save_stack({"expected_revision": 1, "recipe": {**configured, "python_path": "/opt/other/python"}})
    assert service.projected()[1] == []


@pytest.mark.parametrize("case", ["busy", "unknown", "reserved", "outside", "lost_reply", "completed", "failed"])
def test_single_gpu_image_probe_uses_one_time_scope_and_shared_lease(tmp_path, case):
    from pilot_infra.fleet_contracts import AssetAction
    service, transport, server = fleet(tmp_path)
    gpu = server["policy"]["approvable_gpu_ids"][0]
    recipe_pd = {**recipe(), "capabilities": ["pd"], "image_probe_profile": "sglang_pd"}
    service.save_stack({"expected_revision": 0, "recipe": recipe_pd})
    image = service.save({"request_id": uuid.uuid4().hex, "asset_id": "pd-probe", "server_id": server["id"],
                          "label": "PD image", "kind": "image", "stack_id": recipe_pd["id"],
                          "source": {"kind": "oci", "location": "org/image@sha256:" + "a" * 64}})
    args = {"asset_id": image["asset_id"], "expected_revision": 1, "request_id": uuid.uuid4().hex,
            "probe_gpu_id": gpu}
    with pytest.raises(ValueError):
        AssetAction.model_validate({**args, "probe_gpu_id": False})
    if case == "outside":
        with pytest.raises(ValueError, match="可审批"):
            service.request_prepare({**args, "probe_gpu_id": 127}, "root")
        return
    transport.observation.update(scope="whole-machine", gpus=[{"index": gpu, "uuid": "GPU-test", "driver": "2.7.1"}],
                                 gpu_processes_known=case != "unknown",
                                 gpu_processes=[{"gpu_uuid": "GPU-test"}] if case == "busy" else [])
    store = InfraStore(tmp_path)
    other = {"id": "other", "plan": {"machine_id": server["id"], "gpu_ids": [gpu]}}
    if case == "reserved":
        store.acquire(other)
    review = service.request_prepare(args, "root")
    limits = review["scope"]["image_probe_limits"]
    assert limits["exclusive_gpu_id"] == gpu and limits["gpu_count"] == 1 and not review["scope"]["allow_download"]
    decision = {"review_id": review["id"], "expected_digest": review["digest"], "decision": "allowed-once"}
    if case in {"unknown", "busy", "reserved"}:
        with pytest.raises(ValueError, match="占用|预留"):
            service.decide_prepare(decision, "root")
        assert not any(action == "submit" for action, _ in transport.calls)
        return
    if case == "lost_reply":
        transport.lost = True
        with pytest.raises(ValueError, match="响应丢失"):
            service.decide_prepare(decision, "root")
        op = service.asset(image["asset_id"])["operation_id"]
    else:
        op = service.decide_prepare(decision, "root")["operation"]["id"]
    submitted = next(payload["request"] for action, payload in transport.calls if action == "submit")
    assert submitted["probe_gpu"]["id"] == gpu and not submitted["allow_download"]
    assert service.operation(op)["probe_driver"] == "2.7.1"
    with pytest.raises(ValueError, match="owned"):
        store.acquire(other)
    transport.jobs[op] = {"status": "unknown"}
    assert service.refresh(op)["status"] == "unknown"
    with pytest.raises(ValueError, match="owned"):
        store.acquire(other)
    terminal = "completed" if case == "completed" else "failed"
    transport.jobs[op] = {"status": terminal, "result": {}}
    assert service.refresh(op)["status"] == terminal
    store.acquire(other)
    service.refresh(op)
    with store.db() as db:
        assert db.execute("SELECT task_id FROM locks").fetchone()[0] == "other"


@pytest.mark.parametrize("case", ["valid", "stale", "other_node", "not_ready", "in_flight", "invalid_class",
                                  "invalid_digest", "incompatible_type", "worker_outdated"])
def test_asset_review_binds_model_import_to_a_current_local_manifest(tmp_path, case, monkeypatch):
    service, transport, server = fleet(tmp_path)
    configured = {**recipe(), "capabilities": ["pd"], "image_probe_profile": "sglang_pd"}
    service.save_stack({"expected_revision": 0, "recipe": configured})
    image = service.save({"request_id": uuid.uuid4().hex, "asset_id": "image", "server_id": server["id"],
                          "label": "Image", "kind": "image", "stack_id": configured["id"],
                          "source": {"kind": "existing", "location": "sha256:" + "a" * 64}})
    model = service.save(model_request(server["id"]))
    model["status"] = "registered" if case == "not_ready" else "ready"
    config = {"model_type": "other" if case == "incompatible_type" else "qwen3",
              "architectures": ["import sys" if case == "invalid_class" else "QwenForGeneration"]}
    model["prepared"] = {"path": "/private/weight-location", "manifest": {
        "digest": "broken" if case == "invalid_digest" else "c" * 64, "config": config}}
    if case == "other_node":
        model["server_id"] = "other"
    if case == "in_flight":
        model["operation_id"] = "other-operation"
    def update_model():
        with service.registry.db() as db:
            db.execute("UPDATE fleet_assets SET data=? WHERE id=?", (json.dumps(model), model["asset_id"]))
    update_model()
    args = {"asset_id": image["asset_id"], "expected_revision": 1, "request_id": uuid.uuid4().hex,
            "acquisition": "local_only", "probe_model_asset_id": model["asset_id"]}
    if case not in {"valid", "stale", "worker_outdated"}:
        with pytest.raises(ValueError, match="本节点已核验"):
            service.request_prepare(args, "root")
        assert not any(action == "submit" for action, _ in transport.calls)
        return
    review = service.request_prepare(args, "root")
    model_identity = {"manifest_digest": "c" * 64, "architectures": config["architectures"]}
    assert review["scope"]["probe_model"] == {**model_identity, "asset_id": model["asset_id"], "revision": model["revision"]}
    assert "/private/" not in json.dumps(review["scope"]["probe_model"])
    decision = {"review_id": review["id"], "expected_digest": review["digest"], "decision": "allowed-once"}
    if case == "stale":
        model["prepared"]["manifest"]["digest"] = "d" * 64
        update_model()
        with pytest.raises(ValueError, match="审批后变化|重新审阅"):
            service.decide_prepare(decision, "root")
    elif case == "worker_outdated":
        original = transport.call
        monkeypatch.setattr(transport, "call", lambda s, e, op, data: {"boot_id": "boot"} if op == "probe"
                            else original(s, e, op, data))
        with pytest.raises(ValueError, match="执行器需更新"):
            service.decide_prepare(decision, "root")
    else:
        service.decide_prepare(decision, "root")
        payload = next(payload["request"] for action, payload in transport.calls if action == "submit")
        assert payload["probe_model"] == model_identity and "/private/" not in json.dumps(payload)
        assert "probe_gpu" not in payload and payload["allow_download"] is False
        return
    assert not any(action == "submit" for action, _ in transport.calls)
    assert service.asset(image["asset_id"]).get("operation_id") is None


@pytest.mark.parametrize("profile", ["sglang_pd", "sglang_ngram"])
def test_extended_image_probe_is_reviewed_and_bound_to_the_stack(tmp_path, profile):
    service, transport, server = fleet(tmp_path)
    configured = {**recipe(), "capabilities": ["chat", "pd"], "image_probe_profile": profile}
    if profile == "sglang_ngram":
        with pytest.raises(ValueError, match="CUDA SGLang"):
            StackRecipe.model_validate(configured)
        configured.update(platform="cuda", device_templates=[], capabilities=["chat"])
    service.save_stack({"expected_revision": 0, "recipe": configured})
    image = service.save({"request_id": uuid.uuid4().hex, "asset_id": "pd-image", "server_id": server["id"],
                          "label": "PD image", "kind": "image", "stack_id": configured["id"],
                          "source": {"kind": "existing", "location": "sha256:" + "a" * 64}})
    args = {"asset_id": image["asset_id"], "expected_revision": 1, "request_id": uuid.uuid4().hex}
    review = service.request_prepare(args, "root-a")
    assert review["scope"]["image_probe_profile"] == profile
    assert review["scope"]["image_probe_limits"] == {"cpu_cores": 2, "memory_gib": 4, "duration_seconds": 150,
                                                    "gpu_count": 0, "network": "none"}
    result = service.decide_prepare({"review_id": review["id"], "expected_digest": review["digest"],
                                     "decision": "allowed-once"}, "root-a")
    submitted = next(payload for action, payload in transport.calls if action == "submit")
    assert submitted["request"]["probe_profile"] == profile
    op = result["operation"]["id"]
    check = "sglang_ngram" if profile == "sglang_ngram" else "sglang_rdma_map_import"
    environment = {"modules": {"sglang": True}, "packages": {}, "probe_profile": profile, "cli_checks": {check: True}}
    transport.jobs[op] = {"status": "completed", "result": {"digest": "sha256:" + "a" * 64,
                                                                "environment": environment}}
    service.refresh(op)
    assert service.projected()[1][0]["environment"]["cli_checks"][check] is True
    service.save_stack({"expected_revision": 1, "recipe": {**configured, "image_probe_profile": "standard"}})
    assert service.projected()[1] == []


@pytest.mark.parametrize("constraint", ["cpu", "memory", "duration", "containers"])
def test_extended_image_probe_cannot_exceed_node_policy(tmp_path, monkeypatch, constraint):
    service, transport, server = fleet(tmp_path)
    configured = {**recipe(), "capabilities": ["chat", "pd"], "image_probe_profile": "sglang_pd"}
    service.save_stack({"expected_revision": 0, "recipe": configured})
    image = service.save({"request_id": uuid.uuid4().hex, "asset_id": "pd-image", "server_id": server["id"],
                          "label": "PD image", "kind": "image", "stack_id": configured["id"],
                          "source": {"kind": "existing", "location": "sha256:" + "a" * 64}})
    changed = copy.deepcopy(service.registry.get(server["id"]))
    policy = changed["policy"]
    if constraint == "containers":
        policy["operations"] = ["assets"]
    else:
        policy[{"cpu": "max_cpu_cores", "memory": "max_memory_gib", "duration": "max_duration_seconds"}[constraint]] = 1
    monkeypatch.setattr(service.registry, "get", lambda _: changed)
    with pytest.raises(ValueError):
        service.prepare({"asset_id": image["asset_id"], "expected_revision": 1, "request_id": uuid.uuid4().hex})
    assert not any(action == "submit" for action, _ in transport.calls)
    assert service.asset(image["asset_id"])["status"] == "registered"


def test_image_approval_expires_if_module_path_changes(tmp_path):
    service, transport, server = fleet(tmp_path)
    configured = {**recipe(), "python_path": "/opt/engine/python"}
    service.save_stack({"expected_revision": 0, "recipe": configured})
    image = service.save({"request_id": uuid.uuid4().hex, "asset_id": "image-node", "server_id": server["id"],
                          "label": "Image", "kind": "image", "stack_id": configured["id"],
                          "source": {"kind": "existing", "location": "sha256:" + "a" * 64}})
    review = service.request_prepare({"asset_id": image["asset_id"], "expected_revision": 1,
                                      "request_id": uuid.uuid4().hex}, "root-a")
    service.save_stack({"expected_revision": 1, "recipe": {**configured, "python_path": "/opt/other/python"}})
    with pytest.raises(ValueError, match="审批失效"):
        service.decide_prepare({"review_id": review["id"], "expected_digest": review["digest"],
                                "decision": "allowed-once"}, "root-a")
    assert not transport.calls


def test_lost_response_is_unknown_and_cannot_create_a_second_download(tmp_path):
    service, transport, server = fleet(tmp_path)
    asset = service.save(model_request(server["id"]))
    transport.lost = True
    with pytest.raises(ValueError, match="响应丢失"):
        service.prepare(
            dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex)
        )
    current = service.asset(asset["asset_id"])
    assert (
        current["operation_id"]
        and service.operation(current["operation_id"])["status"] == "unknown"
    )
    with pytest.raises(ValueError, match="禁止重放"):
        service.prepare(
            dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex)
        )
    assert len([c for c in transport.calls if c[0] == "submit"]) == 1
    assert service.refresh(current["operation_id"])["status"] == "running"


@pytest.mark.parametrize(("observed", "lost_reply"), [
    ("submitted", True), ("running", True), ("completed", True), ("completed", False),
    ("failed", True), ("cancelled", True),
])
def test_asset_prepare_preserves_node_status_observed_before_submit_returns(tmp_path, monkeypatch, observed, lost_reply):
    from pilot_infra.service import InfraService

    service, transport, server = fleet(tmp_path)
    monkeypatch.setattr("pilot_infra.asset_service.FleetTransport", lambda _: transport)
    infra = InfraService(tmp_path)

    def owner(endpoint, args):
        return infra.dispatch(endpoint, "", "owner", args)

    asset = owner("asset-save", model_request(server["id"]))
    call = transport.call
    terminal = observed in {"completed", "failed", "cancelled"}

    def observed_before_reply(server, executor, action, payload):
        reply = call(server, executor, action, payload)
        if action == "submit":
            op = payload["operation_id"]
            transport.jobs[op] = {"status": observed, "progress": {"received_bytes": 10}}
            if observed == "completed":
                transport.jobs[op]["result"] = {"manifest": {"digest": "c" * 64}}
            assert owner("asset-refresh", {"operation_id": op})["status"] == observed
            if terminal:
                assert [r["id"] for r in owner("asset-monitor", {})] == [op]
                owner("asset-notified", {"operation_id": op})
            if lost_reply:
                raise TimeoutError("Submit reply lost after independent node observation")
        return reply

    monkeypatch.setattr(transport, "call", observed_before_reply)
    args = {"asset_id": asset["asset_id"], "expected_revision": 1, "request_id": uuid.uuid4().hex}
    submitted = owner("asset-prepare", args)
    assert submitted["status"] == observed and submitted["node"]["progress"] == {"received_bytes": 10}
    assert submitted["notified"] is terminal
    current = service.asset(asset["asset_id"])
    assert current["operation_id"] == (None if terminal else submitted["id"])
    asset_status = {"completed": "ready", "failed": "failed", "cancelled": "cancelled"}
    assert current["status"] == asset_status.get(observed, "preparing")
    if observed == "completed":
        assert submitted["node"]["result"] == current["prepared"] == {"manifest": {"digest": "c" * 64}}
    assert owner("asset-prepare", args) == submitted
    assert owner("asset-monitor", {}) == []
    assert sum(action == "submit" for action, _ in transport.calls) == 1


@pytest.mark.parametrize(("code", "header", "expected"), [(503, "Thu, 01 Jan 2026 00:00:00 GMT", 1767225600),
    (429, "invalid", None), (429, "999999999999", None), (429, None, None), (404, "15", None)])
def test_terminal_download_exposes_only_the_source_retry_time(tmp_path, code, header, expected):
    from urllib.error import HTTPError

    from pilot_infra.fleet_worker import model_source_retry

    service, transport, server = fleet(tmp_path)
    asset = service.save(model_request(server["id"]))
    op = service.prepare(dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex))
    exc = HTTPError("https://example.invalid/pinned", code, "source unavailable", {"Retry-After": header} if header else {}, None)
    retry = model_source_retry(exc, 1000)
    hint = {"http_status": code, **({"not_before_epoch": expected} if expected else {})} if code in {429, 503} else None
    assert retry == hint
    node = {"error_type": "HTTPError", "error": str(exc), "status": "failed"}
    if retry and header:
        node["source_retry"] = {**retry, "private_header": "private"}
    transport.jobs[op["id"]] = node
    saved = service.refresh(op["id"])
    assert saved["status"] == "failed" and saved["node"].get("source_retry") == hint
    assert service.agent_operation(saved)["node"].get("source_retry") == hint
    assert service.catalog()["operations"][0]["node"].get("source_retry") == hint
    assert "source_retry" not in service.agent_operation({**saved, "node": {**saved["node"], "error_type": "AssetIntegrityError"}})["node"]
    assert service.refresh(op["id"]) == saved and sum(c[0] == "submit" for c in transport.calls) == 1


def test_policy_revocation_still_permits_original_node_cancel(tmp_path):
    service, transport, server = fleet(tmp_path)
    asset = service.save(model_request(server["id"]))
    operation = service.prepare(
        dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex)
    )
    service.registry.policy(
        dict(
            server_id=server["id"],
            expected_revision=server["revision"],
            policy={**server["policy"], "mode": "observe"},
        )
    )
    with pytest.raises(ValueError, match="失效"):
        service.executor(server["id"])
    assert service.refresh(operation["id"], cancel=True)["status"] == "running"
    assert transport.calls[-1][0] == "cancel"


def test_stack_matching_separates_unsupported_unknown_and_declared(tmp_path):
    service, transport, server = fleet(tmp_path)
    service.save_stack(dict(expected_revision=0, recipe=recipe()))
    rows = service.rows("fleet_stacks")
    matched = select_stacks(rows, transport.observation, {"model_type": "qwen3"})[0]
    assert matched["matched"] and matched["verification"] == "declared_support"
    assert not select_stacks(
        rows,
        transport.observation,
        {"model_type": "qwen3", "quantization_config": {"quant_method": "awq"}},
    )[0]["matched"]
    assert not select_stacks(
        rows, {**transport.observation, "accelerator_platform": "cuda"}, {"model_type": "qwen3"}
    )[0]["matched"]
    assert select_stacks(rows, {"accelerator_platform": "musa"}, {})[0]["unknown"]


def test_asset_management_is_owner_only_and_not_an_agent_permission(tmp_path):
    infra = fixture(tmp_path)[0]
    for endpoint in ["asset-save", "asset-prepare", "asset-stack-save", "resource-executor", "asset-retire-registration"]:
        with pytest.raises(ValueError, match="Owner"):
            infra.dispatch(endpoint, "root", "infra-lead", {})
    before = infra.store.list()
    catalog = infra.dispatch("asset-catalog", "", "owner", {})
    assert catalog["assets"] == [] and infra.store.list() == before


def test_once_review_is_bound_to_root_asset_executor_and_revision(tmp_path):
    service, transport, server = fleet(tmp_path)
    asset = service.save(model_request(server["id"]))
    args = dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex)
    review = service.request_prepare(args, "root-a")
    decision = dict(
        review_id=review["id"], expected_digest=review["digest"], decision="allowed-once"
    )
    with pytest.raises(ValueError, match="根会话"):
        service.decide_prepare(decision, "root-b")
    with service.registry.db() as db:
        import json

        executor = service.executor(server["id"])
        executor["root"] = "/data/pilot-another-root"
        db.execute(
            "UPDATE fleet_executors SET data=? WHERE server_id=?",
            (json.dumps(executor), server["id"]),
        )
    with pytest.raises(ValueError, match="审批失效"):
        service.decide_prepare(decision, "root-a")
    assert not any(c[0] == "submit" for c in transport.calls)


def test_executor_change_during_probe_prevents_submission(tmp_path):
    service, transport, server = fleet(tmp_path)
    asset = service.save(model_request(server["id"]))
    original = transport.call

    def call(server, executor, action, payload):
        if action == "probe":
            import json

            with service.registry.db() as db:
                db.execute(
                    "UPDATE fleet_executors SET data=? WHERE server_id=?",
                    (json.dumps({**executor, "root": "/data/pilot-changed"}), server["id"]),
                )
        return original(server, executor, action, payload)

    transport.call = call
    with pytest.raises(ValueError, match="预检期间变化"):
        service.prepare(
            dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex)
        )
    assert not service.operation_rows()


def test_unsettled_operation_outside_catalog_page_blocks_executor(tmp_path):
    service, _, server = fleet(tmp_path)
    import json

    with service.registry.db() as db:
        for i in range(52):
            value = dict(
                id=str(i), server_id=server["id"], status="unknown" if i == 0 else "completed"
            )
            db.execute(
                "INSERT INTO fleet_operations VALUES(?,?,?,?)",
                (str(i), str(i), "fixture", json.dumps(value)),
            )
    assert not any(o["status"] == "unknown" for o in service.catalog()["operations"])
    with pytest.raises(ValueError, match="未结算"):
        service.configure_executor(
            dict(
                server_id=server["id"],
                expected_revision=server["revision"],
                enabled=True,
                root="/data/pilot-new-root",
            )
        )


def test_proposal_registration_is_atomic_and_repeatable(tmp_path):
    service, _, server = fleet(tmp_path)
    proposal = service.propose("asset", model_request(server["id"]), "root-a")
    decision = dict(
        proposal_id=proposal["id"], expected_digest=proposal["digest"], decision="register"
    )
    result = service.register_proposal(decision)
    assert (
        result["status"] == "registered"
        and service.asset(proposal["payload"]["asset_id"])["revision"] == 1
    )
    assert service.register_proposal(decision)["result"] == result["result"]
    assert len(service.rows("fleet_assets")) == 1


def register_test_experiment(service, kind, payload, decision="register_experiment"):
    proposal = service.propose(kind, payload, "pilot-experiment")
    identity = {"proposal_id": proposal["id"], "expected_digest": proposal["digest"]}
    saved = service.register_proposal({**identity, "decision": decision})
    assert saved == service.register_proposal({**identity, "decision": decision})
    return {**identity, "expected_revision": 1}


def test_owner_retires_experiment_registrations_once_without_replaying_or_erasing_history(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    service, _, server = fleet(tmp_path)
    model = model_request(server["id"])
    original = service.save({**model, "asset_id": "shared-model"})
    stack = register_test_experiment(service, "stack", {"recipe": recipe()})
    image = {**model, "asset_id": "test-image", "kind": "image", "source": {"kind": "existing", "location": "sha256:" + "1"*64},
             "stack_id": recipe()["id"], "request_id": uuid.uuid4().hex}
    image_request = register_test_experiment(service, "asset", image)
    registered = register_test_experiment(service, "asset", model)
    with pytest.raises(ValueError, match="镜像登记引用"):
        service.retire_registration(stack)
    operations = {"id": "run", "root_session": "pilot-experiment", "status": "completed", "node": {"result": {"saved": True}}}
    with service.registry.db() as db:
        db.execute("INSERT INTO fleet_operations VALUES(?,?,?,?)", ("run", "examined", model["asset_id"], json.dumps(operations)))
    with ThreadPoolExecutor(max_workers=2) as pool:
        one, two = list(pool.map(service.retire_registration, [registered, registered]))
    assert one == two == {"proposal_id": registered["proposal_id"], "kind": "asset", "registration_id": model["asset_id"],
                          "revision": 1, "retired": True}
    assert service.retire_registration(image_request)["retired"] and service.retire_registration(stack)["retired"]
    assert service.rows("fleet_assets") == [original] and service.rows("fleet_stacks") == []
    assert service.operation("run") == operations
    with pytest.raises(ValueError, match="已归档"):
        service.save(model)
    with pytest.raises(ValueError, match="已归档"):
        service.save_stack({"recipe": recipe()})


@pytest.mark.parametrize("case", ["original", "digest", "revision", "edited", "ready", "foreign", "running",
                                  "pending-review", "foreign-review", "task", "pd-draft", "pending-registration", "pending-resource"])
def test_retirement_fails_closed_when_registration_or_references_do_not_match(tmp_path, case):
    service, _, server = fleet(tmp_path)
    model = model_request(server["id"])
    request = register_test_experiment(service, "asset", model, "register" if case == "original" else "register_experiment")
    ident = model["asset_id"]
    with service.asset_transaction() as db:
        if case == "ready":
            db.execute("UPDATE fleet_assets SET data=json_set(data,'$.status','ready')")
        if case in {"foreign", "running"}:
            op = {"status": "running" if case == "running" else "completed",
                  "root_session": "external" if case == "foreign" else "pilot-experiment", "probe_model_asset_id": ident}
            db.execute("INSERT INTO fleet_operations VALUES('op','r','engine',?)", (json.dumps(op),))
        if case in {"pending-review", "foreign-review"}:
            review = {"decision": None if case == "pending-review" else "allowed-once", "expires_at": 9_000_000_000,
                      "scope": {"input": {"probe_model_asset_id": ident}}}
            db.execute("INSERT INTO fleet_reviews VALUES('review','r','external',?)", (json.dumps(review),))
        if case == "task":
            db.execute("INSERT INTO tasks VALUES('t','r',?,?,1,'date')",
                       (json.dumps({"image_asset": "image", "model_asset": ident}), json.dumps({"status": "draft"})))
        if case == "pd-draft":
            db.execute("CREATE TABLE IF NOT EXISTS pd_tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,data TEXT)")
            db.execute("INSERT INTO pd_tasks VALUES('t','r',?)", (json.dumps({"plan": {"nodes": [{"model_asset": ident}]}}),))
        if case == "pending-resource":
            db.execute("CREATE TABLE IF NOT EXISTS resource_proposals(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,root_session TEXT,data TEXT)")
            db.execute("INSERT INTO resource_proposals VALUES('p','r','pilot-experiment',?)",
                       (json.dumps({"status": "pending", "review_expires_at": 9_000_000_000, "plan": {"model_asset": ident}}),))
    if case == "digest":
        request["expected_digest"] = "b"*64
    if case == "revision":
        request["expected_revision"] = 2
    if case == "edited":
        service.save({**model, "expected_revision": 1, "label": "edited"})
    if case == "pending-registration":
        service.propose("asset", {**model, "expected_revision": 1, "request_id": uuid.uuid4().hex}, "external")
    with pytest.raises(ValueError):
        service.retire_registration(request)
    assert service.asset(ident)["asset_id"] == ident


def test_shared_stack_cannot_be_retired_after_foreign_image_changes_stack(tmp_path):
    service, _, server = fleet(tmp_path)
    stack = register_test_experiment(service, "stack", {"recipe": recipe()})
    model = model_request(server["id"])
    image = {**model, "kind": "image", "source": {"kind": "existing", "location": "sha256:" + "1"*64}, "stack_id": recipe()["id"]}
    service.save(image)
    service.save_stack({"recipe": {**recipe(), "id": "replacement"}})
    service.save({**image, "expected_revision": 1, "stack_id": "replacement"})
    with pytest.raises(ValueError, match="共享"):
        service.retire_registration(stack)


def test_completed_experiment_can_retire_after_its_service_and_lease_are_closed(tmp_path):
    service, _, server = fleet(tmp_path)
    model = model_request(server["id"])
    registration = register_test_experiment(service, "asset", model)
    plan = {"model_asset": model["asset_id"], "image_asset": "original-image"}
    state = {"status": "completed", "session_id": "pilot-experiment"}
    activated = {"status": "activated", "task_id": "own-task", "plan": plan}
    grant = {"revoked": False, "expires_at": 9_000_000_000}
    with service.asset_transaction() as db:
        db.execute("INSERT INTO tasks VALUES('own-task','t',?,?,1,'date')", (json.dumps(plan), json.dumps(state)))
        db.execute("INSERT INTO resource_proposals VALUES('p','r','pilot-experiment',?)", (json.dumps(activated),))
        db.execute("INSERT INTO resource_grants VALUES('g','p','own-task',?)", (json.dumps(grant),))
    with pytest.raises(ValueError, match="授权仍然有效"):
        service.retire_registration(registration)
    with service.asset_transaction() as db:
        db.execute("UPDATE resource_grants SET data=json_set(data,'$.revoked',json('true'))")
        db.execute("INSERT INTO operations VALUES('stop','own-task','stop','running','{}')")
    with pytest.raises(ValueError, match="未结算任务"):
        service.retire_registration(registration)
    with service.asset_transaction() as db:
        db.execute("UPDATE operations SET status='completed' WHERE id='stop'")
    assert service.retire_registration(registration)["retired"]
    with service.asset_transaction() as db:
        assert db.execute("SELECT count(*) FROM resource_grants").fetchone()[0] == 1
        assert json.loads(db.execute("SELECT state FROM tasks").fetchone()[0]) == state


def test_open_experiment_stays_visible_and_cannot_be_reclassified_or_replayed(tmp_path):
    service, _, server = fleet(tmp_path)
    model = model_request(server["id"])
    registration = register_test_experiment(service, "asset", model)
    decision = {"proposal_id": registration["proposal_id"], "expected_digest": registration["expected_digest"]}
    with pytest.raises(ValueError, match="归属不一致"):
        service.register_proposal({**decision, "decision": "register"})
    ordinary = service.propose("asset", {**model, "request_id": uuid.uuid4().hex, "expected_revision": 1}, "pilot-experiment")
    with pytest.raises(ValueError, match="首次创建"):
        service.register_proposal({"proposal_id": ordinary["id"], "expected_digest": ordinary["digest"], "decision": "register_experiment"})
    service.register_proposal({"proposal_id": ordinary["id"], "expected_digest": ordinary["digest"], "decision": "reject"})
    for number in range(51):
        service.propose("stack", {"recipe": {**recipe(), "id": f"stack-{number}"}}, "another-session")
    assert registration["proposal_id"] in {p["id"] for p in service.catalog()["proposals"]}
    assert service.retire_registration(registration)["retired"]
    with pytest.raises(ValueError):
        service.register_proposal({**decision, "decision": "register_experiment"})
    with pytest.raises(ValueError, match="已归档"):
        service.propose("asset", {**model, "request_id": uuid.uuid4().hex}, "another-session")


@pytest.mark.pilot_scenario("resource_selection", workflow="asset_lifecycle")
@pytest.mark.parametrize("image_scope", ["owner_experiment", "foreign_session", "shared_image"])
def test_owner_prepare_cleanup_retire_preserves_owner_authority_and_traces_model_probe(tmp_path, monkeypatch, image_scope):
    from pilot_infra.service import InfraService

    service, transport, server = fleet(tmp_path)
    monkeypatch.setattr("pilot_infra.asset_service.FleetTransport", lambda _: transport)
    infra = InfraService(tmp_path)

    def owner(endpoint, args):
        return infra.dispatch(endpoint, "", "owner", args)

    configured = {**recipe(), "capabilities": ["pd"], "image_probe_profile": "sglang_pd"}
    stack = register_test_experiment(service, "stack", {"recipe": configured})
    model = model_request(server["id"])
    model_request_id = register_test_experiment(service, "asset", model)
    image = {**model, "asset_id": "experiment-image", "kind": "image", "request_id": uuid.uuid4().hex,
             "stack_id": configured["id"], "source": {"kind": "existing", "location": "sha256:" + "1"*64}}
    image_registration = register_test_experiment(service, "asset", image, "register" if image_scope == "shared_image" else "register_experiment")
    prepare = {"asset_id": model["asset_id"], "request_id": uuid.uuid4().hex, "expected_revision": 1}
    original = owner("asset-prepare", prepare)
    assert original["root_session"] == "" and original["owner_registration_proposal"] == model_request_id["proposal_id"]
    assert original["id"] not in {op["id"] for op in service.agent_catalog("pilot-experiment")["operations"]}
    with pytest.raises(ValueError):
        owner("asset-prepare", {**prepare, "root_session": "pilot-experiment"})
    transport.jobs[original["id"]] = {"status": "completed", "result": {"manifest": {"digest": "c"*64, "config": {
        "model_type": "qwen3", "architectures": ["QwenForGeneration"]}}}}
    owner("asset-refresh", {"operation_id": original["id"]})
    args = {**prepare, "asset_id": image["asset_id"], "probe_model_asset_id": model["asset_id"],
            "request_id": uuid.uuid4().hex, "acquisition": "local_only"}
    if image_scope == "foreign_session":
        review = service.request_prepare(args, "foreign-root")
        probed = service.decide_prepare({"review_id": review["id"], "expected_digest": review["digest"],
                                         "decision": "allowed-once"}, "foreign-root")["operation"]
    else:
        probed = owner("asset-prepare", args)
    assert ("probe_model_registration_proposal" in probed) == (image_scope == "owner_experiment")
    transport.jobs[probed["id"]] = {"status": "completed", "result": {}}
    owner("asset-refresh", {"operation_id": probed["id"]})
    transport.call = lambda server, executor, action, args: {"export": {"operations": [], "services": []},
                                                             "cleanup_executor": {"restored": True}}[action]
    assert owner("asset-executor-cleanup", {"server_id": server["id"]})["restored"]
    if image_scope == "owner_experiment":
        for item in [image_registration, model_request_id, stack]:
            assert owner("asset-retire-registration", item)["retired"]
    else:
        with pytest.raises(ValueError):
            owner("asset-retire-registration", model_request_id)
    assert service.operation(original["id"])["node"]["result"]["manifest"]["digest"] == "c"*64


def test_unrelated_runtime_evidence_does_not_change_stack_eligibility():
    observation = Transport().observation
    base = recipe()
    a = {"recipe": {**base, "id": "a"}, "runtime_receipts": [{"model_type": "other"}]}
    b = {
        "recipe": {**base, "id": "b"},
        "runtime_receipts": [
            {
                "model_type": "qwen3",
                "quantization": "none",
                "platform": "musa",
                "architecture": "x86_64",
                "scope": "quality_and_identity",
                "evidence_sha256": "a" * 64,
            }
        ],
    }
    rows = select_stacks([a, b], observation, {"model_type": "qwen3"})
    assert rows[0]["id"] == "b" and rows[0]["verification"] == "historical_runtime"
    assert rows[1]["verification"] == "declared_support"


def test_cli_and_web_read_the_same_registry(tmp_path, capsys):
    import json

    from pilot_host.asset_cli import main

    service, _, server = fleet(tmp_path)
    request = model_request(server["id"])
    source = tmp_path / "registration.json"
    source.write_text(json.dumps(request), encoding="utf-8")
    main(["--root", str(tmp_path), "save", "--file", str(source)])
    assert json.loads(capsys.readouterr().out)["revision"] == 1
    main(["--root", str(tmp_path), "list"])
    data = json.loads(capsys.readouterr().out)
    assert data["assets"] == service.catalog()["assets"]
    assert not data["operations"]
    experiment = {**model_request(server["id"]), "asset_id": "temporary-model"}
    proposal = service.propose("asset", experiment, "fixture-root")
    identity = {"proposal_id": proposal["id"], "expected_digest": proposal["digest"]}
    source.write_text(json.dumps({**identity, "decision": "register_experiment"}), encoding="utf-8-sig")
    main(["--root", str(tmp_path), "register-proposal", "--file", str(source)])
    assert json.loads(capsys.readouterr().out)["experiment"] is True
    source.write_text(json.dumps({**identity, "expected_revision": 1}), encoding="utf-8")
    main(["--root", str(tmp_path), "retire-registration", "--file", str(source)])
    assert json.loads(capsys.readouterr().out)["registration_id"] == experiment["asset_id"]
    catalog = service.catalog()
    assert catalog["assets"] == data["assets"]
    assert next(p for p in catalog["proposals"] if p["id"] == proposal["id"])["status"] == "retired"


@pytest.mark.parametrize("decision", ["rejected", "cancelled", "unavailable"])
def test_asset_approval_rejection_has_no_node_side_effect(tmp_path, decision):
    service, transport, server = fleet(tmp_path)
    asset = service.save(model_request(server["id"]))
    review = service.request_prepare(
        dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex), "root-a"
    )
    result = service.decide_prepare(
        dict(review_id=review["id"], expected_digest=review["digest"], decision=decision), "root-a"
    )
    assert result["decision"] == decision and not transport.calls
    assert not service.operation_rows()


def test_once_approval_submits_one_exact_asset_and_cannot_be_reused(tmp_path):
    service, transport, server = fleet(tmp_path)
    asset = service.save(model_request(server["id"]))
    review = service.request_prepare(
        dict(asset_id=asset["asset_id"], expected_revision=1, request_id=uuid.uuid4().hex), "root-a"
    )
    args = dict(review_id=review["id"], expected_digest=review["digest"], decision="allowed-once")
    result = service.decide_prepare(args, "root-a")
    assert result["operation"]["root_session"] == "root-a"
    with pytest.raises(ValueError, match="已结算"):
        service.decide_prepare(args, "root-a")
    assert len([c for c in transport.calls if c[0] == "submit"]) == 1


def test_disable_does_not_require_node_connectivity_and_retains_cleanup_snapshot(tmp_path):
    service, transport, server = fleet(tmp_path)
    before = service.executor(server["id"])
    transport.transport.observe = lambda _: (_ for _ in ()).throw(TimeoutError())
    after = service.configure_executor(
        dict(
            server_id=server["id"],
            expected_revision=server["revision"],
            enabled=False,
            root=before["root"],
        )
    )
    assert not after["enabled"] and after["server_snapshot"] == before["server_snapshot"]
    with pytest.raises(ValueError, match="停用"):
        service.executor(server["id"])
    assert service.executor(server["id"], cleanup=True)["root"] == before["root"]


def test_executor_does_not_reconfigure_after_distributed_run_claims_node(tmp_path):
    service, transport, server = fleet(tmp_path)
    store = InfraStore(tmp_path)
    store_id = uuid.uuid4().hex
    with store.db() as db:
        db.execute("CREATE TABLE IF NOT EXISTS pd_tasks(id TEXT PRIMARY KEY, request_id TEXT UNIQUE, data TEXT)")
    inspect = transport.inspect_storage
    def race(server_arg, request):
        value = inspect(server_arg, request)
        with store.db() as db:
            db.execute("INSERT INTO pd_tasks VALUES(?,?,?)", (store_id, store_id, json.dumps({
                "id": store_id, "server_ids": [server["id"]], "status": "starting", "restored": False,
            })))
        return value
    transport.inspect_storage = race
    with pytest.raises(ValueError, match="未结算"):
        service.configure_executor({"server_id": server["id"], "expected_revision": server["revision"],
                                    "enabled": True, "root": "/data/pilot-test-executor"})
    assert service.executor(server["id"])["enabled"]


def test_pending_reconfiguration_blocks_distributed_admission(tmp_path):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    service, transport, server = fleet(tmp_path)
    store = InfraStore(tmp_path)
    entered, resume = threading.Event(), threading.Event()
    bootstrap = transport.bootstrap
    def hold(server_arg, executor):
        entered.set()
        assert resume.wait(5)
        return bootstrap(server_arg, executor)
    transport.bootstrap = hold
    request = {"server_id": server["id"], "expected_revision": server["revision"],
               "enabled": True, "root": "/data/pilot-test-executor"}
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(service.configure_executor, request)
        try:
            assert entered.wait(5)
            with store.db() as db:
                db.execute("BEGIN IMMEDIATE")
                with pytest.raises(ValueError, match="停用"):
                    service.executor(server["id"])
        finally:
            resume.set()
        assert pending.result(timeout=10)["enabled"]


@pytest.mark.parametrize("claim", ["active_job", "gpu_lock"])
def test_executor_rechecks_single_node_claim_after_inspection(tmp_path, claim):
    service, transport, server = fleet(tmp_path)
    store = InfraStore(tmp_path)
    inspect = transport.inspect_storage
    def race(server_arg, request):
        value = inspect(server_arg, request)
        with store.db() as db:
            if claim == "active_job":
                db.execute("INSERT INTO tasks VALUES(?,?,?,?,?,?)", (uuid.uuid4().hex, uuid.uuid4().hex,
                           json.dumps({"machine_id": server["id"]}), json.dumps({"active_job": "running"}), 1, "now"))
            else:
                db.execute("INSERT INTO locks VALUES(?,?)", (server["id"] + ":gpu:0", "task"))
        return value
    transport.inspect_storage = race
    with pytest.raises(ValueError, match="未结算"):
        service.configure_executor({"server_id": server["id"], "expected_revision": server["revision"],
                                    "enabled": True, "root": "/data/pilot-test-executor"})
    assert service.executor(server["id"])["enabled"]


def test_cleanup_reserves_node_before_remote_effects(tmp_path):
    service, transport, server = fleet(tmp_path)
    calls = []
    def call(_server, _executor, action, _payload):
        calls.append(action)
        if action == "export":
            with pytest.raises(ValueError, match="停用"):
                service.executor(server["id"])
            return {"operations": [], "services": []}
        if action == "cleanup_executor":
            return {"restored": True}
        raise AssertionError(action)
    transport.call = call
    result = service.cleanup_executor({"server_id": server["id"]})
    assert result["restored"] and calls == ["export", "cleanup_executor"]
    assert not service.executor(server["id"], cleanup=True)["enabled"]
    assert service.cleanup_executor({"server_id": server["id"]}) == result
    assert calls == ["export", "cleanup_executor"]


def test_lost_cleanup_ack_keeps_executor_disabled_and_is_not_replayed(tmp_path):
    service, transport, server = fleet(tmp_path)
    calls = []
    def call(_server, _executor, action, _payload):
        calls.append(action)
        if action == "export":
            return {"operations": [], "services": []}
        if action == "cleanup_executor":
            raise TimeoutError("lost reply")
        raise AssertionError(action)
    transport.call = call
    with pytest.raises((TimeoutError, ValueError)):
        service.cleanup_executor({"server_id": server["id"]})
    state = service.executor(server["id"], cleanup=True)
    assert not state["enabled"] and state["cleanup"]["status"] == "unknown"
    assert json.loads((tmp_path / state["cleanup"]["archive"]).read_bytes()) == {"operations": [], "services": []}
    with pytest.raises(ValueError, match="清理"):
        service.cleanup_executor({"server_id": server["id"]})
    with pytest.raises(ValueError, match="清理"):
        service.configure_executor({"server_id": server["id"], "expected_revision": server["revision"],
                                    "enabled": True, "root": "/data/pilot-test-executor"})
    assert calls == ["export", "cleanup_executor"]


@pytest.mark.parametrize("previously_enabled", [True, False])
@pytest.mark.parametrize("failure", ["export", "archive"])
def test_executor_cleanup_can_retry_before_any_removal(tmp_path, monkeypatch, failure, previously_enabled):
    from repopilot import storage

    service, transport, server = fleet(tmp_path)
    args = {"server_id": server["id"]}
    if not previously_enabled:
        service.configure_executor({**args, "expected_revision": server["revision"],
                                    "enabled": False, "root": "/data/pilot-test-executor"})
    calls = []
    def call(_server, _executor, action, _payload):
        calls.append(action)
        if calls == ["export"] and failure == "export":
            raise TimeoutError("read timeout")
        return {"operations": [], "services": []} if action == "export" else {"restored": True}

    def disk_error(*_):
        raise OSError("archive full")

    transport.call = call
    with monkeypatch.context() as patch:
        if failure == "archive":
            patch.setattr(storage, "atomic_json", disk_error)
        with pytest.raises(OSError):
            service.cleanup_executor(args)
    failed = service.executor(server["id"], cleanup=True)
    assert failed["enabled"] is previously_enabled and failed["cleanup"]["status"] == "archive_failed"
    assert calls == ["export"]
    assert service.cleanup_executor(args)["restored"]
    assert calls == ["export", "export", "cleanup_executor"]


def test_two_owners_resuming_an_interrupted_cleanup_archive_submit_once(tmp_path):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    service, transport, server = fleet(tmp_path)
    args = {"server_id": server["id"]}
    review = {**args, "expected_revision": server["revision"], "root": "/data/pilot-test-executor"}

    def interrupted(*_):
        raise SystemExit("Owner closed while reading the node")

    transport.call = interrupted
    with pytest.raises(SystemExit):
        service.cleanup_executor(args)
    old = service.executor(server["id"], cleanup=True)
    assert not old["enabled"] and old["cleanup"]["status"] == "archiving"
    for enabled in (True, False):
        with pytest.raises(ValueError, match="清理"):
            service.configure_executor({**review, "enabled": enabled})

    both_reading = threading.Barrier(2)
    submitted = []
    def call(_server, _executor, action, _payload):
        if action == "export":
            snapshot = {"reader": threading.get_ident(), "operations": [], "services": []}
            both_reading.wait(timeout=10)
            return snapshot
        assert action == "cleanup_executor"
        current = service.executor(server["id"], cleanup=True)["cleanup"]
        assert current["id"] == old["cleanup"]["id"] and current["status"] == "unknown"
        submitted.append(json.loads((tmp_path / current["archive"]).read_bytes()))
        return {"restored": True}

    transport.call = call
    with ThreadPoolExecutor(max_workers=2) as pool:
        jobs = [pool.submit(service.cleanup_executor, args) for _ in range(2)]
        outcomes = [j.exception(timeout=15) for j in jobs]
    assert outcomes.count(None) == 1 and any(isinstance(exc, ValueError) for exc in outcomes)
    assert len(submitted) == 1
    result = service.cleanup_executor(args)
    assert result["restored"] and json.loads((tmp_path / result["archive"]).read_bytes()) == submitted[0]
    assert len(list((tmp_path / ".local/fleet-archives").glob("*.json"))) == 1


def test_definite_pre_worker_cleanup_refusal_preserves_executor_and_allows_later_cleanup(tmp_path):
    service, transport, server = fleet(tmp_path)
    calls = []
    def call(_server, _executor, action, _payload):
        if action == "export":
            return {"operations": [], "services": []}
        assert action == "cleanup_executor"
        calls.append(action)
        if len(calls) == 1:
            return {"restored":False,"declined_before_worker":True,"reason":"mounted_filesystem_present"}
        return {"restored":True}
    transport.call = call
    with pytest.raises(ValueError, match="挂载"):
        service.cleanup_executor({"server_id":server["id"]})
    assert service.executor(server["id"])["cleanup"]["status"] == "refused"
    assert service.cleanup_executor({"server_id":server["id"]})["restored"]


@pytest.mark.parametrize("case", ["clear","root_mount","child_mount","sibling","malformed","staged"])
def test_whole_executor_removal_refuses_nested_mounts_and_staged_material(tmp_path, case):
    from pilot_infra.fleet_transport import cleanup_blocker

    root = tmp_path / "pilot-worker with space"
    root.mkdir()
    table = tmp_path/"mountinfo"
    path = {"root_mount":root, "child_mount":root/"work/cache", "sibling":root.with_name(root.name+"-other")}.get(case, tmp_path)
    encoded = path.as_posix().replace(" ", r"\040")
    table.write_text("bad" if case == "malformed" else f"44 1 9:1 / {encoded} rw,relatime - ext4 /dev/test rw")
    if case == "staged":
        (root/"pd-rehearsals"/"run").mkdir(parents=True)
    expected = {"root_mount":"mounted_filesystem_present","child_mount":"mounted_filesystem_present",
                "malformed":"unverified_storage","staged":"rehearsal_workspace_present"}.get(case)
    assert cleanup_blocker(root,table) == expected


def test_cleanup_refuses_a_distributed_claim_made_during_lookup(tmp_path):
    service, transport, server = fleet(tmp_path)
    store = InfraStore(tmp_path)
    task_id = uuid.uuid4().hex
    with store.db() as db:
        db.execute("CREATE TABLE IF NOT EXISTS pd_tasks(id TEXT PRIMARY KEY, request_id TEXT UNIQUE, data TEXT)")
    lookup = service.executor
    def race(server_id, cleanup=False):
        result = lookup(server_id, cleanup=cleanup)
        with store.db() as db:
            db.execute("INSERT INTO pd_tasks VALUES(?,?,?)", (task_id, task_id, json.dumps({
                "id": task_id, "server_ids": [server_id], "status": "starting", "restored": False,
            })))
        return result
    service.executor = race
    transport.call = lambda *_args: pytest.fail("must not contact node after a run claims it")
    with pytest.raises(ValueError, match="未结算"):
        service.cleanup_executor({"server_id": server["id"]})
    assert lookup(server["id"])["enabled"]
