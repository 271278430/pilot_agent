import json
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

from pilot_host.asset_cli import main
from pilot_infra.asset_service import AssetService
from pilot_infra.engine import model_manifest
from tests.test_fleet_assets import model_request, recipe, register_test_experiment
from tests.test_pilot_infra import plan
from tests.test_resource_authority import fixture, proposal, target


@pytest.mark.parametrize("kind", ["asset", "stack"])
def test_owner_draft_requires_separate_registration_and_retirement(tmp_path, kind):
    infra, _, _ = fixture(tmp_path)
    fleet = AssetService(tmp_path)
    data = model_request("a100-server") if kind == "asset" else {"recipe":recipe(), "expected_revision":0}
    request = {"kind":kind, "registration":data}
    route = "asset-propose-registration"
    for role, session, body in [("infra-lead","root",request), ("owner","",request), ("owner","root",{**request,"decision":"register"}),
                                ("owner","root",{**request,"registration":{**data,"expected_revision":1}})]:
        with pytest.raises(ValueError):
            infra.dispatch(route, session, role, body)
    with ThreadPoolExecutor(max_workers=2) as pool:
        a,b = pool.map(lambda _:infra.dispatch(route,"review-root","owner",request), range(2))
    assert a == b and a["status"] == "pending" and set(a) == {"id","kind","digest","status"}
    table = "fleet_assets" if kind == "asset" else "fleet_stacks"
    assert not fleet.rows(table) and not fleet.operation_rows()
    draft, = fleet.catalog()["proposals"]
    assert draft["root_session"] == "review-root" and draft["proposed_by"] == "owner"
    if kind == "asset":
        with pytest.raises(ValueError, match="冲突"):
            infra.dispatch(route,"different-root","owner",request)
    target = {"proposal_id":a["id"], "expected_digest":a["digest"]}
    registered = infra.dispatch("asset-register-proposal","","owner",{**target,"decision":"register_experiment"})
    assert registered["experiment"] and fleet.rows(table)[0]["revision"] == 1 and not fleet.operation_rows()
    duplicate = {**data, "request_id":"different-asset-registration"} if kind == "asset" else {**data,"recipe":{**data["recipe"],"label":"Updated stack"}}
    with pytest.raises(ValueError, match="新的登记编号"):
        infra.dispatch(route,"review-root","owner",{"kind":kind,"registration":duplicate})
    retirement = {**target,"expected_revision":1}
    infra.dispatch("asset-review-retirement","","owner",retirement)
    assert infra.dispatch("asset-retire-registration","","owner",retirement)["retired"]
    assert not fleet.rows(table)


def test_owner_draft_cli_uses_the_running_host(tmp_path, monkeypatch):
    data = {"session_id":"official", "kind":"asset", "registration":model_request("node")}
    file = tmp_path/"draft.json"
    file.write_text(json.dumps(data))
    calls = []
    monkeypatch.setattr("pilot_host.owner_rpc.owner_request",lambda *args:calls.append(args) or {"status":"pending"})
    main(["--root",str(tmp_path),"propose-registration","--file",str(file)])
    assert calls == [(tmp_path,"pilot-infra-api","asset-propose-registration",data)]


@pytest.fixture
def experiment(tmp_path, monkeypatch):
    infra, resources, observation = fixture(tmp_path)
    fleet = AssetService(tmp_path)
    model = model_request("a100-server")
    stack = {**recipe(), "id": "cuda-stack", "label": "SGLang CUDA test recipe", "platform": "cuda",
             "minimum_driver": "535.1.0", "device_templates": [], "evidence_url": "https://github.com/sgl-project/sglang"}
    for gpu in observation["gpus"]:
        gpu["driver"] = "550.54.15"
    resources.observe({"server_id": model["server_id"]})
    image = {**model, "asset_id": "node-image", "request_id": uuid.uuid4().hex, "kind": "image", "label": "node image",
             "source": {"kind": "existing", "location": "sha256:" + "a"*64}, "stack_id": stack["id"]}
    stack_request = register_test_experiment(fleet, "stack", {"recipe": stack})
    model_request_id = register_test_experiment(fleet, "asset", model)
    image_request = register_test_experiment(fleet, "asset", image)
    catalog = infra.assets.read()
    for group, asset in (("models", model), ("images", image)):
        row = {**catalog[group][0], "id": asset["asset_id"], "fleet_asset_revision": 1,
               "server_id": asset["server_id"], "label": asset["label"]}
        if group == "images":
            row["stack_recipe"] = fleet.rows("fleet_stacks")[0]["recipe"]
        else:
            directory = tmp_path / "models/fixture"
            row["manifest"] = {**model_manifest(directory), "config": json.loads((directory / "config.json").read_bytes())}
        catalog[group].append(row)
    monkeypatch.setattr(infra.assets, "read", lambda: catalog)

    def add(root, status="completed", revoke=True):
        value = proposal(resources, root, plan=plan(model_asset=model["asset_id"], image_asset=image["asset_id"]))
        resources.decide({**target(value), "decision": "allowed-once"}, root, source="native-approval")
        task = resources.activate(target(value), root)["task"]
        infra.store.update(task["id"], status=status)
        if revoke:
            resources.revoke({"grant_id": task["plan"]["authorization_id"]})
        return task["id"]

    return infra, fleet, (model_request_id, image_request, stack_request), add


def test_complete_review_via_cli_covers_all_closed_consumers_and_archived_images(tmp_path, capsys, experiment):
    infra, fleet, requests, add = experiment
    expected = sorted([add("training-team-a"), add("training-team-b", "cancelled")])
    with pytest.raises(ValueError, match="镜像登记引用"):
        fleet.review_retirement(requests[-1])
    for original in requests:
        with pytest.raises(ValueError, match="Owner"):
            infra.dispatch("asset-review-retirement", "agent", "infra-lead", original)
        with pytest.raises(ValueError, match="其他实验"):
            fleet.retire_registration(original)
        path = tmp_path / "retirement.json"
        path.write_text(json.dumps(original))
        main(["--root", str(tmp_path), "review-retirement", "--file", str(path)])
        observed = json.loads(capsys.readouterr().out)
        proof = observed["consumer_review"]
        assert proof["task_ids"] == expected
        assert {t["status"] for t in observed["tasks"]} == {"cancelled", "completed"}
        assert {t["lease_status"] for t in observed["tasks"]} == {"revoked"}
        assert infra.dispatch("asset-review-retirement", "", "owner", original) == observed
        for forged in ({"task_ids": expected[:1]}, {"digest": "f"*64}, {"task_ids": list(reversed(expected))}):
            with pytest.raises(ValueError):
                fleet.retire_registration({**original, "consumer_review": {**proof, **forged}})
        request = {**original, "consumer_review": proof}
        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.map(fleet.retire_registration, (request, request))
        assert first == second and first["retired"] and first["consumer_review"] == proof
        with pytest.raises(ValueError):
            fleet.retire_registration({**request, "consumer_review": {**proof, "task_ids": []}})
    assert not fleet.rows("fleet_assets") and not fleet.rows("fleet_stacks")
    assert {infra.store.get(t)["state"]["status"] for t in expected} == {"completed", "cancelled"}


def test_new_consumer_or_active_lease_invalidates_review(experiment):
    infra, fleet, (registration, _, _), add = experiment
    first = add("original-root")
    old = fleet.review_retirement(registration)["consumer_review"]
    second = add("another-root", revoke=False)
    request = {**registration, "consumer_review": old}
    with pytest.raises(ValueError, match="授权仍然有效"):
        fleet.retire_registration(request)
    infra.resources.revoke({"grant_id": infra.store.get(second)["plan"]["authorization_id"]})
    with pytest.raises(ValueError, match="重新审阅"):
        fleet.retire_registration(request)
    actual = fleet.review_retirement(registration)["consumer_review"]
    assert set(actual["task_ids"]) == {first, second} and actual["digest"] != old["digest"]


def test_same_root_retains_legacy_receipt_after_ordinary_grant_expires(experiment, monkeypatch):
    from types import SimpleNamespace

    _, fleet, (registration, _, _), add = experiment
    task = add("pilot-experiment", revoke=False)
    with fleet.asset_transaction() as db:
        expires = json.loads(db.execute("SELECT data FROM resource_grants WHERE task_id=?", (task,)).fetchone()[0])["expires_at"]
    monkeypatch.setattr("pilot_infra.registration_retirement.time", SimpleNamespace(time=lambda: expires + 1))
    assert fleet.review_retirement(registration)["tasks"][0]["lease_status"] == "expired"
    receipt = fleet.retire_registration(registration)
    assert receipt["retired"] and "consumer_review" not in receipt


def test_failed_ordinary_deployment_still_requires_settlement(experiment):
    _, fleet, (registration, _, _), add = experiment
    add("pilot-experiment", "failed")
    with pytest.raises(ValueError, match="已结算"):
        fleet.review_retirement(registration)
    with pytest.raises(ValueError, match="未结算"):
        fleet.retire_registration(registration)


def test_stack_receipt_must_bind_the_original_job_and_image(experiment):
    infra, fleet, (model, image, stack), add = experiment
    task_id = add("job-owner")
    for registration in (model, image):
        review = fleet.review_retirement(registration)
        fleet.retire_registration({**registration, "consumer_review": review["consumer_review"]})
    job = uuid.uuid4().hex
    with fleet.asset_transaction() as db:
        assets = json.loads(db.execute("SELECT data FROM resource_proposals").fetchone()[0])["assets"]
        m, i = assets["model"], assets["image"]
        c = {"id": "c1", "digest": "c"*64, "model_asset": m["id"], "image_asset": i["id"],
             "image_digest": i["digest"], "model_manifest_digest": m["manifest_digest"]}
        result = {"job_id": job, "passed": True, "candidate_id": c["id"], "candidate_digest": c["digest"],
                  "evidence_sha256": "e"*64, "observed_at": 10, "protocol": "fixture"}
        proof = {"job_id": job, "task_id": task_id, "observed_at": 10, "protocol": "fixture", "scope": "quality_and_identity",
                 "evidence_sha256": result["evidence_sha256"], "image_digest": i["digest"], "model_manifest": m["manifest_digest"],
                 "architecture": i["stack_recipe"]["architecture"], "platform": i["platform"]}
        db.execute("UPDATE tasks SET state=json_set(state,'$.candidates',json(?))", (json.dumps([c]),))
        db.execute("INSERT INTO operations VALUES(?,?,'test','completed',?)",
                   (job, task_id, json.dumps({"candidate_id": c["id"], "consumer_task_id": task_id, "result": result})))
        db.execute("UPDATE fleet_stacks SET data=json_set(data,'$.runtime_receipts',json(?))", (json.dumps([proof]),))
    review = fleet.review_retirement(stack)
    for changes in ({"job_id": uuid.uuid4().hex}, {"evidence_sha256": "b"*64}, {"image_digest": "sha256:" + "0"*64},
                    {"task_id": uuid.uuid4().hex}):
        with fleet.asset_transaction() as db:
            db.execute("UPDATE fleet_stacks SET data=json_set(data,'$.runtime_receipts',json(?))", (json.dumps([{**proof, **changes}]),))
        with pytest.raises(ValueError):
            fleet.retire_registration({**stack, "consumer_review": review["consumer_review"]})
    with fleet.asset_transaction() as db:
        db.execute("UPDATE fleet_stacks SET data=json_set(data,'$.runtime_receipts',json(?))", (json.dumps([proof]),))
    assert fleet.retire_registration({**stack, "consumer_review": review["consumer_review"]})["retired"]


def test_empty_review_is_version_bound_and_task_count_is_bounded(experiment):
    _, fleet, (registration, _, _), _ = experiment
    notice = fleet.review_retirement(registration)
    assert notice["tasks"] == [] and notice["consumer_review"]["task_ids"] == []
    with fleet.asset_transaction() as db:
        for _ in range(33):
            db.execute("INSERT INTO tasks VALUES(?,?,?,'{}',1,'now')", (uuid.uuid4().hex, uuid.uuid4().hex,
                       json.dumps({"model_asset": notice["registration_id"]})))
    with pytest.raises(ValueError, match="单次审阅范围"):
        fleet.retire_registration({**registration, "consumer_review": notice["consumer_review"]})


def test_retired_asset_cannot_get_new_ordinary_or_distributed_drafts(experiment):
    from pilot_infra.contracts import CreateTask
    from pilot_infra.distributed_service import DistributedService
    from tests.test_distributed_planning import plan as distributed_plan

    infra, fleet, (registration, _, _), _ = experiment
    review = fleet.review_retirement(registration)
    fleet.retire_registration({**registration, "consumer_review": review["consumer_review"]})
    identity = review["registration_id"]
    with pytest.raises(ValueError, match="已归档"):
        infra.store.create(CreateTask(request_id="archived-input", plan=plan(model_asset=identity)))
    draft = distributed_plan()
    draft["nodes"][0]["model_asset"] = identity
    with pytest.raises(ValueError, match="已归档"):
        DistributedService(infra).create(draft)


@pytest.mark.parametrize("dependency", ["recipe", "native-build", "unused-approval-grant", "unlinked-task-grant", "wrong-revision"])
def test_legacy_retirement_cannot_bypass_external_reference_or_dangling_grant(tmp_path, experiment, dependency):
    _, fleet, (model, image, _), add = experiment
    registration = image if dependency == "native-build" else model
    task_id = add("pilot-experiment")
    review = fleet.review_retirement(registration)
    identity = review["registration_id"]
    with fleet.asset_transaction() as db:
        if dependency == "recipe":
            db.execute("INSERT INTO software_recipes VALUES('p',1,?)", (json.dumps({"model_asset_id": identity}),))
        elif dependency == "native-build":
            directory = tmp_path / ".local/native-builds" / uuid.uuid4().hex
            directory.mkdir(parents=True)
            (directory / "scope.json").write_text(json.dumps({"image_asset_id": identity}))
        elif dependency == "unused-approval-grant":
            db.execute("INSERT INTO resource_proposals VALUES('extra','extra','pilot-experiment',?)", (json.dumps(
                {"status": "denied", "plan": {"model_asset": identity}}),))
            db.execute("INSERT INTO resource_grants VALUES('dangling','extra','outsider','{}')")
        elif dependency == "unlinked-task-grant":
            db.execute("DELETE FROM resource_proposals WHERE json_extract(data,'$.task_id')=?", (task_id,))
        else:
            db.execute("UPDATE resource_proposals SET data=json_set(data,'$.assets.model.fleet_asset_revision',2)")
    for request in (registration, {**registration, "consumer_review": review["consumer_review"]}):
        with pytest.raises(ValueError):
            fleet.retire_registration(request)
    assert fleet.asset(identity)["status"] == "registered"


@pytest.mark.parametrize("defect", ["state", "lease", "job", "lock", "service", "revision", "grant", "observation",
                                    "other-proposal", "kind", "pd", "recipe", "native-build", "saved-build", "late-job"])
def test_changed_or_external_dependency_cannot_be_confirmed(tmp_path, experiment, defect):
    infra, fleet, (model, image, _), add = experiment
    registration = image if defect == "native-build" else model
    task_id = add("another-root")
    reviewed = fleet.review_retirement(registration)
    row = reviewed["tasks"][0]
    with fleet.asset_transaction() as db:
        if defect == "state":
            infra_state = {"status": "running", "session_id": row["root_session"]}
            db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(infra_state), task_id))
        if defect == "service":
            db.execute("UPDATE tasks SET state=json_set(state,'$.service_candidate','c1')")
        if defect == "lease":
            db.execute("UPDATE resource_grants SET data=json_set(data,'$.revoked',json('false'))")
        if defect in {"job", "late-job"}:
            db.execute("INSERT INTO operations VALUES('j',?,'test',?,'{}')",
                       (task_id, "completed" if defect == "late-job" else "running"))
        if defect == "lock":
            db.execute("INSERT INTO locks VALUES('device',?)", (task_id,))
        if defect == "revision":
            db.execute("UPDATE resource_proposals SET data=json_set(data,'$.assets.model.fleet_asset_revision',2)")
        if defect == "grant":
            db.execute("UPDATE resource_grants SET data=json_set(data,'$.task_id','unrelated')")
        if defect == "observation":
            db.execute("UPDATE resource_observations SET data=json_set(data,'$.digest','wrong')")
        if defect == "other-proposal":
            db.execute("INSERT INTO resource_proposals VALUES('p','other','elsewhere',?)", (json.dumps(
                {"plan": {"image_asset": row["image_asset"], "model_asset": row["model_asset"]},
                 "status": "approved", "review_expires_at": 9_000_000_000}),))
        if defect == "kind":
            db.execute("UPDATE tasks SET plan=json_set(plan,'$.kind','compare')")
        if defect == "pd":
            db.execute("CREATE TABLE IF NOT EXISTS pd_tasks(id TEXT PRIMARY KEY,request_id TEXT UNIQUE,data TEXT)")
            db.execute("INSERT INTO pd_tasks VALUES('p','pd',?)", (json.dumps({"plan": {"nodes": [{"model_asset": row["model_asset"]}]}}),))
        if defect == "recipe":
            db.execute("INSERT INTO software_recipes VALUES('build',1,?)", (json.dumps({"model_asset_id": row["model_asset"]}),))
        if defect == "native-build":
            directory = tmp_path / ".local/native-builds" / uuid.uuid4().hex
            directory.mkdir(parents=True)
            (directory / "scope.json").write_text(json.dumps({"image_asset_id": row["image_asset"]}))
        if defect == "saved-build":
            task = uuid.uuid4().hex
            db.execute("INSERT INTO build_tasks VALUES(?,'build','other',?)", (task, json.dumps({"kind": "pd"})))
            directory = tmp_path / ".local/build-executors"
            directory.mkdir(parents=True)
            (directory / (task + ".json")).write_text(json.dumps({"profile": {"model_asset_id": row["model_asset"]}}))
    with pytest.raises(ValueError):
        fleet.retire_registration({**registration, "consumer_review": reviewed["consumer_review"]})
    assert fleet.asset(row["model_asset"])["status"] == "registered"
