import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from pilot_infra.worker import run
from tests.test_pilot_infra import FakeEngine, create, deploy_test, plan, setup, start


def test_acceptance_default_factory_uses_original_task_resource_limits(tmp_path, monkeypatch):
    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = service.candidate(
        task,
        {
            "request_id": "acceptance-candidate",
            "serving": task["plan"]["serving"],
            "reason": "默认执行器和实际限额必须一致",
        },
    )
    identity = {"container_id": "actual-container", "started_at": "start-one"}
    task = service.store.update(
        task["id"],
        service_candidate=candidate["id"],
        experiments=[
            {
                "candidate_id": candidate["id"],
                "identity": identity,
                "job_id": "test-job",
                "passed": True,
            }
        ],
    )
    service.engine_factory = None
    observed = []

    def factory(registry, execution, frozen):
        observed.append(execution)
        return SimpleNamespace(live_acceptance=lambda accepted: accepted == identity)

    monkeypatch.setattr("pilot_infra.process_engine.engine_for", factory)
    checked = service.current_acceptance(task, task)
    assert checked["current"] and checked["verified_at"] > 0 and checked["launch_job_id"] is None
    assert service.current_acceptance(task, task, verify_service=False).get("verification") is None
    assert observed[0]["_resource_limits"] == service.resources.execution_limits(task)
    monkeypatch.setattr(
        "pilot_infra.process_engine.engine_for",
        lambda *args: SimpleNamespace(live_acceptance=lambda accepted: False),
    )
    assert not service.current_acceptance(task, task)["current"]


def test_passive_reads_on_two_tasks_never_contact_either_engine(tmp_path, monkeypatch):
    service = setup(tmp_path, gpu_ids=[6, 7])
    tasks = [start(service, create(service, plan=plan(gpu_ids=[gpu]))) for gpu in [6, 7]]
    for task in tasks:
        deploy_test(service, task, monkeypatch)
    selected = tasks[0]
    sid = selected["state"]["session_id"]
    engine = SimpleNamespace(live_acceptance=Mock(return_value=True), close=Mock())
    service.engine_factory = Mock(return_value=engine)
    catalog = service.dispatch("infra-catalog", "", "owner", {"verify_service": False})
    assert len(catalog["tasks"]) == 2
    for view in catalog["tasks"]:
        task = view["task"]
        launch, measurement = service.store.operations(task["id"])
        recorded = view["current_acceptance"]
        assert recorded == {"current": False, "verification": "recorded", "job_id": measurement["id"],
                            "launch_job_id": launch["id"], "observed_at": measurement["data"]["result"]["observed_at"],
                            "passed": True}
    recorded = next(t["current_acceptance"] for t in catalog["tasks"] if t["task"]["id"] == selected["id"])
    for endpoint, args in [("infra-view", {"verify_service": False}), ("infra-idle", {}),
                           ("infra-bind", {"task_id": selected["id"]})]:
        assert service.dispatch(endpoint, sid, "owner", args)["current_acceptance"] == recorded
    facts = service.dispatch("infra-context", sid, "infra-lead", {})["text"]
    assert json.loads(facts.split(": ", 1)[1])["current_acceptance"] == recorded
    assert service.call_tool("status", sid, "infra-lead", {})["current_acceptance"] == recorded
    service.engine_factory.assert_not_called()
    for args in [{}, {"verify_service": True}]:
        checked = service.dispatch("infra-view", sid, "owner", args)["current_acceptance"]
        assert checked == {**recorded, "verification": "verified", "current": True, "verified_at": checked["verified_at"]}
        assert checked["verified_at"] >= checked["observed_at"]
    assert [call.args[1]["id"] for call in service.engine_factory.call_args_list] == [selected["id"]] * 2
    assert engine.close.call_count == engine.live_acceptance.call_count == 2


@pytest.mark.parametrize("endpoint", ["infra-view", "infra-catalog"])
@pytest.mark.parametrize("invalid", ["false", 0, None])
def test_rpc_requires_explicit_boolean_for_verification(tmp_path, endpoint, invalid):
    service = setup(tmp_path)
    with pytest.raises(ValueError, match="verify_service"):
        service.dispatch(endpoint, "", "owner", {"verify_service": invalid})


def test_changed_candidate_restart_or_missing_identity_invalidates_evidence(tmp_path, monkeypatch):
    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = deploy_test(service, task, monkeypatch)
    task = service.store.get(task["id"])
    measured = task["state"]["experiments"][-1]
    service.engine_factory = Mock(side_effect=AssertionError("Unexpected live check"))

    def invalid(result):
        assert result["current"] is False and "verified_at" not in result and "verification" not in result

    for experiment in [{**measured, "candidate_id": "c2"}, {**measured, "candidate_digest": "wrong"},
                       {**measured, "launch_job_id": "another-launch"}, {**measured, "identity": {}},
                       {**measured, "identity": {"container_id": "reused-name"}},
                       {**measured, "identity": {"pid": 42}}]:
        task = service.store.update(task["id"], experiments=[experiment])
        for verify in [False, True]:
            invalid(service.current_acceptance(task, task, verify_service=verify))
    task = service.store.update(task["id"], candidates=[], experiments=[measured])
    invalid(service.current_acceptance(task, task))
    task = service.store.update(task["id"], candidates=[candidate])
    job = service.submit(task, "launch", candidate["id"])
    invalid(service.current_acceptance(task, task, verify_service=False))
    run(service.root, job["job_id"], FakeEngine, lambda *args: {})
    for verify in [False, True]:
        invalid(service.current_acceptance(task, task, verify_service=verify))
    service.engine_factory.assert_not_called()


def test_restart_during_live_check_cannot_certify_the_previous_launch(tmp_path, monkeypatch):
    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = deploy_test(service, task, monkeypatch)
    task = service.store.get(task["id"])

    def restart(identity):
        job = service.submit(task, "launch", candidate["id"])
        run(service.root, job["job_id"], FakeEngine, lambda *args: {})
        return True

    engine = SimpleNamespace(live_acceptance=restart, close=Mock())
    service.engine_factory = Mock(return_value=engine)
    receipt = service.current_acceptance(task, task)
    assert not receipt["current"] and "verified_at" not in receipt
    engine.close.assert_called_once_with()


def test_failed_protocol_remains_failed_after_identity_verification(tmp_path, monkeypatch):
    service = setup(tmp_path)
    task = start(service, create(service))
    candidate = deploy_test(service, task, monkeypatch)

    class FailedProtocol(FakeEngine):
        def test(self, adapter, cancelled, plan):
            return {**super().test(adapter, cancelled, plan), "passed": False}

    job = service.submit(task, "test", candidate["id"])
    run(service.root, job["job_id"], FailedProtocol, lambda *args: {})
    task = service.store.get(task["id"])
    for verify in [False, True]:
        receipt = service.current_acceptance(task, task, verify_service=verify)
        assert receipt["job_id"] == job["job_id"] and receipt["passed"] is False
        assert receipt["current"] is verify and ("verified_at" in receipt) is verify


def test_verification_failure_and_missing_capability_close_engine(tmp_path, monkeypatch):
    service = setup(tmp_path)
    task = start(service, create(service))
    deploy_test(service, task, monkeypatch)
    task = service.store.get(task["id"])
    for engine in [SimpleNamespace(live_acceptance=Mock(side_effect=OSError()), close=Mock()),
                   SimpleNamespace(verify_identity=lambda: {}, close=Mock()),
                   SimpleNamespace(close=Mock())]:
        service.engine_factory = Mock(return_value=engine)
        result = service.current_acceptance(task, task)
        assert not result["current"] and "verified_at" not in result
        engine.close.assert_called_once_with()


def test_manual_ownership_blocks_agent_writes_but_retains_source_reads(tmp_path):

    service = setup(tmp_path)
    task = start(service, create(service))
    service.store.update(task["id"], execution_mode="manual")
    sid = task["state"]["session_id"]
    read = service.call_tool("source_read", sid, "infra-lead", {})
    with pytest.raises(ValueError, match="manual control"):
        service.call_tool(
            "source_write",
            sid,
            "infra-lead",
            {"expected_sha256": read["sha256"], "content": "def build_options(): return {}"},
        )
    assert service.call_tool("source_read", sid, "infra-lead", {})["sha256"] == read["sha256"]
