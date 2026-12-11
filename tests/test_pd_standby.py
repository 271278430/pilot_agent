import copy
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from pilot_infra import serving_control
from pilot_infra.service import InfraService
from tests.test_distributed_planning import lock_count

pytest_plugins = ("tests.test_pd_host_lifecycle",)


@pytest.fixture
def standby(online_pd):
    call, owner, domain, site, original, gate, events = online_pd
    topology = copy.deepcopy(original["plan"])
    topology["request_id"] = "cold-spare"
    for node in topology["nodes"]:
        node["gpu_ids"] = [gpu + 4 for gpu in node["gpu_ids"]]
        node["ports"] = {k: p + 200 for k, p in node["ports"].items()}
    tid = domain.create(topology, session_id=original["session_id"])["id"]

    def action(op, **args):
        return owner(op, service_id="elastic-pd", **args)

    action(
        "create",
        task_id=original["id"],
        policy={
            "max_gpus": 4,
            "max_replicas": 2,
            "max_concurrency": 1,
            "max_queue": 0,
            "queue_threshold": 1,
            "cooldown_seconds": 3,
            "idle_seconds": 5,
        },
    )
    review = call("review", task_id=tid)["review_digest"]
    target = dict(task_id=tid, service_id="elastic-pd", expected_revision=1)
    pin = call("standby-target", **target)
    assert pin["review_digest"] == review and pin["model_digest"] == action("view")["model_digest"]
    scale = dict(
        task_ids=[original["id"]],
        standby_task_ids=[tid],
        standby_pd_reviews={tid: pin["standby_pin"]},
        expected_revision=1,
        request_id="approved-cold",
    )

    def enroll():
        return action("scale", **scale)

    def load():
        with domain.store.db() as db:
            db.execute("UPDATE serving_services SET last_scale=last_scale-4 WHERE service_id='elastic-pd'")
        arrived, resume = threading.Event(), threading.Event()
        gate["begin"] = lambda: (arrived.set(), resume.wait(8))
        with ThreadPoolExecutor(1) as pool:
            request = pool.submit(action, "generate", request_id="original-busy", prompt="sum", max_tokens=4)
            try:
                assert arrived.wait(8)
                assert action("generate", request_id="full", prompt="sum", max_tokens=4)["reason"] == "queue_full"
                assert action("reconcile")["members"][1]["role"] == "baseline"
            finally:
                resume.set()
            assert request.result(8)["task_id"] == original["id"]
        gate.pop("begin")

    return SimpleNamespace(
        action=action,
        enroll=enroll,
        load=load,
        call=call,
        domain=domain,
        site=site,
        orig=original,
        tid=tid,
        deadline=pin["deadline"],
        review=review,
        target=target,
        scale=scale,
        events=events,
    )


@pytest.mark.pilot_scenario("online_optimization", workflow="pd_cold_standby")
def test_preapproved_spare_uses_original_lease_then_drains_its_two_nodes(standby, monkeypatch):
    s = standby
    member = s.enroll()["members"][1]
    assert member["phase"] == "cold" and member["role"] == "standby" and lock_count(s.domain) == 6
    with pytest.raises(ValueError, match="standby"):
        s.call("start", task_id=s.tid, expected_digest=s.review)
    assert not s.domain.get(s.tid).get("run_id")
    assert s.action("reconcile")["members"][1]["phase"] == "cold"
    s.load()
    assert s.action("reconcile")["members"][1]["phase"] == "launching"
    ready = s.action("reconcile")["members"][1]
    task = s.domain.get(s.tid)
    assert ready["phase"] == "ready" and ready["deadline"] == s.deadline == task["deadline"]
    assert lock_count(s.domain) == 12 and s.domain.verified_evidence(task, task["evidence"])
    assert task["acceptance_probe_id"] == task["evidence"]["http"]["request_id"]
    answers = [
        s.action("generate", request_id=f"served-{n}", prompt="sum", max_tokens=4, expected_output="4")
        for n in range(2)
    ]
    assert {a["task_id"] for a in answers} == {s.orig["id"], s.tid} and all(
        a["status"] == "succeeded" for a in answers
    )
    with monkeypatch.context() as later:
        later.setattr(serving_control, "time", SimpleNamespace(time=lambda: time.time() + 10))
        assert s.action("reconcile")["members"][1]["role"] == "drain"
        member = s.action("reconcile")["members"][1]
        assert member["phase"] == "released" and member["gpu_seconds"] > 0
    recovered = s.domain.get(s.tid)
    assert (
        recovered["restored"]
        and set(recovered["cleanup_receipts"]) == set(task["server_ids"])
        and lock_count(s.domain) == 6
    )
    assert (
        s.domain.get(s.orig["id"])["run_id"] == s.orig["run_id"]
        and s.domain.get(s.orig["id"])["status"] == "running"
    )
    assert s.action("reconcile")["members"][1]["phase"] == "released"


def test_cold_registration_binds_review_session_and_service_revision(standby, tmp_path):
    s = standby
    with pytest.raises(ValueError, match="Owner"):
        InfraService(tmp_path).dispatch(
            "infra-distributed-standby-target", s.orig["session_id"], "infra-lead", s.target
        )
    with pytest.raises(ValueError, match="Session"):
        InfraService(tmp_path).dispatch("infra-distributed-standby-target", "other-session", "owner", s.target)
    for extra in ({"standby_pd_reviews": {}}, {"standby_pd_reviews": {s.tid: "a" * 64}}):
        with pytest.raises(ValueError):
            s.action("scale", **{**s.scale, **extra})
    assert lock_count(s.domain) == 6 and len(s.action("view")["members"]) == 1
    s.enroll()
    with pytest.raises(ValueError):
        s.call("standby-target", **s.target)
    s.call("review", task_id=s.tid)
    s.load()
    assert s.action("reconcile")["members"][1]["phase"] == "released"
    assert not s.domain.get(s.tid).get("run_id") and lock_count(s.domain) == 6


@pytest.mark.pilot_scenario("cross_node")
@pytest.mark.parametrize(("failure", "reason"), [("launch", "cold_start_failed"), ("probe", "acceptance_failed")])
def test_start_or_acceptance_failure_preserves_the_baseline_and_releases_the_same_run(standby, failure, reason):
    s = standby
    s.enroll()
    s.load()
    s.site.fail = failure
    member = s.action("reconcile")["members"][1]
    assert member["phase"] == "cleanup" and member["reason"] == reason and lock_count(s.domain) == 12
    original_run = s.domain.get(s.tid)["run_id"]
    s.site.fail = None
    assert s.action("reconcile")["members"][1]["phase"] == "released"
    task = s.domain.get(s.tid)
    assert task["run_id"] == original_run and task["status"] == "failed" and task["restored"]
    assert lock_count(s.domain) == 6 and s.domain.get(s.orig["id"])["status"] == "running"
    assert all(receipt["run_id"] == original_run for receipt in task["cleanup_receipts"].values())


def test_lost_cold_start_reply_reconciles_only_that_run_and_fences_both_sites(standby, monkeypatch):
    from pilot_infra import serving_pd_standby

    class LostCoordinator(BaseException):
        pass

    s = standby
    s.enroll()
    s.load()

    def disconnect(action, reply):
        if action == "launch" and reply["scope"]["task_id"] == s.tid:
            raise LostCoordinator()

    s.site.mutate = disconnect
    with pytest.raises(LostCoordinator):
        s.action("reconcile")
    task = s.domain.get(s.tid)
    assert task["status"] == "starting" and lock_count(s.domain) == 12
    generations = [
        scope["scope"]["run_id"]
        for _, action, scope in s.site.calls
        if action == "launch" and scope["scope"]["task_id"] == s.tid
    ]
    assert generations == [task["run_id"]]
    s.site.mutate = lambda *_: None
    assert s.action("reconcile")["members"][1]["phase"] == "launching"
    monkeypatch.setattr(serving_pd_standby, "process_running", lambda *_: False)
    assert s.action("reconcile")["members"][1]["phase"] == "cleanup"
    s.site.fail = "fence"
    assert s.action("reconcile")["members"][1]["reason"] == "stop_unconfirmed"
    assert s.domain.get(s.tid)["status"] == "unknown" and lock_count(s.domain) == 12
    s.site.fail = None
    assert s.action("reconcile")["members"][1]["phase"] == "released"
    recovered = s.domain.get(s.tid)
    assert recovered["run_id"] == task["run_id"] and recovered["restored"] and lock_count(s.domain) == 6
    assert [
        req["scope"]["run_id"]
        for _, op, req in s.site.calls
        if op == "launch" and req["scope"]["task_id"] == s.tid
    ] == generations


def test_retire_during_first_role_launch_fences_spare_without_starting_second_role(standby):
    s = standby
    s.enroll()
    s.load()
    def withdraw(action, reply):
        scope = reply["scope"]
        if action == "launch" and scope["task_id"] == s.tid and scope["role"] == "prefill":
            revision = s.action("view")["revision"]
            assert s.action("retire", expected_revision=revision, request_id="retire-mid-start")["lifecycle"] == "retiring"
    s.site.mutate = withdraw
    assert s.action("reconcile")["lifecycle"] == "retiring"
    assert s.action("reconcile")["lifecycle"] == "retired"
    roles = [req["scope"]["role"] for _, op, req in s.site.calls if op == "launch" and req["scope"]["task_id"] == s.tid]
    assert roles == ["prefill"] and lock_count(s.domain) == 0
    assert s.domain.get(s.tid)["restored"] and s.domain.get(s.orig["id"])["restored"]


def test_remaining_approved_standby_needs_no_new_approval_on_add_or_withdraw(standby):
    s = standby
    first = s.enroll()
    extra = s.domain.create(
        {**s.domain.get(s.tid)["plan"], "request_id": "another-approved-spare"}, session_id=s.orig["session_id"]
    )["id"]
    s.call("review", task_id=extra)
    query = {"task_id": extra, "service_id": "elastic-pd", "expected_revision": first["revision"]}
    stale = s.call("standby-target", **query)
    s.call("review", task_id=extra)
    fresh = s.call("standby-target", **query)
    assert stale["review_digest"] == fresh["review_digest"] and stale["standby_pin"] != fresh["standby_pin"]
    change = dict(
        task_ids=[s.orig["id"]],
        standby_task_ids=[s.tid, extra],
        request_id="add-another",
        expected_revision=first["revision"],
    )
    with pytest.raises(ValueError, match="review changed"):
        s.action("scale", **change, standby_pd_reviews={extra: stale["standby_pin"]})
    added = s.action("scale", **change, standby_pd_reviews={extra: fresh["standby_pin"]})
    assert [m["phase"] for m in added["members"]] == ["ready", "cold", "cold"]
    s.action(
        "scale",
        task_ids=[s.orig["id"]],
        standby_task_ids=[s.tid],
        expected_revision=added["revision"],
        request_id="withdraw-extra",
    )
    assert [m["phase"] for m in s.action("reconcile")["members"]] == ["ready", "cold", "released"]
    assert lock_count(s.domain) == 6 and not s.domain.get(extra).get("run_id")


@pytest.mark.parametrize("change", ["revoke_spare_gpu", "expire_unused_lease"])
def test_device_permission_and_original_deadline_still_apply_while_waiting(standby, tmp_path, monkeypatch, change):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.serving_replicas import ServingReplicas

    s = standby
    s.enroll()
    if change == "revoke_spare_gpu":
        node = s.domain.get(s.tid)["plan"]["nodes"][1]
        s.domain.registry.get(node["server_id"])["policy"]["approvable_gpu_ids"].remove(node["gpu_ids"][0])
        s.load()
    else:
        expired = DistributedService(InfraService(tmp_path), clock=lambda: s.deadline + 1)
        monkeypatch.setattr(ServingReplicas, "distributed", property(lambda self: expired))
    member = s.action("reconcile")["members"][1]
    assert member["phase"] == "released" and member["reason"] in {"cold_start_denied", "pd_standby_expired"}
    assert not s.domain.get(s.tid).get("run_id") and lock_count(s.domain) == 6
