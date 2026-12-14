import copy
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from pilot_infra.distributed_recovery import DistributedRecoveryAdapter
from pilot_infra.store import digest


def fixture():
    node = {"server_id": "node-a", "role": "prefill"}
    plan = {"nodes": [node, {"server_id": "node-b", "role": "decode"}]}
    executor = {
        "server_id": "node-a",
        "node_identity": "a" * 64,
        "probe": {"executor_epoch": "b" * 32},
    }
    server = {"id": "node-a", "revision": 3}
    scope = {
        "plan_digest": digest(plan),
        "nodes": [
            {
                "server_id": "node-a",
                "server_revision": 3,
                "node_identity": executor["node_identity"],
                "executor_epoch": executor["probe"]["executor_epoch"],
                "executor_digest": digest(executor),
            }
        ],
    }
    task = {
        "id": "c" * 32,
        "run_id": "d" * 32,
        "plan": plan,
        "plan_digest": digest(plan),
        "review": {"scope": scope, "digest": digest(scope)},
    }
    calls = []

    def call(server_arg, executor_arg, action, payload):
        assert server_arg == server and executor_arg == executor
        run = payload["scope"]
        calls.append((action, copy.deepcopy(run)))
        return {
            "fenced": True,
            "restored": action == "fenced_empty",
            "run_id": run["run_id"],
            "task_id": run["task_id"],
        }

    adapter = DistributedRecoveryAdapter(
        ".",
        assets=SimpleNamespace(executor=lambda sid, cleanup: executor),
        registry=SimpleNamespace(get=lambda sid: server),
        transport=SimpleNamespace(call=call),
    )
    return task, node, executor, server, calls, adapter


def test_empty_run_is_fenced_before_being_reported_clean():
    task, node, _, _, calls, adapter = fixture()
    result = adapter.fence_and_stop(task, node)
    assert result == {
        "fenced": True,
        "restored": True,
        "run_id": task["run_id"],
        "server_id": "node-a",
    }
    assert [action for action, _ in calls] == ["fence_distributed", "fenced_empty"]
    assert all(scope["scope_digest"] == task["review"]["digest"] for _, scope in calls)


def test_owned_effect_uses_settlement_and_preserves_unknown_state():
    task, node, _, _, calls, adapter = fixture()
    original = adapter.transport.call

    def unsettled(server, executor, action, payload):
        result = original(server, executor, action, payload)
        result["restored"] = False
        return result

    adapter.transport.call = unsettled
    assert adapter.fence_and_stop(task, node)["restored"] is False
    assert [action for action, _ in calls] == ["fence_distributed", "fenced_empty", "fenced_settle"]


@pytest.mark.parametrize("change", ["plan", "review", "run", "executor", "epoch", "node", "server"])
def test_changed_scope_never_contacts_a_node(change):
    task, node, executor, server, calls, adapter = fixture()
    if change == "plan":
        task["plan"]["nodes"][0]["role"] = "worker"
    elif change == "review":
        task["review"]["scope"]["plan_digest"] = "f" * 64
    elif change == "run":
        task["run_id"] = "not-a-run"
    elif change == "executor":
        executor["root"] = "/changed"
    elif change == "epoch":
        executor["probe"]["executor_epoch"] = "e" * 32
    elif change == "node":
        executor["node_identity"] = "e" * 64
    elif change == "server":
        server["revision"] += 1
    with pytest.raises(ValueError):
        adapter.fence_and_stop(task, node)
    assert calls == []


@pytest.mark.parametrize("change", ["revoke", "disable", "both", "new-route", "new-docker", "changed-root"])
def test_revocation_permits_only_cleanup_bound_to_original_executor_and_route(change):
    task, node, executor, server, calls, adapter = fixture()
    server.update(connection={"transport": "ssh", "host": "fixture.invalid"},
                  docker={"mode": "direct"}, policy={"mode": "review"})
    executor.update(enabled=True, root="/work/fixture", server_snapshot=copy.deepcopy(server))
    review = task["review"]
    review["scope"]["nodes"][0]["executor_digest"] = digest(executor)
    review["digest"] = digest(review["scope"])
    original = copy.deepcopy(server)
    if change != "disable":
        server.update(revision=4, policy={"mode": "observe"})
    if change != "revoke":
        executor.update(enabled=False, configuring=False)
    if change == "new-route":
        server["connection"] = {"transport": "ssh", "host": "other.invalid"}
    elif change == "new-docker":
        server["docker"] = {"mode": "sudo_nopasswd"}
    elif change == "changed-root":
        executor["root"] = "/work/replacement"

    def exchange(peer, registered, action, payload):
        assert peer == original and registered is executor
        calls.append(action)
        return {**payload["scope"], "fenced": True, "restored": action == "fenced_empty"}

    adapter.transport.call = exchange
    if change in {"new-route", "new-docker", "changed-root"}:
        with pytest.raises(ValueError, match="binding changed"):
            adapter.fence_and_stop(task, node)
        assert not calls
    else:
        assert adapter.fence_and_stop(task, node)["restored"]
        assert calls == ["fence_distributed", "fenced_empty"]


@pytest.mark.parametrize("field", ["run_id", "task_id", "fenced", "restored"])
def test_foreign_or_ambiguous_receipt_does_not_certify_cleanup(field):
    task, node, _, _, calls, adapter = fixture()
    original = adapter.transport.call

    def bad(server, executor, action, payload):
        result = original(server, executor, action, payload)
        result[field] = "wrong"
        return result

    adapter.transport.call = bad
    with pytest.raises(ValueError):
        adapter.fence_and_stop(task, node)
    assert [action for action, _ in calls] == ["fence_distributed"]


@pytest.mark.parametrize("failed_fence", [None, "node-1"])
def test_coordinator_fences_both_nodes_before_settlement(tmp_path, monkeypatch, failed_fence):
    from tests.test_distributed_planning import Adapter, lock_count, preflight_fixture, tcp_plan

    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    service.adapter = Adapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    assert service.start(task["id"], review["review_digest"])["status"] == "running"
    calls = []

    class Recovery:
        def fence(self, current, node):
            calls.append(("fence", node["server_id"]))
            if node["server_id"] == failed_fence:
                raise TimeoutError("unknown fence")
            return {"fenced": True, "run_id": current["run_id"], "server_id": node["server_id"]}

        def settle(self, current, node):
            calls.append(("settle", node["server_id"]))
            return {
                "fenced": True,
                "restored": True,
                "run_id": current["run_id"],
                "server_id": node["server_id"],
            }

    service.adapter = Recovery()
    result = service.stop(task["id"])
    assert calls[:2] == [("fence", "node-1"), ("fence", "node-0")]
    if failed_fence:
        assert calls[2:] == [("settle", "node-0")]
        assert result["status"] == "unknown" and not result["restored"] and lock_count(service) == 6
    else:
        assert calls[2:] == [("settle", "node-1"), ("settle", "node-0")]
        assert result["status"] == "stopped" and result["restored"] and lock_count(service) == 0


@pytest.mark.pilot_scenario("cross_node", workflow="disconnected_recovery")
@pytest.mark.parametrize("crash", [False, True], ids=["link-loss", "host-exit"])
def test_new_host_settles_nodes_that_are_never_online_together(tmp_path, monkeypatch, crash):
    from pilot_infra.distributed_service import DistributedService
    from tests.test_distributed_planning import Adapter, lock_count, preflight_fixture, tcp_plan

    class HostExit(BaseException):
        pass

    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    launcher = service.adapter = Adapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    running = service.start(task["id"], review["review_digest"])
    calls = []

    class Recovery:
        def __init__(self, offline):
            self.offline = offline

        def fence(self, current, node):
            calls.append(("fence", node["server_id"]))
            return {"fenced": True, "run_id": current["run_id"], "server_id": node["server_id"]}

        def settle(self, current, node):
            calls.append(("settle", node["server_id"]))
            if node["server_id"] == self.offline:
                if crash:
                    raise HostExit()
                raise TimeoutError("settlement acknowledgement lost")
            return {"fenced": True, "restored": True, "run_id": current["run_id"], "server_id": node["server_id"]}

    service.adapter = Recovery("node-0")
    if crash:
        with pytest.raises(HostExit):
            service.stop(task["id"])
    else:
        service.stop(task["id"])
    partial = service.get(task["id"])
    assert partial["status"] == ("stopping" if crash else "unknown")
    assert lock_count(service) == 6 and not partial["restored"]
    assert calls == [("fence", "node-1"), ("fence", "node-0"), ("settle", "node-1"), ("settle", "node-0")]
    receipts = partial["cleanup_receipts"]
    assert receipts["node-1"]["restored"] and not receipts["node-0"]["restored"]
    assert all(r["review_digest"] == review["review_digest"] and r["run_id"] == running["run_id"]
               and r["task_id"] == task["id"] for r in receipts.values())

    calls.clear()
    restarted = DistributedService(service.infra, adapter=Recovery("node-1"))
    settled = restarted.recover(task["id"])
    assert calls == [("settle", "node-0")]
    assert settled["status"] == "stopped" and settled["restored"] and lock_count(restarted) == 0
    assert settled["cleanup_receipts"]["node-1"] == receipts["node-1"]
    assert settled["cleanup_receipts"]["node-0"]["restored"] is True
    assert launcher.launched == ["node-0", "node-1"]
    restarted.adapter = None
    assert restarted.stop(task["id"]) == restarted.recover(task["id"]) == settled


@pytest.mark.parametrize("changed", ["task_id", "run_id", "server_id", "review_digest", "restored", "fenced", "legacy"])
def test_retry_rechecks_missing_ambiguous_or_foreign_cleanup_checkpoint(tmp_path, monkeypatch, changed):
    from tests.test_distributed_planning import Adapter, lock_count, preflight_fixture, tcp_plan

    class Partial(Adapter):
        def fence_and_stop(self, current, node):
            result = super().fence_and_stop(current, node)
            if node["server_id"] == "node-0":
                raise TimeoutError("node offline")
            return result

    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    service.adapter = Partial()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    service.start(task["id"], review["review_digest"])
    incomplete = service.stop(task["id"])
    assert incomplete["status"] == "unknown" and lock_count(service) == 6
    if changed == "legacy":
        incomplete.pop("cleanup_receipts")
    else:
        incomplete["cleanup_receipts"]["node-1"][changed] = "foreign"
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(incomplete), task["id"]))
    retry = service.adapter = Adapter()
    assert service.recover(task["id"])["restored"] and lock_count(service) == 0
    assert retry.stopped == ["node-1", "node-0"] and not retry.launched


def test_takeover_supersedes_a_delayed_cleanup_receipt(tmp_path, monkeypatch):
    from tests.test_distributed_planning import Adapter, lock_count, preflight_fixture, tcp_plan

    entered, release = threading.Event(), threading.Event()

    class Delayed(Adapter):
        def fence_and_stop(self, task, node):
            result = super().fence_and_stop(task, node)
            if not entered.is_set():
                entered.set()
                assert release.wait(10)
            return result

    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    adapter = service.adapter = Delayed()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    service.start(task["id"], review["review_digest"])
    with ThreadPoolExecutor(max_workers=1) as pool:
        stale = pool.submit(service.stop, task["id"])
        try:
            assert entered.wait(10)
            recovered = service.recover(task["id"])
        finally:
            release.set()
        with pytest.raises(ValueError, match="不覆盖当前状态"):
            stale.result(timeout=10)
    assert service.get(task["id"]) == recovered and recovered["restored"] and lock_count(service) == 0
    assert adapter.stopped == ["node-1", "node-1", "node-0"]


@pytest.mark.parametrize("defect", ["missing", "digest", "wrong-baseline", "remaining", "ambiguous-count"])
def test_site_restoration_keeps_sanitized_observations_and_requires_all_nodes(tmp_path, monkeypatch, defect):
    from tests.test_distributed_planning import Adapter, lock_count, preflight_fixture, tcp_plan

    counts = dict.fromkeys(["containers", "processes", "listeners", "workspaces", "leases"], 0)

    class Observed(Adapter):
        def fence_and_stop(self, current, node):
            result = super().fence_and_stop(current, node)
            if node["server_id"] == "node-0" and defect == "missing":
                return result
            result.update(submitted=True, before_sha256="a" * 64, after_sha256="a" * 64,
                          remaining=dict(counts), raw_diagnostic="private fixture text")
            if node["server_id"] == "node-0":
                if defect == "digest":
                    result["after_sha256"] = "b" * 64
                elif defect == "wrong-baseline":
                    result.update(before_sha256="b" * 64, after_sha256="b" * 64)
                elif defect == "remaining":
                    result["remaining"]["containers"] = 1
                elif defect == "ambiguous-count":
                    result["remaining"]["leases"] = False
            return result

    service, *_ = preflight_fixture(tmp_path, monkeypatch, transport="ssh")
    service.adapter = Adapter()
    task = service.create(tcp_plan())
    review = service.review(task["id"])
    running = service.start(task["id"], review["review_digest"])
    running["execution_backend"] = "pd_site_v1"
    running["site_baselines"] = dict.fromkeys(running["server_ids"], "a" * 64)
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(running), task["id"]))
    service.adapter = Observed()
    partial = service.stop(task["id"])
    assert partial["status"] == "unknown" and lock_count(service) == 6
    assert set(partial["cleanup_receipts"]) == {"node-1"}
    saved = service.get(task["id"])["cleanup_receipts"]["node-1"]
    assert saved["before_sha256"] == saved["after_sha256"] == "a" * 64
    assert saved["submitted"] is True and saved["remaining"] == counts
    assert "raw_diagnostic" not in saved

    # A persisted site receipt that lost part of its observation must be rechecked.
    partial["cleanup_receipts"]["node-1"].pop("remaining")
    with service.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(partial), task["id"]))
    defect = None
    service.adapter.stopped.clear()
    complete = service.recover(task["id"])
    assert complete["restored"] and lock_count(service) == 0
    assert service.adapter.stopped == ["node-1", "node-0"]
    assert all(receipt["remaining"] == counts for receipt in complete["cleanup_receipts"].values())
