import copy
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
    from tests.test_distributed_planning import Adapter, lock_count, plan, preflight_fixture

    service, *_ = preflight_fixture(tmp_path, monkeypatch)
    service.adapter = Adapter()
    task = service.create(plan())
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
