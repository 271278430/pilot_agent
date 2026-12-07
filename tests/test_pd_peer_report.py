"""Exercise paired byte accounting, review identity and retention after incomplete transport measurements."""

import copy
import json
import time
from types import SimpleNamespace

import pytest

from pilot_infra.distributed_service import DistributedService
from pilot_infra.pd_peer_report import (
    PeerPathReport,
    collect_final_counters,
    path_observation,
    reconcile,
)
from pilot_infra.store import InfraStore


@pytest.fixture
def scope(tmp_path):
    store = InfraStore(tmp_path)
    DistributedService(SimpleNamespace(root=tmp_path, store=store))
    report = PeerPathReport(
        store,
        "a" * 32,
        run_id="b" * 32,
        deadline=int(time.time() + 60),
        recipes={"prefill": "7" * 64, "decode": "8" * 64},
    )
    report.challenges = ("1" * 32, "2" * 32)
    with store.db() as db:
        db.execute(
            "INSERT INTO pd_rehearsal_runs VALUES(?,?,?)", (report.run_id, report.task_id, "{}")
        )
    return report


def admit(scope, challenge):
    checksum = scope.review(challenge, {"prefill": "5" * 64, "decode": "6" * 64})
    with scope.store.db() as db:
        review = json.loads(
            db.execute(
                "SELECT review FROM pd_peer_paths WHERE challenge=?", (challenge,)
            ).fetchone()[0]
        )
    pair = {}
    for sent, received, role, peer in (
        (8000, 96, "prefill", "decode"),
        (96, 8000, "decode", "prefill"),
    ):
        pair[role] = {
            "schema": 1,
            "data_path": "peer_ssh_stdio",
            "run_id": scope.run_id,
            "challenge": challenge,
            "role": role,
            "recipe_sha256": scope.recipes[role],
            "peer_recipe_sha256": scope.recipes[peer],
            "review_sha256": checksum,
            "deadline": scope.deadline,
            "closed": True,
            "streams_opened": 1,
            "streams_completed": 1,
            "streams_aborted": 0,
            "active_streams": 0,
            "bytes_sent": sent,
            "bytes_received": received,
        }
    return review, pair


def read(scope):
    with scope.store.db() as db:
        saved = json.loads(
            db.execute(
                "SELECT receipt FROM pd_rehearsal_runs WHERE id=?", (scope.run_id,)
            ).fetchone()[0]
        )
        return path_observation(
            db,
            {**saved, "task_id": scope.task_id, "run_id": scope.run_id, "deadline": scope.deadline},
            scope.recipes,
        )


def test_independent_rounds_are_bound_before_traffic_and_rechecked_on_read(scope):
    a, b = scope.challenges
    with pytest.raises(ValueError):
        admit(scope, b)
    with pytest.raises(ValueError):
        admit(scope, "3" * 32)
    first = admit(scope, a)[1]
    assert read(scope)["rounds"][0]["state"] == "awaiting_final_counters"
    second = admit(scope, b)[1]
    assert not scope.finish(
        [first]
    )  # Retain the single-rank control even when the next round fails.
    with collect_final_counters(scope, lambda: [first, second]):
        pass
    archived = read(scope)
    assert archived["collection"] == "finished" and all(
        r["clean_completion"] for r in archived["rounds"]
    )
    assert [r["challenge"] for r in archived["rounds"]] == [a, b]
    changed = copy.deepcopy(first)
    changed["prefill"]["bytes_sent"] -= 1
    with pytest.raises(ValueError, match="already"):
        scope.finish([changed])
    with scope.store.db() as db:
        db.execute(
            """UPDATE pd_peer_paths SET final=json_set(final,'$.receipts.prefill.bytes_sent',99)
                      WHERE challenge=?""",
            (a,),
        )
    assert read(scope) == {"collection": "integrity_unconfirmed", "rounds": []}


@pytest.mark.parametrize(
    "field,value",
    [
        ("recipe_sha256", "9" * 64),
        ("peer_recipe_sha256", "9" * 64),
        ("review_sha256", "9" * 64),
        ("run_id", "0" * 32),
        ("challenge", "0" * 32),
        ("deadline", True),
        ("bytes_sent", True),
        ("bytes_received", -1),
        ("streams_opened", 5),
        ("active_streams", 1),
        ("role", "decode"),
    ],
)
def test_role_receipts_cannot_be_replayed_across_scopes(scope, field, value):
    review, pair = admit(scope, scope.challenges[0])
    pair["prefill"][field] = value
    with pytest.raises(ValueError):
        reconcile(review, pair)


def test_incomplete_receipts_do_not_replace_model_outcome(scope):
    review, pair = admit(scope, scope.challenges[0])
    pair["decode"]["bytes_received"] = 0
    row = reconcile(review, pair)
    assert not row["bytes_reconciled"] and not row["clean_completion"]
    pair["decode"]["bytes_received"] = pair["prefill"]["bytes_sent"]
    pair["decode"]["streams_completed"] = 0
    pair["decode"]["streams_aborted"] = 1
    assert (
        reconcile(review, pair)["bytes_reconciled"]
        and not reconcile(review, pair)["clean_completion"]
    )

    def lost():
        raise TimeoutError()

    with pytest.raises(RuntimeError, match="engine failure"), collect_final_counters(scope, lost):
        raise RuntimeError("engine failure")
    observed = read(scope)
    assert (
        observed["collection"] == "incomplete"
        and observed["collection_issue"] == "timed_out"
        and observed["rounds"][0]["state"] == "awaiting_final_counters"
    )


def test_live_persistent_connections_never_become_final_cleanup_receipts(scope):
    scope.challenges = (scope.challenges[0],)
    review, pair = admit(scope, scope.challenges[0])
    for row in pair.values():
        row.update(closed=False, streams_opened=32, active_streams=32, streams_completed=0)
    assert reconcile(review, pair)["bytes_reconciled"]
    with collect_final_counters(scope, lambda: pair):
        pass
    assert read(scope)["collection_issue"] == "receipt_rejected"
    assert read(scope)["rounds"][0]["state"] == "awaiting_final_counters"
    for row in pair.values():
        row.update(closed=True, active_streams=0, streams_aborted=32)
    with collect_final_counters(scope, lambda: pair):
        pass
    final = read(scope)
    assert final["collection"] == "finished" and final["rounds"][0]["bytes_reconciled"]
    assert not final["rounds"][0]["clean_completion"]


@pytest.mark.parametrize("received,state", [(300, "reconciled"), (290, "unreconciled")])
def test_probe_window_uses_counter_deltas_and_requires_the_same_owner_request(
    scope, received, state
):
    from pilot_infra.pd_peer_report import sample_request_window

    probe = scope.challenges[0]
    scope.challenges = (probe,)
    _, pair = admit(scope, probe)
    for role in pair:
        pair[role]["closed"] = False
    after = copy.deepcopy(pair)
    after["prefill"]["bytes_sent"] += 300
    after["decode"]["bytes_received"] += received
    sample_request_window(scope, probe, "before", lambda: pair)
    sample_request_window(scope, probe, "after", lambda: after)
    stages = [
        {"stage": stage, "probe_id": probe}
        for stage in ("send_probe", "probe_dispatched", "generation_observed")
    ]
    history = {
        "task_id": scope.task_id,
        "run_id": scope.run_id,
        "execution_mode": "disaggregated_pair",
        "deadline": scope.deadline,
        "stages": stages,
    }
    with scope.store.db() as db:
        window = path_observation(db, history, scope.recipes)["request_window"]
        assert window["state"] == state
        assert window["endpoints"]["prefill"] == {"bytes_sent": 300, "bytes_received": 0}
        stages[-1]["probe_id"] = "c" * 32
        assert (
            path_observation(db, history, scope.recipes)["request_window"]["state"] == "incomplete"
        )
