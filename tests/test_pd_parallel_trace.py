import copy
import json
from types import SimpleNamespace

import pytest

from pilot_infra.pd_parallel_trace import correlate_parallel_observation
from pilot_infra.pd_trace_sglang import IDENTITY_SOURCE


def lines(events):
    return ["PILOT_PD_EVENT=" + json.dumps(event) for event in events]


def fixture():
    marker, room = "a" * 32, 42
    groups = [{"attention_dp_rank": i, "logical_gpus": [i]} for i in range(8)]
    prefill = [
        {"event": "route", "marker": marker, "room": room},
        {
            "event": "prefill_binding",
            "rid": "prefill-id",
            "room": room,
            "rank": 5,
            "logical_gpu": 5,
            "attention_dp_rank": 5,
            "fake": False,
        },
        {
            "event": "kv_result",
            "room": room,
            "rank": 0,
            "logical_gpu": 5,
            "attention_dp_rank": 5,
            "bytes": 512,
            "return_code": 0,
            "final": True,
        },
        {
            "event": "extra_started",
            "room": room,
            "rank": 0,
            "logical_gpu": 5,
            "attention_dp_rank": 5,
        },
        {
            "event": "extra_result",
            "room": room,
            "rank": 0,
            "logical_gpu": 5,
            "attention_dp_rank": 5,
            "return_code": 0,
        },
        {"event": "aux_started", "room": room, "rank": 0, "logical_gpu": 5, "attention_dp_rank": 5},
        {
            "event": "aux_result",
            "room": room,
            "rank": 0,
            "logical_gpu": 5,
            "attention_dp_rank": 5,
            "return_code": 0,
        },
    ]
    decode = [
        {"event": "route", "marker": marker, "room": room},
        {
            "event": "decode_commit",
            "rid": "decode-id",
            "room": room,
            "rank": 7,
            "logical_gpu": 7,
            "attention_dp_rank": 7,
            "fake": False,
            "metadata_valid": True,
        },
    ]
    return {"probe_id": marker, "status": 200, "output": "OK"}, prefill, decode, groups


def correlate(probe, prefill, decode, groups, *, required=True):
    return correlate_parallel_observation(
        probe,
        lines(prefill),
        lines(decode),
        prefill_groups=groups,
        decode_groups=groups,
        required_extra_state=required,
    )


def test_attention_tp_rank_does_not_identify_gpu_across_dp_groups():
    namespace = {}
    exec(IDENTITY_SOURCE, namespace)
    identify = namespace["_pilot_pd_identity"]
    rows = [
        identify(
            SimpleNamespace(
                kv_args=SimpleNamespace(gpu_id=gpu, engine_rank=0, system_dp_rank=None),
                attn_dp_rank=gpu,
            )
        )
        for gpu in (5, 7)
    ]
    assert [row["logical_gpu"] for row in rows] == [5, 7]
    assert [row["attention_dp_rank"] for row in rows] == [5, 7]
    assert [row["engine_rank"] for row in rows] == [0, 0]


@pytest.mark.pilot_scenario("cross_node", workflow="internal_dp_request")
def test_one_request_correlates_only_its_two_dp_groups():
    probe, prefill, decode, groups = fixture()
    result = correlate(probe, prefill, decode, groups)
    assert result["status"] == "correlated_observation"
    assert result["participants"] == {
        "prefill": {"attention_dp_rank": 5, "logical_gpus": [5]},
        "decode": {"attention_dp_rank": 7, "logical_gpus": [7]},
    }
    assert result["extra_state_returns"] == result["aux_returns"] == "observed_success"
    assert result["production_acceptance"] is False
    assert result["provenance"] == "in_process_exploratory_logs"


@pytest.mark.parametrize("side", ["prefill", "decode"])
@pytest.mark.parametrize("marker", [None, "b" * 32])
def test_shared_room_cannot_identify_the_probe(side, marker):
    probe, prefill, decode, groups = fixture()
    competing = {"event": "route", "marker": marker, "room": 43}
    (prefill if side == "prefill" else decode).append(competing)
    assert correlate(probe, prefill, decode, groups)["status"] == "correlated_observation"
    competing["room"] = 42
    result = correlate(probe, prefill, decode, groups)
    assert result["status"] == "incomplete" and not result["route_correlated"]


@pytest.mark.parametrize(
    "defect",
    [
        "missing_binding",
        "duplicate_binding",
        "wrong_device",
        "wrong_dp",
        "boolean_dp",
        "missing_transfer",
        "failed_transfer",
        "missing_final",
        "wrong_room",
        "fake_decode",
        "bad_metadata",
        "missing_commit",
        "unknown_extra",
        "failed_extra",
        "missing_aux",
        "failed_aux",
        "http",
    ],
)
def test_partial_or_inconsistent_observations_are_never_correlated(defect):
    probe, prefill, decode, groups = fixture()
    if defect == "missing_binding":
        prefill.pop(1)
    elif defect == "duplicate_binding":
        prefill.append(copy.deepcopy(prefill[1]))
    elif defect == "wrong_device":
        prefill[2]["logical_gpu"] = 6
    elif defect == "wrong_dp":
        prefill[2]["attention_dp_rank"] = 6
    elif defect == "boolean_dp":
        prefill[2]["attention_dp_rank"] = True
    elif defect == "missing_transfer":
        prefill.pop(2)
    elif defect == "failed_transfer":
        prefill[2]["return_code"] = 1
    elif defect == "missing_final":
        prefill[2]["final"] = False
    elif defect == "wrong_room":
        decode[0]["room"] += 1
    elif defect == "fake_decode":
        decode[1]["fake"] = True
    elif defect == "bad_metadata":
        decode[1]["metadata_valid"] = False
    elif defect == "missing_commit":
        decode.pop(1)
    elif defect == "unknown_extra":
        prefill[4]["return_code"] = None
    elif defect == "failed_extra":
        prefill[4]["return_code"] = 1
    elif defect == "missing_aux":
        prefill.pop(6)
    elif defect == "failed_aux":
        prefill[6]["return_code"] = 1
    elif defect == "http":
        probe["status"] = 500
    result = correlate(probe, prefill, decode, groups)
    assert result["status"] == "incomplete" and result["production_acceptance"] is False


def test_missing_extra_is_distinct_from_observed_success():
    probe, prefill, decode, groups = fixture()
    prefill = [event for event in prefill if not event["event"].startswith("extra_")]
    assert correlate(probe, prefill, decode, groups)["status"] == "incomplete"
    result = correlate(probe, prefill, decode, groups, required=False)
    assert (
        result["status"] == "correlated_observation"
        and result["extra_state_returns"] == "unobserved"
    )
    assert result["production_acceptance"] is False


@pytest.mark.parametrize("change", ["duplicate_gpu", "missing_dp", "boolean_gpu", "uneven"])
def test_device_partition_must_be_explicit_and_consistent(change):
    probe, prefill, decode, groups = fixture()
    if change == "duplicate_gpu":
        groups[1]["logical_gpus"] = [0]
    elif change == "missing_dp":
        groups.pop(3)
    elif change == "boolean_gpu":
        groups[1]["logical_gpus"] = [True]
    elif change == "uneven":
        groups = [
            {"attention_dp_rank": 0, "logical_gpus": [0]},
            {"attention_dp_rank": 1, "logical_gpus": [1, 2]},
        ]
    with pytest.raises(ValueError):
        correlate(probe, prefill, decode, groups)


def parallel_receipts(*, transport="ssh_tcp"):
    from pilot_infra.store import digest
    from tests.test_distributed_planning import _fixture_pd_manifest, simulated_evidence, tcp_plan
    from tests.test_pd_runtime_recipe import runtime_plan

    plan = {**runtime_plan(), "pd_transport": transport}
    if transport == "ssh_tcp":
        tcp_plan(plan)
    plan["pd_parallel"].update(dp_size=2, ep_size=2)
    plan_hash = digest(plan)
    rows = []
    for i, node in enumerate(plan["nodes"]):
        groups = [{"attention_dp_rank": dp, "logical_gpus": list(range(dp, 8, 2))} for dp in (0, 1)]
        binding = {"node_identity": str(i) * 64, "image_digest": "sha256:" + "a" * 64,
                   "model_digest": "f" * 64, "executor_epoch": "e" * 32}
        row = {**binding, "server_id": node["server_id"], "pd_device_partition": {
            "schema_version": 1, "inspection_complete": True, "role": node["role"], "plan_digest": plan_hash,
            "physical_gpu_ids": list(node["gpu_ids"]), "groups": groups, **binding}}
        if node["role"] == "prefill":
            row["pd_state_manifest"] = _fixture_pd_manifest(node, row)
            for rank in row["pd_state_manifest"]["ranks"]:
                rank["required_types"] = ["MAMBA"]
        rows.append(row)
    scope = {"nodes": rows, "plan_digest": plan_hash}
    task = {"plan": plan, "plan_digest": plan_hash, "review": {"scope": scope, "digest": digest(scope)},
            "run_id": "a" * 32, "acceptance_probe_id": "d" * 32}
    evidence = simulated_evidence(task)
    transfer = evidence["kv_transfer"]
    for i, (route, field) in enumerate(zip(transfer["route_evidence"], ("source_evidence", "destination_evidence"), strict=True)):
        group = 1 - i
        route.update(attention_dp_rank=group, room_request_markers=[task["acceptance_probe_id"]])
        selected = [r for r in transfer[field] if r["rank"] % 2 == group]
        for row in selected:
            row["attention_dp_rank"] = group
            if field == "source_evidence":
                ok = {"bytes": 64, "return_code": 0, "complete": True, "fake": False, "skipped": False}
                row["auxiliary_transfer"] = ok
                row["additional_state"] = {"inspection_complete": True, "required_types": ["MAMBA"],
                                           "transfers": [{**ok, "type": "MAMBA"}]}
        transfer[field] = selected
    return task, evidence


def test_independent_parallel_receipt_contract_accepts_the_dispatched_groups_only():
    from pilot_infra.pd_evidence import PDEvidenceAccumulator

    task, evidence = parallel_receipts()
    received = PDEvidenceAccumulator(task)
    for key, kind in (("destination_evidence", "destination"), ("source_evidence", "source"), ("route_evidence", "route")):
        for row in evidence["kv_transfer"][key]:
            received.add(kind, row)
    received.add("http", evidence["http"])
    assert received.finish() == evidence


@pytest.mark.parametrize("defect", ["missing_participant", "wrong_group", "foreign_gpu", "partial_state", "aux_failed",
                                    "missing_commit", "different_room", "shared_room", "stale_layout", "reordered_mapping",
                                    "wrong_epoch", "partial_partition", "unknown_partition", "boolean_dp"])
def test_parallel_receipt_contract_rejects_unbound_or_incomplete_draft(defect):
    from pilot_infra.distributed_service import DistributedService
    from pilot_infra.store import digest

    task, evidence = parallel_receipts()
    transfer = evidence["kv_transfer"]
    source, destination = transfer["source_evidence"], transfer["destination_evidence"]
    scope = task["review"]["scope"]
    layout = scope["nodes"][0]["pd_device_partition"]
    if defect == "missing_participant":
        source.pop()
    elif defect == "wrong_group":
        transfer["route_evidence"][0]["attention_dp_rank"] = 0
    elif defect == "foreign_gpu":
        source[0]["gpu_id"] = 0
    elif defect == "partial_state":
        source[0]["additional_state"]["transfers"] = []
    elif defect == "aux_failed":
        source[0]["auxiliary_transfer"]["return_code"] = 1
    elif defect == "missing_commit":
        destination[0]["status"] = "pending"
    elif defect == "different_room":
        destination[0]["bootstrap_room"] += 1
    elif defect == "shared_room":
        transfer["route_evidence"][0]["room_request_markers"].append(None)
    elif defect == "stale_layout":
        layout["plan_digest"] = "b" * 64
    elif defect == "reordered_mapping":
        layout["physical_gpu_ids"].reverse()
    elif defect == "wrong_epoch":
        layout["executor_epoch"] = "0" * 32
    elif defect == "partial_partition":
        layout["groups"][1]["logical_gpus"].pop()
    elif defect == "unknown_partition":
        scope["nodes"][1].pop("pd_device_partition")
    elif defect == "boolean_dp":
        source[0]["attention_dp_rank"] = True
    # Keep all review digests internally consistent so the actual defect is exercised.
    new_digest = digest(scope)
    task["review"]["digest"] = evidence["review_digest"] = new_digest
    for record in transfer["route_evidence"] + source + destination:
        record["review_digest"] = new_digest
    assert not DistributedService.verified_evidence(task, evidence)
