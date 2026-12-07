"""Receipt contracts for 12 native 512-KiB writes per rank, using deterministic local buffers."""

import copy
import hashlib
from types import SimpleNamespace

import pytest

from pilot_infra.pd_transport_benchmark import (
    BYTES_PER_RANK,
    advice_for_draft,
    expected_digest,
    round_challenge,
    verify_benchmark,
)


def test_path_advice_follows_the_candidate_roles_and_exact_gpu_order():
    roles = {"prefill": {"server_id":"node-a","image_asset":"first","gpu_ids":[1,4]},
             "decode": {"server_id":"node-b","image_asset":"second","gpu_ids":[2,5]}}
    draft = SimpleNamespace(pd_transport="ssh_tcp", nodes=[SimpleNamespace(role=r, **fields) for r,fields in roles.items()])
    report = {"roles":roles, "rounds":[{"rank_count":2,"successful_ranks":0}], "bytes_per_rank":BYTES_PER_RANK,
              "run_id":"a"*32, "evidence_sha256":"b"*64,"next_check":"check_concurrent_data_path"}
    assert advice_for_draft(draft, [report])["action"] == "test_registered_peer_link"
    direct = {**report, "data_path":"peer_ssh_stdio", "next_check":"reconcile_peer_data_counters"}
    assert advice_for_draft(draft, [direct, report])["action"] == "reconcile_peer_data_counters"
    draft.nodes[1].gpu_ids = [5,2]
    assert advice_for_draft(draft, [report]) is None
    draft.nodes[1].gpu_ids = [2,5]
    draft.pd_transport = "rdma"
    assert advice_for_draft(draft, [report]) is None

RUN = "a" * 32
CHALLENGE = "b" * 32
SCOPE = {"run_id":RUN, "challenge":CHALLENGE, "worker_sha256":"c"*64, "native_sha256":"d"*64,
         "recipes":{"prefill":"e"*64, "decode":"f"*64}, "gpu_ids":{"prefill":[6,0,3], "decode":[3,1]}}


def payload_hash(nonce, role, rank):
    seed = f"pilot-state-batch-v1/{RUN}/{nonce}/{role}/{rank}".encode()
    return hashlib.sha256(hashlib.shake_256(seed).digest(12 * 512 * 1024)).hexdigest()


@pytest.fixture(scope="module")
def fixture():
    rounds = []
    for count in (1, 2):
        nonce = hashlib.sha256(f"{CHALLENGE}/{count}".encode()).hexdigest()[:32]
        rows = []
        for rank in reversed(range(count)):
            source = payload_hash(nonce, "prefill", rank)
            rows.append({"rank":rank, "source_gpu":SCOPE["gpu_ids"]["prefill"][rank],
                         "destination_gpu":SCOPE["gpu_ids"]["decode"][rank], "source_before":source,
                         "source_after":source, "destination_before":payload_hash(nonce, "decode", rank),
                         "destination_after":source, "status":0, "seconds":.23,
                         "source_exited":True, "destination_exited":True, "source_mapped":True, "destination_mapped":True})
        rounds.append({"ranks":rows})
    return {**{k:v for k,v in SCOPE.items() if k != "gpu_ids"}, "rounds":rounds}


def test_binds_all_buffers_to_unequal_physical_device_lists_and_fresh_rounds(fixture):
    receipt = verify_benchmark(fixture, **SCOPE)
    assert receipt["passed"] and receipt["bytes_per_rank"] == BYTES_PER_RANK == 6291456
    assert [r["rank_count"] for r in receipt["rounds"]] == [1, 2]
    assert receipt["rounds"][0]["challenge"] != receipt["rounds"][1]["challenge"]
    assert [r["rank"] for r in receipt["rounds"][1]["ranks"]] == [0, 1]
    assert [r["source_gpu"] for r in receipt["rounds"][1]["ranks"]] == [6, 0]
    assert [r["destination_gpu"] for r in receipt["rounds"][1]["ranks"]] == [3, 1]
    one = {**fixture, "rounds":fixture["rounds"][:1]}
    assert verify_benchmark(one, **{**SCOPE, "gpu_ids":{"prefill":[6], "decode":[3]}})["passed"]
    assert expected_digest(RUN, round_challenge(CHALLENGE, 1), "decode", 0) == one["rounds"][0]["ranks"][0]["destination_before"]


@pytest.mark.parametrize(("status","arrived"), [(0,False), (-1,True), (-1,False), (1,False)])
def test_nonzero_status_and_destination_content_are_recorded_independently(fixture, status, arrived):
    payload = copy.deepcopy(fixture)
    row = payload["rounds"][1]["ranks"][1]
    row.update(status=status, destination_after=row["source_before"] if arrived else "0"*64)
    result = verify_benchmark(payload, **SCOPE)
    assert result["passed"] is False and result["rounds"][0]["passed"] is True
    assert result["rounds"][1]["successful_ranks"] == 1
    output = result["rounds"][1]["ranks"][0]
    assert output["destination_matches_source"] is arrived and output["status"] == status


@pytest.mark.parametrize("fault", ["replay", "wrong_run", "wrong_worker", "native_changed", "foreign_recipe",
                                   "round_replay", "duplicate_rank", "missing_rank", "wrong_rank_gpu",
                                   "wrong_src", "changed_src", "wrong_dst", "unknown_digest", "raw_pointer",
                                   "helper_unmapped", "helper_leaked", "bool_gpu", "bool_status",
                                   "bad_duration", "infinite_duration", "oversized_scope", "shared_gpu"])
def test_rejects_unbound_or_incomplete_measurement(fixture, fault):
    payload = copy.deepcopy(fixture)
    scope = copy.deepcopy(SCOPE)
    row = payload["rounds"][0]["ranks"][0]
    if fault in {"replay", "wrong_run", "wrong_worker", "native_changed"}:
        field = {"replay":"challenge", "wrong_run":"run_id", "wrong_worker":"worker_sha256", "native_changed":"native_sha256"}[fault]
        payload[field] = "0" * len(payload[field])
    elif fault == "foreign_recipe":
        payload["recipes"]["prefill"] = "0"*64
    elif fault == "round_replay":
        payload["rounds"][1]["ranks"][1] = row
    elif fault == "duplicate_rank":
        payload["rounds"][1]["ranks"][0] = payload["rounds"][1]["ranks"][1]
    elif fault == "missing_rank":
        payload["rounds"][1]["ranks"].pop()
    elif fault == "oversized_scope":
        scope["gpu_ids"]["prefill"] = list(range(9))
    elif fault == "shared_gpu":
        scope["gpu_ids"]["decode"] = [3,3]
    else:
        field, value = {"wrong_rank_gpu":("source_gpu",5), "wrong_src":("source_before","0"*64),
                        "changed_src":("source_after","0"*64), "wrong_dst":("destination_before",row["source_before"]),
                        "unknown_digest":("destination_after","x"*64), "raw_pointer":("address",128),
                        "helper_unmapped":("destination_mapped",False), "helper_leaked":("source_exited",False),
                        "bool_gpu":("destination_gpu",True), "bool_status":("status",False),
                        "bad_duration":("seconds",-1), "infinite_duration":("seconds",float("inf"))}[fault]
        row[field] = value
    with pytest.raises(ValueError):
        verify_benchmark(payload, **scope)
