"""PD acceptance needs per-rank device evidence, not just a successful reply."""

import copy

import pytest

from pilot_infra.distributed_service import DistributedService
from pilot_infra.pd_evidence import PDEvidenceAccumulator
from pilot_infra.store import digest


def evidence_fixture():
    nodes = [{"role": "prefill", "server_id": "p", "gpu_ids": [1, 3]},
             {"role": "decode", "server_id": "d", "gpu_ids": [4, 6]}]
    reviewed = [{"server_id": n["server_id"], "node_identity": str(i) * 64,
                 "model_digest": "f" * 64, "image_digest": "sha256:" + "a" * 64}
                for i, n in enumerate(nodes)]
    reviewed[0]["pd_state_manifest"] = {
        "schema_version": 1, "inspection_complete": True, "node_identity": reviewed[0]["node_identity"],
        "model_digest": reviewed[0]["model_digest"], "image_digest": reviewed[0]["image_digest"],
        "ranks": [{"rank": rank, "gpu_id": gpu, "required_types": []}
                  for rank, gpu in enumerate(nodes[0]["gpu_ids"])],
    }
    plan = {"mode": "sglang_pd", "pd_transport": "ssh_tcp", "served_model_name": "model", "nodes": nodes}
    plan_digest = digest(plan)
    scope = {"nodes": reviewed, "plan_digest": plan_digest}
    task = {"run_id": "a" * 32, "acceptance_probe_id": "c" * 32,
            "review": {"digest": digest(scope), "scope": scope},
            "plan": plan, "plan_digest": plan_digest}
    evidence = {"passed": True, "run_id": task["run_id"], "review_digest": task["review"]["digest"],
                "http": {"status": 200, "model": "model", "output": "ok", "request_id": "c" * 32,
                         "path": "/v1/chat/completions"}}
    transfer = {"backend": "mooncake", "request_id": "c" * 32, "route_evidence": []}
    for i, node in enumerate(nodes):
        common = {"run_id": task["run_id"], "review_digest": task["review"]["digest"],
                  "server_id": node["server_id"], "node_identity": str(i) * 64, "bootstrap_room": 123}
        transfer["route_evidence"].append({**common, "role": node["role"], "marker_source": "user",
                                           "observed_marker": "c" * 32, "path": "/v1/chat/completions"})
        records = []
        for rank, gpu in enumerate(node["gpu_ids"]):
            record = {**common, "request_id": "c" * 32, "engine_request_id": "engine-" + node["role"],
                      "rank": rank, "gpu_id": gpu, "transfer_kind": "kv"}
            if node["role"] == "prefill":
                record.update(bytes=8, return_code=0, complete=True,
                              chunks=[{"index": 0, "bytes": 8, "return_code": 0,
                                       "skipped": False, "fake": False, "final": True}],
                              additional_state={"inspection_complete": True, "required_types": [], "transfers": []})
            else:
                record.update(status="committed", metadata_valid=True, fake=False, aborted=False)
            records.append(record)
        transfer["source_evidence" if node["role"] == "prefill" else "destination_evidence"] = records
    evidence["kv_transfer"] = transfer
    return task, evidence


def bind_review(task, proof):
    task["review"]["digest"] = digest(task["review"]["scope"])
    proof["review_digest"] = task["review"]["digest"]
    transfer = proof["kv_transfer"]
    for field in ("route_evidence", "source_evidence", "destination_evidence"):
        for record in transfer[field]:
            record["review_digest"] = task["review"]["digest"]


@pytest.mark.parametrize("side", ["source_evidence", "destination_evidence"])
@pytest.mark.parametrize("defect", ["missing", "other", "duplicate", "boolean"])
def test_each_rank_must_match_the_reviewed_physical_gpu(side, defect):
    task, evidence = evidence_fixture()
    assert DistributedService.verified_evidence(task, evidence)
    changed = copy.deepcopy(evidence)
    records = changed["kv_transfer"][side]
    if defect == "missing":
        records[0].pop("gpu_id")
    elif defect == "other":
        records[0]["gpu_id"] = 99
    elif defect == "duplicate":
        records[0]["gpu_id"] = records[1]["gpu_id"]
    else:
        records[0]["gpu_id"] = True
    assert not DistributedService.verified_evidence(task, changed)


def test_accumulator_accepts_interleaved_observations_only_when_complete():
    task, proof = evidence_fixture()
    accumulator = PDEvidenceAccumulator(task)
    transfer = proof["kv_transfer"]
    accumulator.add("destination", transfer["destination_evidence"][1])
    accumulator.add("route", transfer["route_evidence"][0])
    with pytest.raises(ValueError, match="incomplete"):
        accumulator.finish()
    accumulator.add("source", transfer["source_evidence"][0])
    accumulator.add("http", proof["http"])
    accumulator.add("route", transfer["route_evidence"][1])
    accumulator.add("destination", transfer["destination_evidence"][0])
    accumulator.add("source", transfer["source_evidence"][1])
    assert DistributedService.verified_evidence(task, accumulator.finish())


def test_accumulator_rejects_replays_and_never_consumes_the_bad_record():
    task, proof = evidence_fixture()
    accumulator = PDEvidenceAccumulator(task)
    source = proof["kv_transfer"]["source_evidence"][0]
    foreign = {**source, "run_id": "f" * 32}
    with pytest.raises(ValueError, match="another run"):
        accumulator.add("source", foreign)
    accumulator.add("source", source)
    with pytest.raises(ValueError, match="Duplicate"):
        accumulator.add("source", source)
    with pytest.raises(ValueError, match="bounded JSON"):
        accumulator.add("http", {"request_id": "c" * 32, "metric": float("nan")})
    assert accumulator.count == 1


@pytest.mark.parametrize("defect", ["missing", "not_inspected", "missing_transfer", "failed", "skipped",
                                   "fake", "wrong_type", "zero_bytes", "boolean_return", "duplicate_type"])
def test_hybrid_model_requires_all_observed_extra_state_transfers(defect):
    task, proof = evidence_fixture()
    records = proof["kv_transfer"]["source_evidence"]
    for row in task["review"]["scope"]["nodes"][0]["pd_state_manifest"]["ranks"]:
        row["required_types"] = ["MAMBA", "SWA"]
    bind_review(task, proof)
    for record in records:
        record["additional_state"] = {
            "inspection_complete": True, "required_types": ["MAMBA", "SWA"],
            "transfers": [
                {"type": name, "bytes": 16, "return_code": 0, "complete": True,
                 "skipped": False, "fake": False}
                for name in ("MAMBA", "SWA")
            ],
        }
    assert DistributedService.verified_evidence(task, proof)
    state = records[0]["additional_state"]
    if defect == "missing":
        records[0].pop("additional_state")
    elif defect == "not_inspected":
        state["inspection_complete"] = False
    elif defect == "missing_transfer":
        state["transfers"].pop()
    elif defect == "failed":
        state["transfers"][0]["return_code"] = 1
    elif defect == "skipped":
        state["transfers"][0]["skipped"] = True
    elif defect == "fake":
        state["transfers"][0]["fake"] = True
    elif defect == "wrong_type":
        state["transfers"][0]["type"] = "other"
    elif defect == "zero_bytes":
        state["transfers"][0]["bytes"] = 0
    elif defect == "boolean_return":
        state["transfers"][0]["return_code"] = False
    else:
        state["required_types"].append("MAMBA")
    assert not DistributedService.verified_evidence(task, proof)


def test_reviewed_state_inventory_is_independent_per_rank():
    task, proof = evidence_fixture()
    rows = task["review"]["scope"]["nodes"][0]["pd_state_manifest"]["ranks"]
    rows[0]["required_types"] = ["MAMBA"]
    rows[1]["required_types"] = ["SWA"]
    bind_review(task, proof)
    source = proof["kv_transfer"]["source_evidence"]
    for record, kind in zip(source, ("MAMBA", "SWA"), strict=True):
        record["additional_state"] = {
            "inspection_complete": True, "required_types": [kind],
            "transfers": [{"type": kind, "bytes": 16, "return_code": 0,
                           "complete": True, "skipped": False, "fake": False}],
        }
    assert DistributedService.verified_evidence(task, proof)
    # A collector cannot suppress a reviewed requirement by reporting nothing.
    source[0]["additional_state"] = {"inspection_complete": True, "required_types": [], "transfers": []}
    assert not DistributedService.verified_evidence(task, proof)


@pytest.mark.parametrize("defect", ["missing", "incomplete", "model", "image", "identity", "missing_rank",
                                   "duplicate_rank", "wrong_gpu", "boolean_rank", "unknown_types"])
def test_missing_or_unbound_reviewed_inventory_cannot_accept(defect):
    task, proof = evidence_fixture()
    reviewed = task["review"]["scope"]["nodes"][0]
    manifest = reviewed["pd_state_manifest"]
    if defect == "missing":
        reviewed["pd_state_manifest"] = None
    elif defect == "incomplete":
        manifest["inspection_complete"] = False
    elif defect in ("model", "image", "identity"):
        manifest[{"model": "model_digest", "image": "image_digest", "identity": "node_identity"}[defect]] = "bad"
    elif defect == "missing_rank":
        manifest["ranks"].pop()
    elif defect == "duplicate_rank":
        manifest["ranks"][1] = copy.deepcopy(manifest["ranks"][0])
    elif defect == "wrong_gpu":
        manifest["ranks"][0]["gpu_id"] = 99
    elif defect == "boolean_rank":
        manifest["ranks"][0]["rank"] = False
    else:
        manifest["ranks"][0]["required_types"] = None
    bind_review(task, proof)
    assert not DistributedService.verified_evidence(task, proof)


def test_review_content_cannot_change_under_the_same_digest():
    task, proof = evidence_fixture()
    task["review"]["scope"]["nodes"][0]["pd_state_manifest"]["ranks"][0]["required_types"] = ["MAMBA"]
    assert not DistributedService.verified_evidence(task, proof)


def test_plan_cannot_change_under_the_reviewed_digest():
    task, proof = evidence_fixture()
    task["plan"]["nodes"][1]["gpu_ids"][0] = 42
    proof["kv_transfer"]["destination_evidence"][0]["gpu_id"] = 42
    assert not DistributedService.verified_evidence(task, proof)
