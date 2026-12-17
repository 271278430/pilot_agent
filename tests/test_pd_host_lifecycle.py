"""Owner Host review, admission and restart with two simulated PD site endpoints."""

import base64
import copy
import hashlib
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from pilot_host.bridge import HostDomain
from pilot_host.business_cli import main as business
from pilot_infra.asset_service import AssetService
from pilot_infra.distributed_service import DistributedService
from pilot_infra.fleet_transport import FleetTransport
from pilot_infra.pd_site_probe import encode_generation, generation_body, generation_protocol
from pilot_infra.resource_registry import ResourceRegistry
from tests.test_distributed_planning import lock_count, preflight_fixture
from tests.test_distributed_planning import tcp_plan as plan
from tests.test_pd_site_adapter import Site, extend_with_tcp_observations, write_config


def prepare_host_site(tmp_path, monkeypatch):
    data, servers, *_ = preflight_fixture(tmp_path, monkeypatch, simulated_state_inspector=False)
    runtime = Site()
    for server in servers.values():
        data.assets.executor(server["id"])["server_id"] = server["id"]
        server["connection"] = {"transport": "ssh", "jumps": [], "target": {
            "host": "fixture.invalid", "port": 22, "username": "pilot",
            "auth": "agent", "fingerprint": "SHA256:" + "a" * 43,
        }}
    site_path = write_config(tmp_path, {key: {"control_uid": 101, "observer_uid": 102} for key in servers})
    # Only the registered observations, assets and SSH exchange are simulated.
    # Each Host action creates its own service and loads the actual site configuration.
    local_preflight = data.preflight
    monkeypatch.setattr(DistributedService, "preflight", lambda self, query: local_preflight(query))
    registered, executor = ResourceRegistry.get, AssetService.executor
    monkeypatch.setattr(ResourceRegistry, "get", lambda self, key: servers[key] if key in servers else registered(self, key))
    monkeypatch.setattr(AssetService, "executor", lambda self, key, cleanup=False:
                        data.assets.executor(key) if key in servers else executor(self, key, cleanup=cleanup))

    def exchange(self, server, command, arguments, timeout):
        request = arguments["request"]
        if request["action"] in {"launch", "probe", "collect"}:
            runtime.task = data.get(request["scope"]["task_id"])
        return runtime.observe_files(server, command, arguments, timeout)

    monkeypatch.setattr(FleetTransport, "observe_files", exchange)
    def call(action, **payload):
        return HostDomain(tmp_path).call("infra-distributed-" + action, role="owner", arguments=payload)
    return call, data, runtime, site_path


@pytest.fixture
def host_site(tmp_path, monkeypatch):
    return prepare_host_site(tmp_path, monkeypatch)


def test_owner_rotate_after_admission_requires_new_review_before_claiming_either_node(host_site):
    call, domain, runtime, _ = host_site
    task = call("create", **plan())
    review = call("review", task_id=task["id"])
    def rotate_after_last_admission(action, reply):
        if action == "admit" and reply["scope"]["role"] == "decode":
            entry = call("site-registration", server_id="node-1")
            call("site-save", server_id="node-1", server_revision=entry["server_revision"], expected_version=entry["version"],
                 control_uid=301, observer_uid=302)
    runtime.mutate = rotate_after_last_admission
    with pytest.raises(ValueError, match="站点登记已变化"):
        call("start", task_id=task["id"], expected_digest=review["review_digest"])
    assert lock_count(domain) == 0 and not any(action == "launch" for _, action, _ in runtime.calls)
    assert not domain.get(task["id"]).get("run_id")


def test_owner_reviews_both_nodes_and_reopens_the_original_run(host_site):
    call, data, runtime, path = host_site
    draft = call("create", **plan())
    task_id = draft["id"]
    assert not call("preflight", **draft["plan"])["ready_for_execution"]
    assert not runtime.calls
    reviewed = call("review", task_id=task_id)
    assert reviewed["preflight"]["ready_for_execution"] and not reviewed["preflight"]["execution_blockers"]
    assert [(row["role"], row["inventory"], row["admission"]) for row in reviewed["preflight"]["site_checks"]] == [
        ("prefill", "verified", "verified"), ("decode", "verified", "verified")]
    assert reviewed["task"]["review"]["scope"]["auxiliary_transport"] == "tcp"
    assert all("pd_site_binding" in row for row in reviewed["task"]["review"]["scope"]["nodes"])
    assert [action for _, action, _ in runtime.calls] == ["inventory", "inventory", "admit", "admit"]
    payload = {"task_id": task_id, "expected_digest": reviewed["review_digest"]}
    running = call("start", **payload)
    assert running["status"] == "running" and running["execution_backend"] == "pd_site_v1"
    assert running["evidence"]["http"]["request_id"] == running["acceptance_probe_id"]
    assert all(components["engine"]["state"] == "ready" for components in running["site_readiness"].values())
    assert set(running["site_baselines"]) == {"node-0", "node-1"}
    assert "last_site_review" not in running and "last_site_review" not in call("inspect", task_id=task_id)
    actions = [action for _, action, _ in runtime.calls]
    assert actions.index("launch") > max(index for index, action in enumerate(actions) if action == "baseline")
    assert lock_count(data) == 6
    with pytest.raises(ValueError):
        call("start", **payload)
    assert sum(action == "launch" for _, action, _ in runtime.calls) == 2
    original = path.read_bytes()
    path.unlink()
    with pytest.raises(ValueError, match="原运行"):
        call("stop", task_id=task_id)
    assert call("view", task_id=task_id)["run_id"] == running["run_id"] and lock_count(data) == 6
    path.write_bytes(original)
    stopped = call("stop", task_id=task_id)
    assert stopped["status"] == "stopped" and stopped["restored"] and lock_count(data) == 0
    assert set(stopped["cleanup_receipts"]) == set(running["site_baselines"])
    assert all(receipt["restored"] for receipt in stopped["cleanup_receipts"].values())
    summary = call("inspect", task_id=task_id, run_id=running["run_id"])["formal_run"]
    assert "last_site_review" not in call("inspect", task_id=task_id, run_id=running["run_id"])
    assert summary["request_verified"] and summary["prefill_ranks"] == summary["decode_ranks"] == 1
    assert summary["transfer_verification"] == {"status": "verified", "verified_ranks": 1}
    assert all(summary["restored_roles"].values())
    assert not any(key in json.dumps(summary) for key in ("model_path", "control_uid", "fixture.invalid"))


@pytest.mark.parametrize("sealed", [True, False])
def test_owner_reads_completed_observations_after_lost_replies_without_reissuing_work(host_site, sealed):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    review = call("review", task_id=task_id)["review_digest"]
    exchange = runtime.observe_files
    archive, reads = {}, []

    def lose_reply(server, command, arguments, timeout):
        request = arguments["request"]
        action, role = request["action"], request["scope"]["role"]
        if action in {"read_probe", "read_collection"}:
            key = (role, "probe" if action == "read_probe" else "collect")
            original = archive[key]
            reads.append(key)
            assert request["nonce"] != original["nonce"] and request["scope"] == original["scope"]
            assert set(request["body"]) == {"request_id", "router_identity" if action == "read_probe" else "engine_identity"}
            if not sealed:
                raise ValueError("No sealed original result")
            return {**original, "action": action, "nonce": request["nonce"]}
        reply = exchange(server, command, arguments, timeout)
        if action in {"probe", "collect"}:
            archive[role, action] = copy.deepcopy(reply)
            raise ConnectionResetError("Connection closed after the observation")
        return reply

    runtime.observe_files = lose_reply
    task = call("start", task_id=task_id, expected_digest=review)
    operations = [(req["scope"]["role"], action) for _, action, req in runtime.calls if action in {"probe", "collect"}]
    assert operations == reads
    if sealed:
        assert operations == [("prefill", "probe"), ("decode", "collect"), ("prefill", "collect")]
        assert task["status"] == "running" and [
            (row["role"], row["action"]) for row in task["site_collection"]["recovered_receipts"]
        ] == reads
        assert call("stop", task_id=task_id)["restored"]
    else:
        assert operations == [("prefill", "probe")] and task["status"] == "failed" and task["restored"]
    assert lock_count(data) == 0


@pytest.mark.parametrize("case", ["matched", "timeout", "wrong_checksum"])
def test_owner_preserves_received_decode_before_prefill_and_its_separate_tcp_verdict(host_site, case):
    call, db, runtime, _ = host_site
    runtime.content = False
    task = call("create", **plan())
    reviewed = call("review", task_id=task["id"])
    prior = []
    def measure(action, reply):
        if action != "collect":
            return
        if reply["scope"]["role"] == "prefill":
            prior.append(db.get(task["id"])["site_collection"])
        extend_with_tcp_observations(runtime.task, reply, case)
    runtime.mutate = measure
    closed = call("start", task_id=task["id"], expected_digest=reviewed["review_digest"])
    assert len(prior) == 1 and prior[0]["decode"]["status"] == "collected" and "prefill" not in prior[0]
    assert closed["status"] == "failed" and closed["restored"] and lock_count(db) == 0
    saved = call("view", task_id=task["id"])["site_collection"]
    assert saved["run_id"] == closed["run_id"] and saved["request_id"] == closed["acceptance_probe_id"]
    assert saved["decode"]["receipt"]["aux_tcp_writes"]
    assert (saved["auxiliary_tcp"]["status"] == "matched") == (case == "matched")
    summary = call("inspect", task_id=task["id"], run_id=closed["run_id"])["formal_run"]
    assert not summary["request_verified"] and all(summary["restored_roles"].values())
    assert summary["auxiliary_tcp"] == saved["auxiliary_tcp"] and "receipt" not in summary


@pytest.mark.parametrize(("defect", "reason"), [
    ("legacy", "expected_range_missing"), ("tail", "send_incomplete"), ("expected", "expected_range_missing"),
    ("page", "kv_mismatch"), ("layer", "kv_mismatch"), ("payload", "kv_mismatch"),
    ("state", "state_mismatch"), ("hybrid_payload", "content_mismatch"),
    ("location", "destination_mismatch"), ("receive", "receive_incomplete"), ("aux", "auxiliary_unconfirmed"),
    ("sync_aux", "auxiliary_unconfirmed"),
    ("commit", "decode_unconfirmed"), ("room", "request_mismatch"),
])
def test_incomplete_site_request_restores_both_roles_and_reopens_the_same_verdict(host_site, defect, reason):
    call, data, runtime, _ = host_site
    if defect == "legacy":
        runtime.content = False
    def observe(action, reply):
        role, result = reply["scope"]["role"], reply["result"]
        if action == "inventory" and role == "prefill" and defect in {"state", "hybrid_payload"}:
            result["pd_state_manifest"]["ranks"][0]["required_types"] = ["mamba"]
        if action != "collect" or defect == "legacy":
            return
        if role == "prefill":
            rank = result["diagnostic"]["ranks"][0]
            if defect == "tail":
                rank["complete_direct_kv"] = False
            if defect == "expected":
                del rank["transfer_source"], rank["destination_location_sha256"]
            if defect == "sync_aux":
                rank.update(aux_tcp_sends=[], observed_sync_aux=True)
            return
        rank = result["ranks"][0]
        content = rank["received_content"]
        if defect == "page":
            content.update(pages=1, kv_bytes=16, segments=4)
        elif defect == "layer":
            content.update(kv_buffers=2, kv_bytes=16, segments=4)
        elif defect in {"payload", "hybrid_payload"}:
            content["payload_sha256"] = "0" * 64
        elif defect == "state":
            content["state_bytes"] -= 1
        elif defect == "location":
            rank["received_location_sha256"] = "0" * 64
        elif defect == "receive":
            del rank["received_content"], rank["received_location_sha256"]
        elif defect == "aux":
            result["aux_tcp_writes"].pop()
        elif defect == "sync_aux":
            result["aux_tcp_writes"] = []
        elif defect == "commit":
            rank["metadata_valid"] = False
        elif defect == "room":
            result["route"]["bootstrap_room"] += 1
    runtime.mutate = observe
    task_id = call("create", **plan())["id"]
    approved = call("review", task_id=task_id)
    task = call("start", task_id=task_id, expected_digest=approved["review_digest"])
    assert task["status"] == "failed" and task["restored"] and lock_count(data) == 0
    receipt = call("inspect", task_id=task_id, run_id=task["run_id"])["formal_run"]
    assert receipt["transfer_verification"] == task["site_collection"]["transfer_verification"]
    assert receipt["transfer_verification"]["reason"] == reason
    assert not receipt["request_verified"] and receipt["restored_roles"] == {"decode": True, "prefill": True}
    assert sum(action == "probe" for _, action, _ in runtime.calls) == 1


def test_site_result_is_recomputed_from_the_original_generation_and_both_receipts(host_site):
    call, data, _, _ = host_site
    task_id = call("create", **plan())["id"]
    scope = call("review", task_id=task_id)["review_digest"]
    task = call("start", task_id=task_id, expected_digest=scope)
    assert data.verified_evidence(task, task["evidence"])
    changed = copy.deepcopy(task)
    changed["site_collection"]["transfer_verification"] = {"status": "unconfirmed"}
    assert data._formal_run_summary(changed)["request_verified"]
    for role in ("prefill", "decode"):
        changed = copy.deepcopy(task)
        changed["site_collection"][role]["receipt"]["engine_identity"]["runtime_sha256"] = "9" * 64
        assert not data._formal_run_summary(changed)["request_verified"]
    changed = copy.deepcopy(task)
    del changed["site_collection"]["decode"]["receipt"]["ranks"][0]["received_content"]
    assert not data._formal_run_summary(changed)["request_verified"]
    changed = copy.deepcopy(task)
    changed["site_collection"]["prefill"]["receipt"]["diagnostic"]["diagnostic_sha256"] = "0" * 64
    assert not data._formal_run_summary(changed)["request_verified"]
    assert call("stop", task_id=task_id)["restored"] and lock_count(data) == 0


def test_unequal_tp_archive_replays_request_binding_and_commits_without_inventing_head_delivery(host_site):
    from pilot_infra.pd_site_collection import collection_digest
    from pilot_infra.store import digest

    call, domain, _, _ = host_site
    tid = call("create", **plan())["id"]
    reviewed = call("review", task_id=tid)
    original = call("start", task_id=tid, expected_digest=reviewed["review_digest"])
    assert call("stop", task_id=tid)["restored"]
    raw = plan()
    raw["request_id"] = "archive-with-unequal-widths"
    node = next(n for n in raw["nodes"] if n["role"] == "decode")
    node["gpu_ids"] = [*node["gpu_ids"], max(node["gpu_ids"])+1]
    draft = call("create", **raw)
    scope = copy.deepcopy(original["review"]["scope"])
    scope["plan_digest"] = draft["plan_digest"]
    next(n for n in scope["nodes"] if n["role"] == "decode")["gpu_ids"] = node["gpu_ids"]
    text = json.dumps(original).replace(tid, draft["id"]).replace(original["plan_digest"], draft["plan_digest"])
    archive = json.loads(text.replace(original["review"]["digest"], digest(scope)))
    archive["plan"], archive["review"]["scope"] = draft["plan"], scope
    collection = archive["site_collection"]
    dst = collection["decode"]["receipt"]["ranks"]
    dst.append({**dst[-1], "rank": len(dst), "gpu_id": node["gpu_ids"][-1]})
    src = collection["prefill"]["receipt"]["diagnostic"]["ranks"]
    def read():
        archive["evidence"]["site_collection_sha256"] = collection_digest(collection)
        with domain.store.db() as db:
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(archive), draft["id"]))
        checked = call("inspect", task_id=draft["id"], run_id=archive["run_id"])["formal_run"]
        assert checked["request_verified"] is False
        return checked["transfer_verification"]
    legacy = read()
    assert legacy["reason"] == "unequal_head_slices_unconfirmed" and legacy["prefill_slice_calls"] == []
    assert legacy["decode_committed_ranks"] == list(range(len(dst))) and "prefill_slice_call" in legacy["missing_evidence"]
    for row in src:
        row.update(head_slice_calls=2, complete_direct_kv=False, transfer_blocker="prefill_content_unverified")
        for key in ("transfer_source", "destination_location_sha256", "reused_prefix", "chunk_count"):
            row.pop(key, None)
    detail = read()
    assert detail["status"] == "unconfirmed" and detail["prefill_slice_calls"] == [{"rank": r["rank"], "calls": 2} for r in src]
    assert detail["missing_evidence"] == ["source_target_head_ranges", "completed_slice_bytes", "received_slice_content"]
    for rank, endpoint in enumerate(dst):
        content = endpoint["received_content"]
        endpoint["received_location_sha256"] = str(rank+1) * 64
        edge = {"target": rank, "target_tp": 2, "heads": 2, "head_start": rank, "head_end": rank+1,
                "pages": content["pages"], "page_size": 1, "buffers": content["kv_buffers"],
                "head_bytes": content["kv_bytes"] // (content["pages"] * content["kv_buffers"]),
                "completed_bytes": content["kv_bytes"], "source_location_sha256": "4"*64,
                "destination_location_sha256": endpoint["received_location_sha256"], "payload_sha256": content["payload_sha256"]}
        src[0].setdefault("completed_slices", []).append(edge)
    detail = read()
    assert detail["missing_evidence"] == ["auxiliary_target_writes"]
    assert [(e["prefill_rank"],e["decode_rank"],e["content_matched"]) for e in detail["completed_slices"]] == [(0,0,True),(0,1,True)]
    src[0]["head_slice_calls"] = 3
    assert read()["missing_evidence"] == ["unresolved_slice_attempts"]
    src[0]["head_slice_calls"] = 2
    for field, wrong in (("destination_location_sha256", "a"*64), ("payload_sha256","b"*64)):
        edge = src[0]["completed_slices"][0]
        previous = edge[field]
        edge[field] = wrong
        assert read()["missing_evidence"] == ["received_slice_content"]
        edge[field] = previous
    src[0]["completed_slices"][0]["completed_bytes"] += 1
    assert read() == {"status": "unconfirmed", "reason": "observation_missing"}
    src[0].pop("completed_slices")
    dst[-1]["bootstrap_room"] += 1
    assert read() == {"status": "unconfirmed", "reason": "decode_unconfirmed", "role": "decode"}
    dst[-1]["bootstrap_room"] -= 1
    src[0]["head_slice_calls"] = True
    assert read() == {"status": "unconfirmed", "reason": "observation_missing"}


@pytest.mark.parametrize("defect", [
    pytest.param(None, marks=pytest.mark.pilot_scenario("cross_node", workflow="unequal_tp_restore")),
    "missing_half", "conflicting_aux",
])
def test_host_recomputes_four_to_two_writes_and_ranked_auxiliary_frames(host_site, monkeypatch, defect):
    from pilot_infra.pd_site_adapter import head_slice_scope
    from pilot_infra.pd_site_collection import collection_digest, transfer_verification
    from pilot_infra.store import digest
    from tests.test_pd_runtime_recipe import asymmetric_catalog

    call, domain, runtime, _ = host_site
    assets = domain.infra.assets.read()
    models, images = assets["models"], assets["images"]
    servers = {m["server_id"]: domain.registry.get(m["server_id"]) for m in models}
    observations = {s: domain.infra.resources.latest(s) for s in servers}
    catalog = asymmetric_catalog((domain, servers, observations, models, images), [1, 3, 5, 7], [2, 6], heads=8, dtype="bfloat16")
    raw = {**plan(catalog), "pd_aux_protocol": "source_rank_v1"}
    monkeypatch.setattr(AssetService, "projected", lambda self: (models, images))
    tid = call("create", **raw)["id"]
    approved = call("review", task_id=tid)
    assert approved["review_digest"], approved["preflight"]
    scope = approved["task"]["review"]["scope"]
    layout = scope["kv_shard_layout"]
    for name, value in head_slice_scope(layout, aux_protocol="source_rank_v1").items():
        assert scope[name] == value
    buffers, unit = 2 * layout["layer_end"], 2 * layout["connector"]["head_dim"]
    runtime.content = False

    def part(source):
        return {"source_rank": source, "head_start": 2 * source, "head_end": 2 * source + 2,
                "layout_sha256": digest("source-width-bf16"), "payload_sha256": digest(["source-payload", source])}

    def frames(samples, source):
        result = [{**s, "rank": source // 2, "source_rank": source} for s in samples]
        if defect == "conflicting_aux" and source == 1:
            result[0]["payload_sha256"] = digest("different contents for the shared slot")
        return result

    def observe(action, reply):
        if action != "collect":
            return
        extend_with_tcp_observations(runtime.task, reply, "matched")
        result = reply["result"]
        if reply["scope"]["role"] == "decode":
            writes = result["aux_tcp_writes"]
            result["aux_tcp_writes"] = []
            for row in result["ranks"]:
                target = row["rank"]
                sources = [2 * target, 2 * target + 1]
                row.update(received_location_sha256=digest(["destination", target]), received_content={"pages": 1, "kv_buffers": buffers,
                           "kv_bytes": 4 * buffers * unit, "segments": buffers, "state_buffers": 0, "state_bytes": 0,
                           "layout_sha256": digest("target-width-bf16"), "payload_sha256": digest(["whole", target])},
                           received_head_slices=[part(source) for source in sources])
                samples = [s for s in writes if s["rank"] == target]
                by_source = [frames(samples, source) for source in reversed(sources)]
                result["aux_tcp_writes"].extend(frame for pair in zip(*by_source, strict=True) for frame in pair)
            return
        for row in result["diagnostic"]["ranks"]:
            source = row["rank"]
            target = source // 2
            half = part(source)
            sends = frames(row["aux_tcp_sends"], source)
            edge = {"target": target, "target_tp": 2, "heads": 8, "head_start": half["head_start"], "head_end": half["head_end"],
                    "pages": 1, "page_size": 1, "buffers": buffers, "head_bytes": unit, "completed_bytes": 2 * buffers * unit,
                    "source_location_sha256": digest(["source", source]), "destination_location_sha256": digest(["destination", target]),
                    "payload_sha256": half["payload_sha256"], "target_layout_sha256": half["layout_sha256"], "aux_sends": sends}
            row.update(complete_direct_kv=False, aux_tcp_sends=[], head_slice_calls=1)
            if defect != "missing_half" or source != 3:
                row["completed_slices"] = [edge]

    runtime.mutate = observe
    result = call("start", task_id=tid, expected_digest=approved["review_digest"])
    reopened = call("inspect", task_id=tid, run_id=result["run_id"])["formal_run"]
    assert reopened["request_verified"] is (defect is None), reopened
    if defect is None:
        verified = reopened["transfer_verification"]
        assert verified["pd_aux_protocol"] == "source_rank_v1" and verified["auxiliary_source_ranks_by_target"] == [[0, 1], [2, 3]]
        assert verified["auxiliary_matched_ranks"] == verified["target_layout_matched_ranks"] == verified["decode_committed_ranks"] == [0, 1]
        assert [(e["prefill_rank"], e["decode_rank"], e["head_start"], e["head_end"]) for e in verified["completed_slices"]] == [
            (s, s // 2, 2 * s, 2 * s + 2) for s in range(4)]
        assert reopened["auxiliary_tcp"]["buffers"] == 8
        defects = {
            "missing_send": lambda records: records.edge.clear(),
            "missing_receive": lambda records: records.halves.pop(0),
            "extra_receive": lambda records: records.halves.append(dict(records.halves[1])),
            "wrong_source": lambda records: records.halves[1].update(source_rank=0),
            "wrong_destination": lambda records: records.edge.update(target=1),
            "wrong_heads": lambda records: records.halves[1].update(head_start=1),
            "wrong_payload": lambda records: records.halves[1].update(payload_sha256=digest("different half")),
            "wrong_layout": lambda records: records.edge.update(target_layout_sha256=digest("different layout")),
            "whole_digest": lambda records: records.edge.update(payload_sha256=records.ranks[0]["received_content"]["payload_sha256"]),
            "wrong_target_pointer": lambda records: records.edge.update(destination_location_sha256=digest("other destination")),
            "wrong_bytes": lambda records: records.edge.update(completed_bytes=records.edge["completed_bytes"] - 1),
            "wrong_aux_source": lambda records: records.writes[0].update(source_rank=0),
            "wrong_aux_target": lambda records: records.writes[0].update(rank=1),
            "missing_aux": lambda records: records.writes.pop(0),
            "untagged_aux": lambda records: records.writes[0].pop("source_rank"),
            "duplicate_aux": lambda records: records.writes.append(dict(records.writes[0])),
            "wrong_slot": lambda records: records.writes[0].update(aux_index=records.writes[0]["aux_index"] + 1),
            "wrong_order": lambda records: records.writes.insert(0, records.writes.pop(2)),
            "extra_sender": lambda records: records.edge["aux_sends"][0].update(source_rank=0),
            "legacy_receive": lambda records: records.ranks[0].pop("received_head_slices"),
        }
        for name, alter in defects.items():
            archive = copy.deepcopy(result)
            collection = archive["site_collection"]
            prefill = collection["prefill"]["receipt"]["diagnostic"]["ranks"]
            decode = collection["decode"]["receipt"]
            edge = prefill[1]["completed_slices"][0]
            halves = decode["ranks"][0]["received_head_slices"]
            alter(SimpleNamespace(edge=edge, halves=halves, writes=decode["aux_tcp_writes"], ranks=decode["ranks"]))
            archive["evidence"]["site_collection_sha256"] = collection_digest(collection)
            assert transfer_verification(archive, collection)["status"] == "unconfirmed", name
            assert not DistributedService.verified_evidence(archive, archive["evidence"]), name
            if name == "wrong_payload":
                with domain.store.db() as db:
                    db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(archive), tid))
                inspected = call("inspect", task_id=tid, run_id=result["run_id"])["formal_run"]
                assert not inspected["request_verified"] and "received_slice_content" in inspected["transfer_verification"]["missing_evidence"]
                with domain.store.db() as db:
                    db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(result), tid))
    else:
        assert result["status"] == "failed" and result["restored"]
    closed = call("stop", task_id=tid)
    assert closed["restored"] and lock_count(domain) == 0
    final = call("inspect", task_id=tid, run_id=result["run_id"])["formal_run"]
    assert final["request_verified"] is (defect is None) and final["restored_roles"] == {"prefill": True, "decode": True}


@pytest.mark.parametrize("prefill_width,decode_width,kv_heads,defect,affected_rank", [
    *(pytest.param(p, d, 24, None, None, marks=pytest.mark.pilot_scenario("cross_node", workflow="unequal_tp_restore"))
      for p, d in ((1, 2), (1, 4), (1, 8), (2, 4), (2, 6), (3, 6), (4, 8))),
    pytest.param(2, 4, 24, "layout", 0, marks=pytest.mark.pilot_scenario("cross_node")),
    *((2, 4, 24, defect, 0) for defect in ("width", "aux", "content", "missing_edge", "wrong_source")),
    (2, 6, 24, "missing_edge", 0), (4, 8, 24, "wrong_target", 0),
    pytest.param(2, 4, 2, None, None, id="decode-replicas", marks=pytest.mark.pilot_scenario("cross_node", workflow="unequal_tp_restore")),
    *(pytest.param(2, 4, 2, defect, rank, id=f"decode-replicas-{defect}-{rank}")
      for defect in ("missing_content", "missing_aux", "missing_commit") for rank in range(4)),
    *((2, 4, 2, defect, 3) for defect in ("replica_payload", "replica_layout", "destination", "missing_edge")),
    (2, 4, 2, "previous_sources", None),
    (2, 4, 1, "previous_source_replicas", None),
    *((2, 4, 1, case, 1) for case in ("paged_aligned", "paged_partial", "paged_count", "paged_content", "paged_padding")),
    *(pytest.param(p, d, h, None, None, id=f"prefill-replicas-{p}-{d}-{h}",
                   marks=pytest.mark.pilot_scenario("cross_node", workflow="unequal_tp_restore")) for p, d, h in ((2, 4, 1), (4, 8, 2))),
    *((4, 8, 2, defect, 1) for defect in ("source_replica_payload", "source_replica_layout", "equivalent_sender")),
])
def test_head_slices_use_the_owner_review_original_request_and_two_node_restoration(
    host_site, monkeypatch, prefill_width, decode_width, kv_heads, defect, affected_rank,
):
    from pilot_infra import pd_site_decode, pd_site_prefill
    from pilot_infra.pd_site_adapter import archived_head_slice_sources, head_slice_scope
    from pilot_infra.pd_site_prefill import (
        ALIGNED_SLICE_SOURCES,
        DECODE_REPLICA_SLICE_SOURCES,
        SLICE_SOURCES,
        TOKEN_SLICE_SOURCES,
        TP2_TP4_SLICE_SOURCES,
    )
    from pilot_infra.store import digest
    from tests.test_pd_runtime_recipe import asymmetric_catalog

    call, domain, runtime, _ = host_site
    assets = domain.infra.assets.read()
    models, images = assets["models"], assets["images"]
    servers = {m["server_id"]: domain.registry.get(m["server_id"]) for m in models}
    observations = {s: domain.infra.resources.latest(s) for s in servers}
    catalog = (domain, servers, observations, models, images)
    decode_devices = [1, 3, 5, 7] if kv_heads < decode_width == 4 else list(range(decode_width))
    previous = defect in ("previous_sources", "previous_source_replicas")
    previous_pins = TOKEN_SLICE_SOURCES if defect == "previous_source_replicas" else DECODE_REPLICA_SLICE_SOURCES
    current_decode = pd_site_decode.PAGED_AUX_SOURCES
    if previous:
        monkeypatch.setattr(pd_site_prefill, "SLICE_SOURCES", previous_pins)
        monkeypatch.setattr(pd_site_decode, "PAGED_AUX_SOURCES", pd_site_decode.AUX_SOURCES)
        defect = None
    raw = plan(asymmetric_catalog(catalog, list(range(prefill_width)), decode_devices, heads=kv_heads, dtype="bfloat16"))
    page = 1
    if defect and defect.startswith("paged_"):
        page = raw["pd_page_size"] = 2 if defect == "paged_aligned" else 4
        if defect in ("paged_partial", "paged_aligned"):
            defect = None
    tokens = 3 if page == 4 else page
    fanout = decode_width // prefill_width
    heads_per_target = max(1, kv_heads // decode_width)
    first_heads = [target * kv_heads // decode_width for target in range(decode_width)]
    expected_routes = [(target // fanout, target, start, start + heads_per_target) for target, start in enumerate(first_heads)]
    monkeypatch.setattr(AssetService, "projected", lambda self: (models, images))
    checked = call("preflight", **raw)
    assert checked["ready_for_review"], checked["issues"]
    tid = call("create", **raw)["id"]
    reviewed = call("review", task_id=tid)
    assert reviewed["review_digest"], reviewed["preflight"]
    scope = reviewed["task"]["review"]["scope"]
    assert scope["head_slice_sources"] == head_slice_scope(checked["kv_shard_layout"])["head_slice_sources"]
    runtime.content = False

    def payload_hash(target):
        if target == affected_rank and defect == "replica_payload" or target // fanout == affected_rank and defect == "source_replica_payload":
            return digest("different replica payload at both ends")
        return digest(["payload", first_heads[target]])

    def layout_hash(target):
        if target == affected_rank and defect == "replica_layout" or target // fanout == affected_rank and defect == "source_replica_layout":
            return digest("different replica layout at both ends")
        return digest("bf16-layout")

    def observe(action, reply):
        if action != "collect":
            return
        extend_with_tcp_observations(runtime.task, reply, "matched")
        role, result = reply["scope"]["role"], reply["result"]
        layout = scope["kv_shard_layout"]
        buffers, heads, unit = 2*layout["layer_end"], layout["kv_heads"], 2*layout["connector"]["head_dim"]
        size = buffers * heads_per_target * unit * page
        if role == "decode":
            for rank in result["ranks"]:
                index = rank["rank"]
                rank.update(received_location_sha256=digest(["destination",index]), received_content={
                    "pages":1, "kv_buffers":buffers, "segments":buffers, "state_buffers":0, "state_bytes":0,
                    "kv_bytes":size, "layout_sha256":layout_hash(index), "payload_sha256":payload_hash(index)})
                if page > 1:
                    rank["received_tokens"] = {"input_tokens":tokens, "page_size":page, "request_payload_sha256":payload_hash(index)}
                    if tokens < page:
                        rank["received_content"]["payload_sha256"] = digest(["with padding",index // fanout])
                    if index == affected_rank and defect == "paged_count":
                        rank["received_tokens"]["input_tokens"] -= 1
                    if index == affected_rank and defect == "paged_content":
                        rank["received_tokens"]["request_payload_sha256"] = digest("wrong valid token")
                    if index == affected_rank and defect == "paged_padding":
                        rank["received_content"]["payload_sha256"] = digest("wrong terminal padding")
                if index == affected_rank:
                    if defect == "layout":
                        rank["received_content"]["layout_sha256"] = digest("different received layout")
                    elif defect == "content":
                        rank["received_content"]["payload_sha256"] = digest("different received content")
                    elif defect == "destination":
                        rank["received_location_sha256"] = digest(["destination", index - 1])
                    elif defect == "missing_content":
                        del rank["received_location_sha256"], rank["received_content"]
            if defect == "aux":
                result["aux_tcp_writes"][0]["payload_sha256"] = "0"*64
            elif defect == "missing_aux":
                result["aux_tcp_writes"] = [write for write in result["aux_tcp_writes"] if write["rank"] != affected_rank]
            elif defect == "missing_commit":
                result["ranks"] = [rank for rank in result["ranks"] if rank["rank"] != affected_rank]
            return
        for row in result["diagnostic"]["ranks"]:
            sends = row.pop("aux_tcp_sends")
            row.update(aux_tcp_sends=[], complete_direct_kv=False, head_slice_calls=fanout, completed_slices=[])
            for target in range(row["rank"] * fanout, (row["rank"] + 1) * fanout):
                if defect == "missing_edge" and target == affected_rank:
                    continue
                if defect == "wrong_target" and target in (0, fanout):
                    target = fanout - target
                if defect == "equivalent_sender" and row["rank"] < 2:
                    target = (target + fanout) % (2 * fanout)
                row["completed_slices"].append({"target":target, "target_tp":decode_width, "heads":heads, "head_start":first_heads[target],
                    "head_end":first_heads[target]+heads_per_target, "pages":1, "page_size":page, "buffers":buffers,
                    "head_bytes":unit, "completed_bytes":size, "source_location_sha256":digest(["source",row["rank"]]),
                    "destination_location_sha256":digest(["destination",target]), "payload_sha256":payload_hash(target),
                    "target_layout_sha256":layout_hash(target), "aux_sends":[{**s,"rank":target} for s in sends]})
                if page > 1:
                    row["completed_slices"][-1].update(input_tokens=tokens, request_payload_sha256=payload_hash(target))
                    if tokens < page:
                        row["completed_slices"][-1]["payload_sha256"] = digest(["with padding",row["rank"]])
            if defect == "width":
                row["completed_slices"][-1]["head_end"] += 1
            if defect == "wrong_source":
                row["completed_slices"][-1]["source_location_sha256"] = digest("different pages")
    runtime.mutate = observe
    result = call("start", task_id=tid, expected_digest=reviewed["review_digest"])
    if previous:
        monkeypatch.setattr(pd_site_prefill, "SLICE_SOURCES", SLICE_SOURCES)
        monkeypatch.setattr(pd_site_decode, "PAGED_AUX_SOURCES", current_decode)
        assert result["review"]["scope"]["head_slice_sources"] == {"prefill":previous_pins, "decode":pd_site_decode.AUX_SOURCES}
    summary = call("inspect", task_id=tid, run_id=result["run_id"])["formal_run"]
    assert summary["request_verified"] is (defect is None), summary
    if not defect:
        assert (summary["prefill_ranks"], summary["decode_ranks"]) == (prefill_width, decode_width)
        verification = summary["transfer_verification"]
        if page > 1:
            assert (verification["page_size"], verification["input_tokens"], verification["padding_slots"]) == (page, tokens, page - tokens)
        assert [(r["prefill_rank"], r["decode_rank"], r["head_start"], r["head_end"])
                for r in verification["completed_slices"]] == expected_routes
        assert verification["target_layout_matched_ranks"] == verification["auxiliary_matched_ranks"] == list(range(decode_width))
        assert verification["decode_committed_ranks"] == list(range(decode_width))
        if kv_heads < prefill_width:
            assert verification["prefill_head_replicas"] == prefill_width // kv_heads
            assert scope["kv_shard_layout"]["connector"]["source_rank_by_target"] == [target // fanout for target in range(decode_width)]
        if kv_heads < decode_width:
            assert verification["decode_head_replicas"] == decode_width // kv_heads
        ranks = result["site_collection"]["decode"]["receipt"]["ranks"]
        assert [(r["rank"], r["gpu_id"], r["request_id"]) for r in ranks] == [
            (i, device, result["acceptance_probe_id"]) for i, device in enumerate(decode_devices)]
        aligned = {"decode":pd_site_decode.AUX_SOURCES, "prefill": ALIGNED_SLICE_SOURCES}
        assert archived_head_slice_sources(scope["kv_shard_layout"], aligned) is (page == 1 and kv_heads >= decode_width)
        decode_pins = {**aligned, "prefill": DECODE_REPLICA_SLICE_SOURCES}
        assert archived_head_slice_sources(scope["kv_shard_layout"], decode_pins) is (page == 1 and kv_heads >= prefill_width)
        legacy = {**aligned, "prefill": TP2_TP4_SLICE_SOURCES}
        assert archived_head_slice_sources(scope["kv_shard_layout"], legacy) is (page == 1 and (prefill_width, decode_width) == (2, 4) and kv_heads >= decode_width)
        assert not archived_head_slice_sources(scope["kv_shard_layout"], {**legacy, "decode": {}})
        assert summary["auxiliary_tcp"]["status"] == "matched"
        changed = copy.deepcopy(result)
        changed["site_collection"]["decode"]["receipt"]["ranks"][0]["received_content"]["layout_sha256"] = "a"*64
        assert not DistributedService.verified_evidence(changed, result["evidence"])
    else:
        assert result["status"] == "failed" and result["restored"] and lock_count(domain) == 0
        failure = summary["transfer_verification"]
        if defect == "missing_commit":
            assert failure["reason"] == "rank_mismatch" and failure["role"] == "decode"
        expected_gap = {"missing_content": "received_slice_content", "destination": "received_slice_content",
                        "missing_aux": "auxiliary_target_writes", "replica_payload": "replica_content_mismatch",
                        "replica_layout": "replica_content_mismatch", "source_replica_payload": "replica_content_mismatch",
                        "source_replica_layout": "replica_content_mismatch", "missing_edge": "source_target_head_ranges"}.get(defect)
        if expected_gap:
            assert expected_gap in failure["missing_evidence"]
        if page > 1:
            assert "received_slice_content" in failure["missing_evidence"]
    if previous or kv_heads < prefill_width and not defect:
        runtime.fail = "restoration"
        stranded = call("stop", task_id=tid)
        assert stranded["status"] == "unknown" and not stranded["restored"] and lock_count(domain) > 0
        first = len(runtime.calls)
        runtime.fail = None
        closed = call("recover", task_id=tid)
        assert all(action in {"fence", "settle", "close_observation", "restoration"} and request["scope"]["run_id"] == result["run_id"]
                   for _, action, request in runtime.calls[first:])
        assert call("recover", task_id=tid) == closed
    else:
        closed = call("stop", task_id=tid)
    reopened = call("inspect", task_id=tid, run_id=result["run_id"])["formal_run"]
    assert reopened["request_verified"] is (defect is None) and reopened["restored_roles"] == {"prefill":True,"decode":True}
    assert closed["restored"] and lock_count(domain) == 0
    for action in ("fence", "settle", "restoration"):
        assert {(req["scope"]["role"], req["scope"]["run_id"]) for _, event, req in runtime.calls if event == action} == {
            ("prefill", result["run_id"]), ("decode", result["run_id"])}
    for _, action, request in runtime.calls:
        if action in {"admit", "launch"}:
            role = request["scope"]["role"]
            assert request["body"]["head_slice_sources"] == scope["head_slice_sources"][role]
            command = request["body"]["material"]["commands"][role]
            assert command.count("--page-size") == 1 and command[command.index("--page-size") + 1] == str(page)


@pytest.mark.parametrize(("hybrid", "chunked", "cache"), [pytest.param(False, False, None, marks=pytest.mark.pilot_scenario("cross_node", workflow="pd_request_restore")), (True, False, None),
                         (False, True, None), (True, True, None), (False, False, "hit"), (False, False, "miss"),
                         (False, False, "mismatch"), (True, False, "unsupported")])
@pytest.mark.pilot_scenario("cross_node")
def test_formal_host_accepts_the_two_sealed_collectors_after_a_device_buffer_copy(host_site, monkeypatch, tmp_path, hybrid, chunked, cache):
    from pilot_infra import pd_site_capture, pd_site_decode, pd_site_prefill
    from pilot_infra.pd_site_docker import freeze_recipe
    from pilot_infra.pd_site_prefill_capture import SitePrefillCapture, diagnostic_receipt
    from tests.pd_prefill_cpu_scenario import prefill_content_packets
    from tests.test_pd_site_content import chunked_prefill_packets, decode_content_packets

    call, data, runtime, _ = host_site
    identity = {"container_id": "e" * 64, "runtime_sha256": "7" * 64}
    for module in (pd_site_decode, pd_site_prefill):
        monkeypatch.setattr(module, "observe_runtime", lambda *_: dict(identity))
    if not hasattr(os, "O_DIRECTORY"):
        monkeypatch.setattr(pd_site_capture, "_sync_directory", lambda folder: None)
    shared = {}

    def observe(action, reply):
        scope = reply["scope"]
        role = scope["role"]
        if action == "inventory" and role == "prefill" and hybrid:
            reply["result"]["pd_state_manifest"]["ranks"][0]["required_types"] = ["mamba"]
        if action == "launch":
            body = runtime.calls[-1][2]["body"]
            recipe = freeze_recipe(runtime.task["plan"], role, body["model_path"])["recipe"]
            assert body["material"] == recipe["material"]
        if action != "collect":
            return
        request = runtime.calls[-1][2]
        task = runtime.task
        node = next(n for n in task["plan"]["nodes"] if n["role"] == role)
        reviewed = next(n for n in task["review"]["scope"]["nodes"] if n["role"] == role)
        marker, room = task["acceptance_probe_id"], 97
        pid = 100 if role == "prefill" else 200
        frozen = {"scope": scope, "acceptance_probe_id": marker, "engine_identity": identity, "gpu_ids": node["gpu_ids"],
                  "engine_watch": {"init_pid": pid, "role_pids": [pid + 1, pid + 2]}, "engine_uid": pid + 10,
                  "engine_netns": [4, pid], "route_pid": pid + 1, "rank_pids": [pid + 2], "lease_deadline": task["deadline"],
                  "parallel": {"tp": 1, "dp": 1, "pp": 1}}
        aux = {"rank": 0, "room": room, "buffer_index": 0, "buffer_count": 1, "aux_index": 7,
               "payload_bytes": 8, "payload_sha256": "b" * 64}
        if role == "decode":
            frozen["loaded_sources"] = pd_site_decode.AUX_SOURCES
            packets, shared["summaries"], shared["locations"] = decode_content_packets(
                monkeypatch, frozen, room, "decode-rid", hybrid=hybrid, cached=cache in {"hit", "mismatch"}, wrong_prefix=cache == "mismatch")
            packets.insert(2, {"pid": pid + 2, "uid": frozen["engine_uid"], "event": {"kind": "aux_tcp_written", **aux}})
            for i, packet in enumerate(packets[1:], 1):
                packet["sequence"] = i
        else:
            frozen.update(pd_state_manifest=reviewed["pd_state_manifest"], loaded_sources=pd_site_prefill.PREFILL_CANDIDATE,
                          loaded_connector_sha256=pd_site_prefill.CANDIDATE_SHA256)
            if chunked or cache in {"hit", "mismatch"}:
                packets = chunked_prefill_packets(monkeypatch, frozen, room, "prefill-rid", shared["summaries"], shared["locations"],
                                                  hybrid=hybrid, aux_sends=[[aux]], cached=cache in {"hit", "mismatch"})
            else:
                packets = prefill_content_packets(frozen, room, "prefill-rid", shared["summaries"], shared["locations"], aux_sends=[[aux]])
        marks = {slot: {"attempts": sum(p["pid"] == producer for p in packets), "busy": False, "lost": False}
                 for slot, producer in (("route", pid + 1), ("rank-0", pid + 2))}
        directory = tmp_path / role
        directory.mkdir()
        window = {"scope": scope, "request_id": marker, "engine_identity": identity, "complete": True,
                  "watermarks": marks, "packets": packets}
        capture = SimpleNamespace(lock=threading.RLock(), window_folder=directory, scope=scope, frozen=frozen, thread=True,
                                  closed=False, failed=False, marker=marker, sources=frozen["loaded_sources"],
                                  packets=packets, final_marks=marks, lease=task["deadline"], _seal=lambda *_: window, finish=lambda: None)
        if role == "decode":
            reply["result"] = pd_site_capture.SiteDecodeCapture.collect(capture, request)
        else:
            reply["result"] = diagnostic_receipt(SitePrefillCapture.collect_diagnostic(capture, request))

    runtime.mutate = observe
    topology = {**plan(), "pd_transport": "ssh_tcp"}
    if cache:
        topology["pd_decode_radix_cache"] = True
        for image in data.infra.assets.read()["images"]:
            image["environment"]["cli_diagnostics"]["sglang_server_help"]["available_flags"].append("--disaggregation-decode-enable-radix-cache")
    for node in topology["nodes"]:
        node["rdma_device"] = None
    task_id = call("create", **topology)["id"]
    approved = call("review", task_id=task_id)
    if cache == "unsupported":
        assert approved["review_digest"] is None and not approved["preflight"]["ready_for_execution"]
        assert "Decode 设备前缀缓存需要逐卡核验为纯 K/V 的模型" in approved["preflight"]["execution_blockers"]
        assert not lock_count(data)
        return
    assert approved["review_digest"], approved["preflight"]["issues"]
    task = call("start", task_id=task_id, expected_digest=approved["review_digest"])
    if cache == "mismatch":
        assert task["status"] == "failed" and task["restored"] and not lock_count(data)
        assert task["site_collection"]["transfer_verification"]["reason"] == "prefix_mismatch"
        return
    assert task["status"] == "running", task.get("site_collection", {}).get("transfer_verification")
    stored = json.loads((tmp_path / "decode" / "result.json").read_text(encoding="utf-8"))
    assert stored == task["site_collection"]["decode"]["receipt"]
    seal = json.loads((tmp_path / "prefill" / "diagnostic-seal.json").read_text(encoding="utf-8"))
    assert seal["diagnostic_sha256"] == task["site_collection"]["prefill"]["receipt"]["diagnostic"]["diagnostic_sha256"]
    assert stored["ranks"][0]["received_content"]["state_bytes"] == (6 if hybrid else 0)
    assert task["site_collection"]["transfer_verification"].get("chunks_per_rank") == ([2] if chunked else None)
    assert call("stop", task_id=task_id)["restored"] and lock_count(data) == 0
    result = call("inspect", task_id=task_id, run_id=task["run_id"])["formal_run"]
    assert result["request_verified"] and all(result["restored_roles"].values())
    transfer = result["transfer_verification"]
    if cache:
        assert transfer["reused_tokens"] == (2 if cache == "hit" else 0)
        assert transfer["reused_pages_per_rank"] == int(cache == "hit")
        assert transfer["transferred_pages_per_rank"] == [1 if cache == "hit" else 2]
    else:
        assert "reused_tokens" not in transfer


def test_changed_inventory_or_failed_baseline_never_starts_a_node(host_site):
    call, data, runtime, _ = host_site
    task = call("create", **plan())
    payload = {"task_id": task["id"], "expected_digest": call("review", task_id=task["id"])["review_digest"]}
    def change_manifest(action, reply):
        if action == "inventory" and reply["scope"]["role"] == "prefill":
            reply["result"]["pd_state_manifest"]["ranks"][0]["required_types"] = ["MAMBA"]
    runtime.mutate = change_manifest
    with pytest.raises(ValueError, match="重新审阅"):
        call("start", **payload)
    assert not lock_count(data) and call("view", task_id=task["id"])["status"] == "draft"
    runtime.mutate = lambda *_: None
    runtime.fail = "baseline"
    result = call("start", **payload)
    assert result["status"] in {"failed", "unknown"} and not result["started_nodes"]
    assert not any(action == "launch" for _, action, _ in runtime.calls)


def test_unsupported_pd_state_invalidates_a_prior_review_before_control_admission(host_site):
    call, data, runtime, _ = host_site
    tid = call("create", **plan())["id"]
    previous = call("review", task_id=tid)["review_digest"]
    def change_state(action, reply):
        if action == "inventory" and reply["scope"]["role"] == "prefill":
            reply["result"]["pd_state_manifest"]["ranks"][0]["required_types"] = ["swa"]
    runtime.mutate = change_state
    runtime.calls.clear()
    result = call("review", task_id=tid)
    assert result["review_digest"] is None and "review" not in result["task"] and "site_enrollment" not in result
    assert not result["preflight"]["ready_for_execution"] and "Mamba" in result["preflight"]["execution_blockers"][0]
    with pytest.raises(ValueError, match="审阅"):
        call("start", task_id=tid, expected_digest=previous)
    assert not any(action in ("admit", "launch") for _, action, _ in runtime.calls) and lock_count(data) == 0


@pytest.mark.pilot_scenario("cross_node")
def test_owner_exports_both_rdma_qualification_profiles_without_a_deployment_grant(host_site):
    from tests.test_distributed_planning import plan as rdma_plan

    call, data, runtime, _ = host_site
    tid = call("create", **rdma_plan())["id"]
    result = call("review", task_id=tid)
    assert not result["preflight"]["ready_for_execution"] and result["review_digest"] is None and "review" not in result["task"]
    exported = result["site_enrollment"]
    assert exported["purpose"] == "rdma_runtime_qualification" and exported["requires_site_approval"]
    assert not exported["model_launch_authorized"] and "unconfirmed_server_id" not in exported
    pairs = {(n["role"], n["server_id"]) for n in result["task"]["plan"]["nodes"]}
    assert {(n["role"], n["server_id"]) for n in exported["nodes"]} == pairs
    for node in exported["nodes"]:
        assert node["purpose"] == exported["purpose"] and node["task_id"] == tid and node["recipe"]["transport"] == "rdma"
        assert node["review_digest"] == exported["review_digest"] and node["plan_digest"] == result["task"]["plan_digest"]
    with pytest.raises(ValueError, match="审阅"):
        call("start", task_id=tid, expected_digest=exported["review_digest"])
    assert [(req["scope"]["role"], action) for _, action, req in runtime.calls] == [("prefill", "inventory"), ("decode", "inventory")]
    def missing(action, reply):
        if action == "inventory" and reply["scope"]["role"] == "decode":
            reply["result"]["unknown"] = True
    runtime.mutate = missing
    incomplete = call("review", task_id=tid)
    assert not incomplete["review_digest"] and "site_enrollment" not in incomplete
    assert [r["inventory"] for r in incomplete["preflight"]["site_checks"]] == ["verified", "unconfirmed"]
    assert incomplete["preflight"]["site_checks"][1]["issue_code"] == "inventory_unconfirmed"
    assert "review" not in call("view", task_id=tid) and lock_count(data) == 0


@pytest.mark.pilot_scenario("cross_node")
@pytest.mark.parametrize("defect", [pytest.param(None, marks=pytest.mark.pilot_scenario("cross_node", workflow="managed_rdma_restore")),
                                    "lost_approval", "holder_changed", "different_init", "wrong_elf", "missing_aux",
                                    "mamba", "mamba_missing_write", "mamba_wrong_slot", "mamba_cross_write",
                                    "mamba_other_queue", "mamba_old_sources", "mamba_swapped_targets"])
def test_owner_runs_a_reviewed_rdma_model_and_rechecks_the_archived_request(host_site, defect):
    from pilot_infra.pd_rdma_targets import _pilot_rdma_coverage
    from pilot_infra.pd_site_decode import DECODE, RDMA_STATE_SOURCES
    from pilot_infra.rdma_topology import sender_vf_profile
    from tests.test_distributed_planning import plan as rdma_plan
    from tests.test_pd_rdma_candidate import add_queue_path, target_call

    call, data, runtime, path = host_site
    topology = rdma_plan()
    nodes = json.loads(path.read_text())["nodes"]
    models, vfs = {}, {}
    hybrid = str(defect).startswith("mamba")
    success = defect in {None, "mamba"}
    for index, node in enumerate(topology["nodes"]):
        role, sid = node["role"], node["server_id"]
        namespace = {"boot_id": "10000000-0000-0000-0000-000000000001", "name": "assigned", "device": 4,
                     "inode": 102 + index, "hcas": {"mlx5_0": {"pci": "0000:42:00.3", "port": 1}}}
        nodes[sid]["rdma_namespace"] = namespace
        vfs[role] = sender_vf_profile({"namespace": namespace, "verbs": {"mlx5_0": {"name": "uverbs0", "major_minor": "231:48"}}})
        models[role] = {"holder_profile_sha256": str(index + 2) * 64, "native_elf_sha256": str(index + 4) * 64,
                        "sglang_package": "/opt/site/sglang"}
        if role == "decode" and hybrid and defect != "mamba_old_sources":
            models[role]["decode_source_sha256"] = RDMA_STATE_SOURCES[DECODE]
    write_config(path.parent.parent, nodes)
    approved = False

    def observe(action, reply):
        result, role = reply["result"], reply["scope"]["role"]
        model = models[role]
        if action == "inventory":
            result["rdma_model"] = dict(model)
            if role == "prefill" and hybrid:
                result["pd_state_manifest"]["ranks"][0]["required_types"] = ["mamba"]
        elif action == "admit":
            assert runtime.calls[-1][2]["body"]["rdma_model"] == model
            result["asset_digests"] = approved
        elif action == "launch":
            result["managed_engine"] = {"container_id": "e" * 64, "runtime_sha256": "8" * 64,
                                        "holder_profile_sha256": model["holder_profile_sha256"]}
        elif action == "readiness":
            result["engine"]["init_runtime_sha256"] = ("0" if defect == "different_init" and role == "decode" else "8") * 64
        elif action == "collect" and role == "prefill":
            source = result["diagnostic"]
            source.update(sender_vf=vfs[role], model_elf_sha256=model["native_elf_sha256"])
            room = source["route"]["bootstrap_room"]
            for row in source["ranks"]:
                if defect == "mamba_swapped_targets":
                    row["transfer_source"]["state_bytes"] = row["transfer_source"]["kv_bytes"]
                kv_tag = "b" if defect == "mamba_swapped_targets" else "a"
                records = add_queue_path(target_call(kv_tag * 64, row["transfer_source"]["kv_bytes"], room=room, rank=row["rank"]))
                index = next(i for i, event in enumerate(records) if event[0] == "doorbell")
                records[index][4] = 0
                records.insert(index, ["peer_route", 1, 6, "7" * 64, "8" * 64, 21])
                row["rdma_calls"] = [records]
                if hybrid:
                    tag = "a" if defect in {"mamba_cross_write", "mamba_swapped_targets"} else "b"
                    state = add_queue_path(target_call(tag * 64, row["transfer_source"]["state_bytes"],
                                                       room=room, rank=row["rank"], call=2, component=1, chain=9))
                    if defect == "mamba_missing_write":
                        state.pop(next(i for i, event in enumerate(state) if event[0] == "target"))
                    index = next(i for i, event in enumerate(state) if event[0] == "doorbell")
                    state[index][4] = 0
                    peer = "5" if defect == "mamba_other_queue" else "8"
                    state.insert(index, ["peer_route", 2, 9, "7" * 64, peer * 64, 21])
                    row["rdma_calls"].append(state)
        elif action == "collect":
            result.update(receiver_vf=vfs[role], model_elf_sha256="0" * 64 if defect == "wrong_elf" else model["native_elf_sha256"])
            if defect == "missing_aux":
                result.pop("aux_tcp_writes")
            for row in result["ranks"]:
                row["receiver_mr"] = {**_pilot_rdma_coverage([("a" * 64, 256, row["received_content"]["kv_bytes"])]),
                                      "generation_sha256": "c" * 64}
                row["receiver_queues"] = {"path": vfs[role]["path"], "peers": [["8" * 64, "7" * 64, 17]]}
                if hybrid:
                    if defect == "mamba_swapped_targets":
                        row["received_content"]["state_bytes"] = row["received_content"]["kv_bytes"]
                    slot_start = 260 if defect == "mamba_wrong_slot" else 256
                    row["receiver_mr"]["state"] = {**_pilot_rdma_coverage([("b" * 64, slot_start, row["received_content"]["state_bytes"])]),
                                                   "generation_sha256": "d" * 64}

    runtime.mutate = observe
    tid = call("create", **topology)["id"]
    pending = call("review", task_id=tid)
    if defect == "mamba_old_sources":
        assert (not pending.get("review_digest") and pending["site_enrollment"]["purpose"] == "rdma_runtime_qualification"
                and not pending["site_enrollment"]["model_launch_authorized"] and not lock_count(data))
        return
    exported = pending["site_enrollment"]
    assert pending["review_digest"] is None and exported["purpose"] == "rdma_model_deployment"
    assert exported["model_launch_authorized"] is False and exported["requires_site_approval"]
    assert {n["role"]: n["recipe"]["rdma_model"] for n in exported["nodes"]} == models
    approved = True
    reviewed = call("review", task_id=tid)
    assert reviewed["task"]["review"]["scope"]["rdma_models"] == models
    if defect in {"lost_approval", "holder_changed"}:
        if defect == "lost_approval":
            approved = False
        else:
            models["decode"]["holder_profile_sha256"] = "9" * 64
        with pytest.raises(ValueError):
            call("start", task_id=tid, expected_digest=reviewed["review_digest"])
        assert not lock_count(data) and not any(action == "launch" for _, action, _ in runtime.calls)
        return
    task = call("start", task_id=tid, expected_digest=reviewed["review_digest"])
    if success:
        assert task["status"] == "running", task.get("site_collection")
        if hybrid:
            runtime.fail = "restoration"
            assert not call("stop", task_id=tid)["restored"] and lock_count(data) > 0
            previous = len(runtime.calls)
            runtime.fail = None
            closed = call("recover", task_id=tid)
            assert closed["restored"] and closed["run_id"] == task["run_id"] and call("recover", task_id=tid) == closed
            assert all(action in {"fence", "settle", "close_observation", "restoration"} and req["scope"]["run_id"] == task["run_id"]
                       for _, action, req in runtime.calls[previous:])
        else:
            assert call("stop", task_id=tid)["restored"]
        for field in ("holder_profile_sha256", "container_id", "runtime_sha256"):
            changed = copy.deepcopy(task)
            changed["rdma_launches"]["decode"][field] = "0" * 64
            assert not DistributedService.verified_evidence(changed, changed["evidence"])
    else:
        assert task["status"] == "failed" and task["restored"]
        assert sum(action == "probe" for _, action, _ in runtime.calls) == int(defect != "different_init")
    summary = call("inspect", task_id=tid, run_id=task["run_id"])["formal_run"]
    assert summary["request_verified"] is success
    assert all(summary["restored_roles"].values()) and not lock_count(data)
    if success:
        assert summary["transfer_verification"]["transport"] == "rdma" and summary["transfer_verification"]["paired_queue_ranks"] == [0]
        if hybrid:
            assert summary["transfer_verification"]["matched_state_ranks"] == [0] and summary["transfer_verification"]["sender_state_bytes"] == 4


def test_owner_can_enroll_exact_profiles_before_admission_and_ready_reviews_expire(host_site):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    installed = {}
    def require_registration(action, reply):
        scope = reply["scope"]
        if action != "admit":
            return
        profile = installed.get(scope["server_id"])
        if (not profile or any(profile.get(k) != value for k, value in scope.items())
                or profile["recipe"] != runtime.calls[-1][2]["body"]):
            reply["result"]["asset_digests"] = False
    runtime.mutate = require_registration
    def review():
        return call("review", task_id=task_id)
    first = review()
    assert not first["preflight"]["ready_for_execution"] and first["review_digest"] is None
    assert [(r["server_id"], r["issue_code"]) for r in first["preflight"]["site_checks"]] == [
        ("node-0", "admission_unconfirmed"), ("node-1", "admission_unconfirmed")]
    assert not call("view", task_id=task_id).get("review") and lock_count(data) == 0
    enrollment = first["site_enrollment"]
    assert enrollment["unconfirmed_server_id"] == "node-0"
    profiles = {n["server_id"]: n for n in enrollment["nodes"]}
    expected = enrollment["review_digest"]
    assert set(profiles) == {"node-0", "node-1"}
    for node_id, profile in profiles.items():
        assert profile["schema"] == 1 and profile["task_id"] == task_id and profile["review_digest"] == expected
        assert profile["plan"] == first["task"]["plan"] and profile["model_path"] == profile["recipe"]["model_path"]
        assert profile["recipe"]["node"]["server_id"] == node_id
        assert not any(key in profile for key in ("daemon_id", "device_templates", "relay_container_id"))
    installed["node-0"] = profiles["node-0"]
    second = review()
    assert second["site_enrollment"]["unconfirmed_server_id"] == "node-1" and second["review_digest"] is None
    assert [r["admission"] for r in second["preflight"]["site_checks"]] == ["verified", "unconfirmed"]
    installed["node-1"] = profiles["node-1"]
    with pytest.raises(ValueError, match="审阅"):
        call("start", task_id=task_id, expected_digest=expected)
    assert review()["review_digest"] == expected

    runtime.fail = "admit"
    stale = review()
    assert not stale["preflight"]["ready_for_execution"] and stale["review_digest"] is None
    assert "private-site-data" not in json.dumps(stale)
    runtime.fail = None
    with pytest.raises(ValueError, match="审阅"):
        call("start", task_id=task_id, expected_digest=expected)
    assert lock_count(data) == 0 and not any(action == "launch" for _, action, _ in runtime.calls)
    approved = review()
    assert approved["preflight"]["ready_for_execution"] and "site_enrollment" not in approved
    assert call("start", task_id=task_id, expected_digest=approved["review_digest"])["status"] == "running"
    assert call("stop", task_id=task_id)["restored"] and lock_count(data) == 0


@pytest.mark.parametrize("reason", ["gpu_unavailable", "image_sources", "dp_gateway", "sensitive local path"])
def test_site_admission_returns_only_known_reasons_to_the_owner(host_site, reason):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    def site_issue(action, reply):
        if action == "admit":
            del reply["result"]
            reply["error"] = {"code": "admission_pending", "reason": reason}
    runtime.mutate = site_issue
    reviewed = call("review", task_id=task_id)
    assert reviewed["review_digest"] is None and not data.get(task_id).get("review")
    profile = reviewed["site_enrollment"]
    assert profile["unconfirmed_server_id"] == "node-0"
    if reason == "sensitive local path":
        assert "issue_code" not in profile and reason not in json.dumps(reviewed)
    else:
        from pilot_infra.pd_site_protocol import ADMISSION_ISSUES
        assert profile["issue_code"] == reason and reviewed["preflight"]["execution_blockers"] == [ADMISSION_ISSUES[reason]]


@pytest.mark.parametrize("failure", ["capacity", "inventory", "superseded"])
def test_failed_or_interrupted_owner_review_revokes_the_old_scope(host_site, monkeypatch, failure):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    previous = call("review", task_id=task_id)
    assert previous["review_digest"]
    def blocked(*_):
        return {"ready_for_review": False, "ready_for_execution": False}
    if failure == "capacity":
        monkeypatch.setattr(DistributedService, "preflight", blocked)
        assert call("review", task_id=task_id)["review_digest"] is None
    elif failure == "inventory":
        runtime.fail = "inventory"
        blocked = call("review", task_id=task_id)
        assert blocked["review_digest"] is None and "site_enrollment" not in blocked
        assert [row["issue_code"] for row in blocked["preflight"]["site_checks"]] == ["inventory_unconfirmed"] * 2
    else:
        def newer_review(action, reply):
            if action == "admit":
                runtime.mutate = lambda *_: None
                assert data.get(task_id).get("review") is None
                assert "last_site_review" not in call("inspect", task_id=task_id)
                with monkeypatch.context() as newer:
                    newer.setattr(DistributedService, "preflight", blocked)
                    assert call("review", task_id=task_id)["review_digest"] is None
        runtime.mutate = newer_review
        with pytest.raises(ValueError, match="状态已变化"):
            call("review", task_id=task_id)
        last = call("inspect", task_id=task_id)["last_site_review"]
        assert last["review_revision"] == 3 and all(r["admission"] == "unchecked" for r in last["site_checks"])

    assert data.get(task_id).get("review") is None
    calls = len(runtime.calls)
    with pytest.raises(ValueError):
        call("probe-site-lane", task_id=task_id)
    with pytest.raises(ValueError, match="审阅"):
        call("start", task_id=task_id, expected_digest=previous["review_digest"])
    assert len(runtime.calls) == calls and lock_count(data) == 0


@pytest.mark.parametrize("missing", [("node-0",), ("node-1",), ("node-0", "node-1"), "invalid"])
def test_formal_site_review_reports_both_roles_before_admitting_either(host_site, missing):
    call, data, runtime, path = host_site
    task_id = call("create", **plan())["id"]
    previous = call("review", task_id=task_id)["review_digest"]
    original = path.read_bytes()
    config = json.loads(original)
    runtime.calls.clear()
    invalid = missing == "invalid"
    if invalid:
        path.write_bytes(b"{private-site-data")
    else:
        for server_id in missing:
            del config["nodes"][server_id]
        if config["nodes"]:
            path.write_text(json.dumps(config), encoding="utf-8")
        else:
            path.unlink()
    result = call("review", task_id=task_id)
    checks = result["preflight"]["site_checks"]
    assert not result["review_digest"] and not result["preflight"]["ready_for_execution"] and "site_enrollment" not in result
    assert [r["role"] for r in checks] == ["prefill", "decode"]
    for row in checks:
        assert row["admission"] == "unchecked"
        if invalid or row["server_id"] in missing:
            assert row["issue_code"] == ("registration_invalid" if invalid else "registration_missing")
            assert row["issue"] and row["inventory"] == "unchecked"
        else:
            assert "issue" not in row and row["inventory"] == "verified"
    assert "private-site-data" not in json.dumps(result)
    assert not data.get(task_id).get("review") and not lock_count(data)
    assert [(server_id, action) for server_id, action, _ in runtime.calls] == [
        (r["server_id"], "inventory") for r in checks if r["inventory"] == "verified"]
    with pytest.raises(ValueError):
        call("start", task_id=task_id, expected_digest=previous)
    assert not data.get(task_id).get("run_id") and not lock_count(data)
    path.write_bytes(original)
    assert call("review", task_id=task_id)["review_digest"] == previous


def test_pair_reports_different_admission_issues_and_rechecks_after_correction(host_site):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    reasons = {"prefill": "model_changed", "decode": "gpu_unavailable"}
    def enrollment(action, reply):
        if action == "admit" and (reason := reasons.get(reply["scope"]["role"])):
            del reply["result"]
            reply["error"] = {"code": "admission_pending", "reason": reason}
    runtime.mutate = enrollment
    for missing in (2, 1, 0):
        result = call("review", task_id=task_id)
        checks = result["preflight"]["site_checks"]
        assert len(checks) == 2 and all(r["inventory"] == "verified" for r in checks)
        assert {r["role"]: r["issue_code"] for r in checks if "issue_code" in r} == reasons
        assert {r["issue"] for r in checks if "issue" in r} == set(result["preflight"]["execution_blockers"])
        assert sum(r["admission"] == "unconfirmed" for r in checks) == missing
        if missing:
            assert len(result["site_enrollment"]["nodes"]) == 2 and result["review_digest"] is None
            with pytest.raises(ValueError, match="审阅"):
                call("start", task_id=task_id, expected_digest=result["site_enrollment"]["review_digest"])
            assert not data.get(task_id).get("run_id") and not lock_count(data)
            del reasons[next(iter(reasons))]
        else:
            assert result["review_digest"] and result["preflight"]["ready_for_execution"]
    assert {action for _, action, _ in runtime.calls} == {"inventory", "admit"}


def test_local_resource_block_still_reports_missing_site_registration(host_site, monkeypatch):
    call, data, runtime, path = host_site
    task_id = call("create", **plan())["id"]
    config = json.loads(path.read_bytes())
    del config["nodes"]["node-1"]
    path.write_text(json.dumps(config), encoding="utf-8")
    original = DistributedService.preflight
    def denied(service, query):
        checked = original(service, query)
        return {**checked, "ready_for_review": False, "issues": ["GPU policy"]}
    monkeypatch.setattr(DistributedService, "preflight", denied)
    blocked = call("review", task_id=task_id)
    assert blocked["preflight"]["issues"] == ["GPU policy"]
    assert [(r["inventory"], r.get("issue_code")) for r in blocked["preflight"]["site_checks"]] == [
        ("unchecked", None), ("unchecked", "registration_missing")]
    assert not runtime.calls and not blocked["review_digest"] and not lock_count(data)


def test_missing_online_protocol_checks_both_sites_before_any_control_admission(host_site):
    call, data, runtime, _ = host_site
    task_id = call("create", **{**plan(), "pd_online_serving": True})["id"]
    def outdated(action, reply):
        if action == "serving_capability" and reply["scope"]["role"] == "prefill":
            reply["result"] = {"online_protocol": "unknown"}
    runtime.mutate = outdated
    blocked = call("review", task_id=task_id)
    assert [r.get("issue_code") for r in blocked["preflight"]["site_checks"]] == ["online_protocol", None]
    assert [r["admission"] for r in blocked["preflight"]["site_checks"]] == ["unconfirmed", "unchecked"]
    assert not blocked["review_digest"] and "site_enrollment" not in blocked and not lock_count(data)
    assert [action for _, action, _ in runtime.calls] == ["inventory", "inventory", "serving_capability", "serving_capability"]
    runtime.mutate = lambda *_: None
    assert call("review", task_id=task_id)["review_digest"]


def test_registration_change_during_pair_review_never_grants_old_pins(host_site):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    def rotate(action, reply):
        if action == "admit" and reply["scope"]["role"] == "decode":
            current = call("site-registration", server_id="node-0")
            call("site-save", server_id="node-0", server_revision=current["server_revision"], expected_version=current["version"],
                 control_uid=301, observer_uid=302)
    runtime.mutate = rotate
    with pytest.raises(ValueError, match="站点登记已变化"):
        call("review", task_id=task_id)
    assert not call("view", task_id=task_id).get("review") and not lock_count(data)


def test_last_pair_review_is_bound_to_the_draft_and_readable_without_contacting_sites(host_site):
    call, data, runtime, _ = host_site
    task_id = data.create(plan(), session_id="pair-session")["id"]
    def inspect(session="pair-session"):
        return data.infra.call_tool("distributed_inspect", session, "infra-lead", {"task_id": task_id})
    assert "last_site_review" not in inspect()
    for revision, failure in enumerate((None, "inventory", None), start=1):
        runtime.fail = failure
        reviewed = call("review", task_id=task_id)
        before = len(runtime.calls)
        read = inspect()
        summary = read["last_site_review"]
        assert set(summary) == {"site_checks", "checked_at", "review_revision"} and summary["review_revision"] == revision
        assert summary["checked_at"] > 0 and summary["site_checks"] == reviewed["preflight"]["site_checks"]
        assert read["ready_for_execution"] is False and bool(reviewed["review_digest"]) == (failure is None)
        assert call("inspect", task_id=task_id)["last_site_review"] == summary
        with pytest.raises(ValueError, match="another session"):
            inspect("unrelated-session")
        assert len(runtime.calls) == before and not lock_count(data)
    task = data.get(task_id)
    for changed in ({"review_revision": 1}, {"task_id": "0" * 32}, {"plan_digest": "a" * 64},
                    {"site_checks": [task["last_site_review"]["site_checks"][1]] * 2}):
        wrong = {**task, "last_site_review": {**task["last_site_review"], **changed}}
        with data.store.db() as db:
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(wrong), task_id))
        assert "last_site_review" not in inspect()
    assert len(runtime.calls) == before


def attention_dp_draft(data):
    from tests.test_pd_runtime_recipe import asymmetric_catalog

    ids = ("node-0", "node-1")
    assets = data.infra.assets.read()
    servers = {sid: data.registry.get(sid) for sid in ids}
    observations = {sid: data.infra.resources.latest(sid) for sid in ids}
    catalog = (data, servers, observations, assets["models"], assets["images"])
    raw = plan(asymmetric_catalog(catalog, [1, 3], [2, 6], dtype="bfloat16"))
    for node, image in zip(raw["nodes"], assets["images"], strict=True):
        node["ports"]["dist_init"] = 31004
        servers[node["server_id"]]["policy"]["network_ports"] = list(node["ports"].values())
        image["environment"]["cli_diagnostics"]["sglang_server_help"]["available_flags"].extend(
            ["--dp-size", "--ep-size", "--pp-size", "--enable-dp-attention", "--dist-init-addr", "--disable-radix-cache"])
    return raw


@pytest.mark.pilot_scenario("cross_node", workflow="attention_dp_draft")
def test_dp2_fixed_owner_recipe_binds_original_sources_and_refuses_legacy_admission(host_site, tmp_path, capsys):
    from pilot_infra.pd_attention_dp_sources import (
        ATTENTION_DP_WHEEL,
        attention_dp_candidate_sources,
        attention_dp_sources,
    )
    from pilot_infra.pd_participants import ATTENTION_DP_PENDING
    from pilot_infra.pd_site_collection import transfer_verification
    from pilot_infra.pd_site_docker import freeze_recipe
    from pilot_infra.store import digest

    call, data, runtime, _ = host_site
    raw = attention_dp_draft(data)
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    for action in ("preflight", "create"):
        business(["--root", str(tmp_path), "distributed", action, "--file", str(path), "--dp-protocol", "attention_dp2_tcp_v1"])
        result = json.loads(capsys.readouterr().out)
        if action == "preflight":
            assert result["ready_for_review"], result["issues"]
            assert not result["ready_for_execution"] and ATTENTION_DP_PENDING in result["execution_blockers"]
            assert [row["capacity_inputs"]["attention_tp_size"] for row in result["nodes"]] == [1, 1]
    task_id = result["id"]
    protocol = result["plan"]["pd_dp_protocol"]
    frozen = result["dp_review_material"]
    assert frozen["commands_sha256"] == digest(frozen["launch"])
    assert frozen["upstream_wheel_sha256"] == ATTENTION_DP_WHEEL and frozen["plan_digest"] == result["plan_digest"]
    assert frozen["upstream_sources"] == {role: attention_dp_sources(role) for role in ("prefill", "decode")}
    assert result["plan"]["max_concurrency"] == 1
    def inventory(action, reply):
        assert action == "inventory"
        scope = reply["scope"]
        node = next(n for n in raw["nodes"] if n["role"] == scope["role"])
        reply["result"]["pd_device_partition"] = {
            **{k: v for k, v in scope.items() if k != "server_id"}, "schema_version": 1, "inspection_complete": True,
            "physical_gpu_ids": node["gpu_ids"], "groups": [{"attention_dp_rank": i, "logical_gpus": [1-i]} for i in range(2)]}
        if scope["role"] == "prefill":
            for row in reply["result"]["pd_state_manifest"]["ranks"]:
                row["required_types"] = list(extra_state)
    runtime.mutate = inventory
    for extra_state in ([], ["mamba"]):
        reviewed = call("review", task_id=task_id)
        assert not reviewed["review_digest"] and "review" not in reviewed["task"] and "site_enrollment" not in reviewed
        checked = reviewed["preflight"]
        reason = "跨 DP 双组协议需要逐卡核验为纯 K/V 的 Prefill 状态清单" if extra_state else ATTENTION_DP_PENDING
        assert not checked["ready_for_execution"] and reason in checked["execution_blockers"]
        summary = checked["cross_dp_review"]
        assert summary["pd_dp_protocol"] == protocol and summary["material_sha256"] == digest(frozen)
        assert summary["commands_sha256"] == frozen["commands_sha256"]
        assert [r["reviewed_groups"][0]["gpu_ids"] for r in summary["roles"]] == [[3], [6]]
        assert summary == call("inspect", task_id=task_id)["cross_dp_review"]
        assert all(request["body"]["pd_dp_protocol"] == protocol for _, action, request in runtime.calls if action == "inventory")
        with pytest.raises(ValueError):
            call("start", task_id=task_id, expected_digest=digest(frozen))
    assert not lock_count(data) and all(action == "inventory" for _, action, _ in runtime.calls)
    for role in ("prefill", "decode"):
        exported = freeze_recipe(result["plan"], role, "/data/model")
        assert exported["purpose"] == "attention_dp_source_review" and exported["model_launch_authorized"] is False
        assert exported["plan"] == result["plan"]
        assert exported["dp_material_sha256"] == digest(frozen)
        assert exported["recipe"]["upstream_sources"] == attention_dp_sources(role)
        assert exported["recipe"]["dp_capture_sources"] == frozen["candidate_sources"][role] == attention_dp_candidate_sources(role)
        assert exported["recipe"]["material"]["commands"][role] == frozen["launch"]["commands"][role]
    wrong = {**result, "review": {"digest": "1"*64, "scope": {}}}
    assert not DistributedService.verified_evidence(wrong, {"passed": True})
    assert transfer_verification(wrong, {"transfer_verification": {"status": "verified"}})["status"] == "unconfirmed"
    changed = data.get(task_id)
    changed["dp_review_material"]["upstream_sources"]["decode"].clear()
    with data.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(changed), task_id))
    with pytest.raises(ValueError, match="源码摘要"):
        call("review", task_id=task_id)
    assert "review" not in data.get(task_id)


def dp2_collection_fixture():
    from pilot_infra.distributed_contracts import DistributedPlan
    from pilot_infra.pd_participants import attention_dp_material
    from pilot_infra.pd_site_probe import expected_word
    from pilot_infra.store import digest
    from tests.test_distributed_planning import tcp_plan
    from tests.test_pd_attention_dp_runtime import facts

    plan = tcp_plan()
    plan["pd_dp_protocol"] = "attention_dp2_tcp_v1"
    for node in plan["nodes"]:
        node["gpu_ids"] = [1, 3] if node["role"] == "prefill" else [2, 6]
        node["ports"]["dist_init"] = 31004
    plan = DistributedPlan.model_validate(plan).model_dump()
    material = attention_dp_material(plan)
    task = {"id": "a"*32, "run_id": "b"*32, "acceptance_probe_id": "e"*32, "plan": plan, "plan_digest": digest(plan),
            "execution_backend": "pd_site_v1", "dp_review_material": material, "site_readiness": {}, "status": "failed"}
    rows = []
    for i, node in enumerate(plan["nodes"]):
        identity = {"node_identity": str(i)*64, "executor_epoch": "1"*32, "image_digest": "sha256:"+"4"*64, "model_digest": "5"*64}
        partition = {**identity, "schema_version": 1, "inspection_complete": True, "plan_digest": task["plan_digest"], "role": node["role"],
                     "physical_gpu_ids": node["gpu_ids"], "groups": [{"attention_dp_rank": j, "logical_gpus": [j]} for j in (0, 1)]}
        row = {**identity, "server_id": node["server_id"], "role": node["role"], "pd_device_partition": partition,
               "pd_site_binding": {"control_uid": 801, "observer_uid": 802, "route_digest": str(i)*64, "protocol": "pilot-pd-site-v1"}}
        if node["role"] == "prefill":
            row["pd_state_manifest"] = {k: row[k] for k in ("model_digest", "image_digest", "node_identity")}
            row["pd_state_manifest"].update(schema_version=1, inspection_complete=True,
                ranks=[{"rank": j, "gpu_id": g, "required_types": []} for j, g in enumerate(node["gpu_ids"])])
        rows.append(row)
    scope = {"plan_digest": task["plan_digest"], "dp_material_sha256": digest(material), "commands_digest": material["commands_sha256"],
             "auxiliary_transport": "tcp", "nodes": rows}
    task["review"] = {"digest": digest(scope), "scope": scope}
    http = {"request_id": task["acceptance_probe_id"], "model": plan["served_model_name"], "path": "/v1/chat/completions",
            "status": 200, "output": expected_word(task["acceptance_probe_id"])}
    receipts = {}
    for i, (node, row) in enumerate(zip(plan["nodes"], rows, strict=True)):
        role = node["role"]
        window = facts(role)
        window["scope"] = {k: row[k] for k in ("role", "server_id", "node_identity", "model_digest", "image_digest", "executor_epoch")}
        window["scope"].update(task_id=task["id"], run_id=task["run_id"], review_digest=task["review"]["digest"], plan_digest=task["plan_digest"])
        engine = {"container_id": str(i+3)*64, "runtime_sha256": str(i+6)*64}
        for before in ("before", "after"):
            window[before]["engine_identity"] = engine
            for rank, gpu in zip(window[before]["ranks"], node["gpu_ids"], strict=True):
                rank["gpu_id"] = gpu
        window["engine_identity"] = engine
        ready = {**window["scope"], **engine, "state": "ready"}
        task["site_readiness"][node["server_id"]] = {"engine": ready}
        if role == "prefill":
            task["site_readiness"][node["server_id"]]["router"] = {**ready, "container_id": "9"*64}
        receipts[role] = {"engine_identity": engine, "dp2_diagnostic": window}
    return task, http, receipts


def test_dp2_host_binds_archived_windows_to_their_review_and_preserves_transport_gap(tmp_path):
    from pilot_infra.pd_evidence import ready_component_identity
    from pilot_infra.pd_participants import ATTENTION_DP_PENDING
    from pilot_infra.pd_site_adapter import PDSiteAdapter
    from pilot_infra.pd_site_collection import collection_digest, transfer_verification

    task, http, receipts = dp2_collection_fixture()
    with pytest.raises(ValueError, match=ATTENTION_DP_PENDING):
        PDSiteAdapter(tmp_path).verify_and_record(task, lambda _: None)
    prefill = task["plan"]["nodes"][0]
    raw = {"request_id": task["acceptance_probe_id"], "run_id": task["run_id"], "review_digest": task["review"]["digest"],
           "router_identity": ready_component_identity(task, prefill, "router"), "http": http,
           **{role: {"status": "collected", "receipt": record} for role, record in receipts.items()}}
    raw["transfer_verification"] = transfer_verification(task, raw)
    checked = raw["transfer_verification"]
    assert checked == {"status": "unconfirmed", "reason": "attention_dp_gateway_unconfirmed", "prefill_group": 1,
                       "decode_group": 0, "kv_bytes": 4, "aux_buffers": 1}
    receipt = collection_digest(raw)
    original = {**task, "evidence": {"site_collection_sha256": receipt}, "site_collection": raw}
    assert DistributedService._read_record(json.dumps(original))["site_collection"]["transfer_verification"] == checked
    for defect in ("task_id", "executor_epoch", "model", "marker", "physical_card", "active_group", "changed_content", "http", "scope", "commitment"):
        changed = copy.deepcopy(raw)
        window = changed["decode"]["receipt"]["dp2_diagnostic"]
        if defect in ("task_id", "executor_epoch"):
            window["scope"][defect] = "7"*32
        elif defect == "model":
            window["scope"]["model_digest"] = "8"*64
        elif defect == "marker":
            window["request_id"] = "3"*32
        elif defect == "physical_card":
            window["before"]["ranks"][0]["gpu_id"] = 4
            window["after"]["ranks"][0]["gpu_id"] = 4
        elif defect == "active_group":
            window["active_group"] = 1
        elif defect == "changed_content":
            window["packets"][-1]["event"]["content"]["payload_sha256"] = "d"*64
        elif defect == "http":
            changed["http"]["output"] = "other"
        elif defect == "scope":
            changed["review_digest"] = "f"*64
        verdict = transfer_verification({**task, **({"evidence": {"site_collection_sha256": "a"*64}} if defect == "commitment" else {})}, changed)
        assert verdict["status"] == "unconfirmed" and "prefill_group" not in verdict, defect
    assert not DistributedService.verified_evidence(original, {"passed": True})


def test_cross_dp_draft_reads_each_reviewed_role_without_granting_a_run(host_site, tmp_path, capsys):
    from pilot_infra.distributed_recipes import render_commands
    from pilot_infra.pd_participants import CROSS_DP_SITE_SCOPE
    from pilot_infra.pd_site_adapter import load_pd_site_adapter, site_check_row
    from tests.test_pd_runtime_recipe import runtime_plan

    call, data, runtime, _ = host_site
    draft = plan(runtime_plan())
    draft["pd_parallel"].update(dp_size=2, ep_size=2)
    for node, gpus in zip(draft["nodes"], ([1, 3], [2, 6]), strict=True):
        node["gpu_ids"] = gpus
        server = data.registry.get(node["server_id"])
        server["policy"].update(approvable_gpu_ids=gpus, network_ports=list(node["ports"].values()))
        observation = data.infra.resources.latest(node["server_id"])
        observation["gpus"] = [{**observation["gpus"][0], "index": gpu, "uuid": f"gpu-{gpu}"} for gpu in gpus]
    commands = render_commands(draft)
    for image in data.infra.assets.read()["images"]:
        flags = image["environment"]["cli_diagnostics"]
        flags["sglang_server_help"]["available_flags"] = sorted({
            arg for role in ("prefill", "decode") for arg in commands[role] if arg.startswith("--")})
        flags["sglang_router_help"]["available_flags"] = sorted({arg for arg in commands["router"] if arg.startswith("--")})
    task_id = call("create", **draft)["id"]
    static = call("preflight", **draft)
    assert static["ready_for_review"], static["issues"]
    requirements = static["cross_dp_review"]
    assert requirements["runtime_configured"] and all(row["reviewed_groups"] is None for row in requirements["roles"])
    prefill, decode = requirements["roles"]
    assert "bootstrap room" in prefill["required_request_evidence"][0] and "最终发送" in prefill["required_request_evidence"][1]
    assert "传输会话" in decode["required_request_evidence"][0] and "辅助槽" in decode["required_request_evidence"][1]
    assert "其余 Prefill" in prefill["required_request_evidence"][2] and "其余 Decode" in decode["required_request_evidence"][2]

    def inventory(action, reply):
        assert action == "inventory"
        scope = reply["scope"]
        node = next(n for n in draft["nodes"] if n["role"] == scope["role"])
        if scope["role"] == "decode" and missing_decode:
            return
        reply["result"]["pd_device_partition"] = {
            **{k: v for k, v in scope.items() if k != "server_id"}, "schema_version": 1, "inspection_complete": True,
            "physical_gpu_ids": node["gpu_ids"], "groups": [{"attention_dp_rank": i, "logical_gpus": [1-i]} for i in range(2)]}

    runtime.mutate = inventory
    for missing_decode in (True, False, True):
        reviewed = call("review", task_id=task_id)
        checked = reviewed["preflight"]
        assert not checked["ready_for_execution"] and reviewed["review_digest"] is None
        result = checked["cross_dp_review"]
        assert result["builtin_site_scope"] == CROSS_DP_SITE_SCOPE
        source, target = (row["reviewed_groups"] for row in result["roles"])
        assert source == [{"attention_dp_rank": 0, "gpu_ids": [3]}, {"attention_dp_rank": 1, "gpu_ids": [1]}]
        if missing_decode:
            assert target is None and checked["site_checks"][1]["issue_code"] == "inventory_unconfirmed"
        else:
            assert target == [{"attention_dp_rank": 0, "gpu_ids": [6]}, {"attention_dp_rank": 1, "gpu_ids": [2]}]
            assert CROSS_DP_SITE_SCOPE in checked["execution_blockers"]
        before = len(runtime.calls)
        inspected = call("inspect", task_id=task_id)
        assert result == inspected["cross_dp_review"] and inspected["formal_execution_blocker"] == CROSS_DP_SITE_SCOPE
        agent = data.infra.call_tool("distributed_inspect", "session", "infra-lead", {"task_id": task_id})
        assert agent["cross_dp_review"] == result
        business(["--root", str(tmp_path), "distributed", "inspect", "--task-id", task_id])
        assert json.loads(capsys.readouterr().out)["cross_dp_review"] == result
        with pytest.raises(ValueError):
            call("start", task_id=task_id, expected_digest="a"*64)
        assert len(runtime.calls) == before and not lock_count(data)
    old = data.get(task_id)
    for stale in (True, False):
        if stale:
            old["last_site_review"]["dp_inventories"][0]["pd_device_partition"]["executor_epoch"] = "c"*32
        else:
            del old["last_site_review"]["dp_inventories"]
        with data.store.db() as db:
            db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(old), task_id))
        assert all(row["reviewed_groups"] is None for row in call("inspect", task_id=task_id)["cross_dp_review"]["roles"])

    builtin = load_pd_site_adapter(tmp_path)
    class CustomAdapter:
        def __getattr__(self, name):
            return getattr(builtin, name)

        def preflight(self, candidate, checked):
            return [site_check_row(node, "verified", "verified") for node in candidate["plan"]["nodes"]]

    missing_decode = False
    custom = DistributedService(data.infra, adapter=CustomAdapter())
    approved = custom.review(task_id)
    assert approved["review_digest"] and approved["preflight"]["ready_for_execution"]
    assert "dp_inventories" not in approved["task"]["last_site_review"]
    read = custom.inspect_for_agent({"task_id": task_id})
    assert read["cross_dp_review"] == approved["preflight"]["cross_dp_review"]
    assert all(row["reviewed_groups"] for row in read["cross_dp_review"]["roles"])
    assert read["formal_execution_blocker"] is None and not lock_count(data)


def test_cli_formal_start_uses_same_owner_host_and_exact_review(tmp_path, monkeypatch, capsys):
    calls = []
    def owner(root, api, operation, payload, **options):
        calls.append((root, api, operation, payload))
        return {"status": "starting"}
    monkeypatch.setattr("pilot_host.owner_rpc.owner_request", owner)
    argv = ["--root", str(tmp_path), "distributed", "start", "--task-id", "a" * 32]
    with pytest.raises(SystemExit):
        business(argv)
    business([*argv, "--review-digest", "b" * 64])
    assert json.loads(capsys.readouterr().out) == {"status": "starting"}
    assert calls == [(tmp_path, "pilot-infra-api", "distributed-start",
                      {"task_id": "a" * 32, "expected_digest": "b" * 64})]
    business(["--root", str(tmp_path), "distributed", "online-target", "--task-id", "a" * 32])
    assert calls[-1] == (tmp_path, "pilot-infra-api", "distributed-online-target", {"task_id": "a" * 32})


def test_cli_online_comparison_uses_the_global_owner_rpc_for_steps_and_rereads(tmp_path, monkeypatch, capsys):
    calls = []
    def owner(root, api, operation, payload, **options):
        calls.append((root, api, operation, payload))
        return {"submitted": operation}

    monkeypatch.setattr("pilot_host.owner_rpc.owner_request", owner)
    prefix = ["--root", str(tmp_path), "serving"]
    record = {"comparison_id": "1" * 32, "step": 2}
    path = tmp_path / "step.json"
    path.write_text(json.dumps(record), encoding="utf-8")
    with pytest.raises(SystemExit):
        business([*prefix, "compare-step", "--task-id", "2" * 32, "--file", str(path)])
    business([*prefix, "compare-step", "--file", str(path)])
    assert json.loads(capsys.readouterr().out) == {"submitted": "serving-compare-step"}
    business([*prefix, "compare-list"])
    assert json.loads(capsys.readouterr().out) == {"submitted": "serving-compare-list"}
    assert calls == [(tmp_path, "pilot-infra-api", "serving-compare-step", record),
                     (tmp_path, "pilot-infra-api", "serving-compare-list", {})]


def test_confirmed_launch_cannot_settle_as_never_submitted(host_site):
    call, data, runtime, _ = host_site
    draft = call("create", **plan())
    task_id = draft["id"]
    review = call("review", task_id=task_id)
    running = call("start", task_id=task_id, expected_digest=review["review_digest"])
    assert running["site_submissions"] == ["node-0", "node-1"]
    witness = running["evidence"]["site_generations"]
    assert set(witness) == {"router", "prefill", "decode"}
    for component in witness:
        changed = copy.deepcopy(running["evidence"])
        changed["site_generations"][component]["runtime_sha256"] = "9" * 64
        assert not data.verified_evidence(running, changed)
    earlier = dict(running["evidence"])
    earlier.pop("site_generations")
    assert not data.verified_evidence(running, earlier)
    def forget_launch(action, reply):
        if action == "settle" and reply["scope"]["role"] == "decode":
            reply["result"].update(submitted=False, baseline_sha256=None)
    runtime.mutate = forget_launch
    result = call("stop", task_id=task_id)
    assert result["status"] == "unknown" and lock_count(data) == 6
    assert result["cleanup_receipts"]["node-0"]["restored"]
    assert not result["cleanup_receipts"]["node-1"]["restored"]
    runtime.mutate = lambda *_: None
    assert call("recover", task_id=task_id)["restored"] and lock_count(data) == 0


def test_offline_observers_cannot_hold_node_containers_or_confirm_restoration(host_site):
    call, data, runtime, _ = host_site
    task_id = call("create", **plan())["id"]
    review = call("review", task_id=task_id)
    running = call("start", task_id=task_id, expected_digest=review["review_digest"])
    assert running["status"] == "running"
    runtime.fail = "close_observation"
    first = len(runtime.calls)
    unknown = call("stop", task_id=task_id)
    assert unknown["status"] == "unknown" and not unknown["restored"] and lock_count(data) == 6
    assert [action for _, action, _ in runtime.calls[first:]] == [
        "fence", "fence", "settle", "settle", "close_observation", "close_observation"]
    assert {node for node, action, _ in runtime.calls[first:] if action == "settle"} == set(running["server_ids"])
    runtime.fail = "restoration"
    unknown = call("recover", task_id=task_id)
    assert unknown["status"] == "unknown" and not unknown["restored"] and lock_count(data) == 6
    for _, action, request in runtime.calls[first:]:
        assert request["scope"]["run_id"] == running["run_id"] and request["body"] == {}
        assert action in {"fence", "settle", "close_observation", "restoration"}
    runtime.fail = None
    restored = call("recover", task_id=task_id)
    assert restored["status"] == "stopped" and restored["restored"] and not lock_count(data)
    assert all(row["before_sha256"] == row["after_sha256"] for row in restored["cleanup_receipts"].values())
    assert sum(action == "probe" for _, action, _ in runtime.calls) == 1


@pytest.fixture
def online_pd(host_site, tmp_path, monkeypatch):
    call, data, site, _ = host_site
    local_manifest = json.loads((tmp_path / ".local/infra-assets.json").read_text())["models"][0]["manifest_digest"]
    assets = data.infra.assets.read()
    for model, image in zip(assets["models"], assets["images"], strict=True):
        model["manifest_digest"] = image["environment"]["probe_model"]["manifest_digest"] = local_manifest
    topology = {**plan(), "pd_online_serving": True}
    for node in topology["nodes"]:
        gpu = node["gpu_ids"][0] + 4
        server = data.registry.get(node["server_id"])
        server["policy"]["approvable_gpu_ids"].append(gpu)
        server["policy"]["network_ports"].extend(p + 200 for p in node["ports"].values())
        devices = data.infra.resources.latest(node["server_id"])["gpus"]
        devices.append({**devices[0], "index": gpu, "uuid": f"gpu-{gpu}"})
    task_id = data.create(topology, session_id="private-pd")["id"]
    scope = call("review", task_id=task_id)["review_digest"]
    task = call("start", task_id=task_id, expected_digest=scope)
    assert task["status"] == "running" and data.verified_evidence(task, task["evidence"])
    events = []
    state = {"result": "succeeded"}
    protocols = {}
    original = FleetTransport.observe_files

    def exchange(self, server, command, arguments, timeout):
        req = arguments["request"]
        action, role = req["action"], req["scope"]["role"]
        if not action.startswith("serving_") or action == "serving_capability":
            return original(self, server, command, arguments, timeout)
        events.append((action, role, req["body"].get("attempt")))
        selected = data.get(req["scope"]["task_id"])
        assert req["scope"]["run_id"] == selected["run_id"] and arguments["uid"] == 102
        if action == "serving_identity":
            ids = selected["evidence"]["site_generations"]
            result = {"components": {"engine": ids[role], **({"router": ids["router"]} if role == "prefill" else {})}}
            if state.get("drift") == role:
                result["components"]["engine"] = {**ids[role], "runtime_sha256": "a" * 64}
        elif action == "serving_begin":
            assert role == "prefill" and req["body"]["deadline"] <= selected["deadline"]
            body = req["body"]
            payload = generation_body(selected["plan"]["served_model_name"], body["attempt"], base64.b64decode(body["prompt_b64"]).decode(),
                                      body["max_tokens"], stream=True)
            protocols[body["attempt"]] = generation_protocol(payload, encode_generation(payload))
            if hook := state.get("begin"):
                hook()
            result = {"status": "running"}
        elif action == "serving_cancel":
            result = {"status": "cancelled"}
        else:
            assert action == "serving_read" and role == "prefill"
            result = {"status": state["result"]}
            if state["result"] == "succeeded":
                result.update(text="4", sample={"output_chars": 1, "content_chunks": 1, "ttft_ms": 2.,
                              "tpot_estimate_ms": None, "output_sha256": hashlib.sha256(b"4").hexdigest(),
                              "prompt_tokens": state.get("prompt_tokens", 8), "completion_tokens": 1, "generation_protocol": protocols[req["body"]["attempt"]],
                              **({"finish_reason": state["finish_reason"]} if state.get("finish_reason") else {})})
                if state.get("wrong_wire"):
                    result["sample"]["generation_protocol"] = {**protocols[req["body"]["attempt"]], "wire_sha256": "0" * 64}
        return {**{k: req[k] for k in ("protocol", "action", "scope", "nonce")}, "result": result}

    monkeypatch.setattr(FleetTransport, "observe_files", exchange)
    def owner(operation, **args):
        return HostDomain(tmp_path).call("infra-serving-" + operation, role="owner", arguments=args)
    return call, owner, data, site, task, state, events


@pytest.mark.pilot_scenario("cross_node")
def test_tcp_request_cannot_admit_rdma_or_reopen_as_verified_rdma(online_pd):
    from pilot_infra.pd_site_collection import collection_digest
    from pilot_infra.store import digest
    from tests.test_distributed_planning import plan as rdma_plan

    call, _, domain, site, tcp, _, online_events = online_pd
    assert call("online-target", task_id=tcp["id"])["run_id"] == tcp["run_id"]
    assert call("stop", task_id=tcp["id"])["restored"] and lock_count(domain) == 0
    site.calls.clear()
    online_events.clear()
    draft = call("create", **{**rdma_plan(), "request_id": "rdma-comparison"})
    review = call("review", task_id=draft["id"])
    assert review["review_digest"] is None and not review["preflight"]["ready_for_execution"]
    assert "RDMA" in review["preflight"]["execution_blockers"][0]
    assert all(action == "inventory" for _, action, _ in site.calls) and lock_count(domain) == 0

    scope = domain._scope(draft, review["preflight"])
    old = json.dumps(tcp).replace(tcp["id"], draft["id"]).replace(tcp["plan_digest"], draft["plan_digest"])
    legacy = json.loads(old.replace(tcp["review"]["digest"], digest(scope)))
    legacy["plan"], legacy["review"]["scope"] = draft["plan"], scope
    legacy["evidence"]["site_collection_sha256"] = collection_digest(legacy["site_collection"])
    assert legacy["site_collection"]["transfer_verification"]["status"] == "verified"
    assert legacy["review"]["digest"] == digest(scope) and scope["plan_digest"] == digest(legacy["plan"])
    with domain.store.db() as db:
        db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(legacy), draft["id"]))
    stored = call("view", task_id=draft["id"])
    formal = call("inspect", task_id=draft["id"], run_id=tcp["run_id"])["formal_run"]
    expected = {"status": "unconfirmed", "reason": "rdma_request_evidence_missing"}
    assert stored["site_collection"]["transfer_verification"] == formal["transfer_verification"] == expected
    assert not domain.verified_evidence(stored, stored["evidence"]) and not formal["request_verified"]
    with pytest.raises(ValueError, match="Online PD"):
        call("online-target", task_id=draft["id"])
    assert not online_events and lock_count(domain) == 0


@pytest.mark.pilot_scenario("online_optimization")
def test_private_pd_online_traffic_drain_and_reopen(online_pd, tmp_path):
    call, owner, domain, _, task, state, events = online_pd
    tid, sid = task["id"], "reasoning"
    target = call("online-target", task_id=tid)
    allocation = [{"server_id": n["server_id"], "gpu_ids": n["gpu_ids"], "role": n["role"]} for n in task["plan"]["nodes"]]
    assert target["run_id"] == task["run_id"] and target["allocated_nodes"] == allocation
    with pytest.raises(ValueError, match="session"):
        HostDomain(tmp_path).call("infra-distributed-online-target", session_id="unrelated", role="owner", arguments={"task_id": tid})
    assert owner("scope", action="create", input={"service_id": sid, "task_id": tid}) == [
        {"kind": "distributed_pd", "task_id": tid, "session_id": "private-pd"}]
    created = owner("create", service_id=sid, task_id=tid, policy={"max_gpus": 2})
    assert created["members"][0]["allocated_nodes"] == allocation and created["model_digest"] == target["model_digest"]
    with pytest.raises(ValueError, match="Retire"):
        call("stop", task_id=tid)
    from pilot_infra.service import InfraService

    host = InfraService(tmp_path)
    assert host.call_tool("serving_status", "private-pd", "infra-lead", {})["services"][0]["members"][0]["task_id"] == tid
    assert host.dispatch("infra-serving-list", "private-pd", "owner", {})["services"][0]["model_digest"] == target["model_digest"]
    assert host.dispatch("infra-serving-list", "unrelated", "owner", {})["services"] == []
    with pytest.raises(ValueError, match="session"):
        host.dispatch("infra-serving-view", "unrelated", "owner", {"service_id": sid})
    with pytest.raises(ValueError):
        host.call_tool("serving_status", "unrelated", "infra-lead", {})
    def drain():
        owner("retire", service_id=sid, expected_revision=created["revision"], request_id="drain")
        waiting = owner("reconcile", service_id=sid)
        assert waiting["lifecycle"] == "retiring" and waiting["members"][0]["phase"] == "ready"
        assert domain.get(tid)["status"] == "running" and lock_count(domain) == 6
    state["begin"] = drain
    args = {"service_id": sid, "request_id": "math", "prompt": "2 + 2?", "max_tokens": 4, "expected_output": "4"}
    receipt = owner("generate", **args)
    assert receipt["status"] == "succeeded" and receipt["text"] == "4" and receipt["deployment"]["allocated_nodes"] == allocation
    assert receipt["deployment"]["run_id"] == task["run_id"] and receipt["identity_after_stream"]
    replay = owner("generate", **args)
    assert replay["attempt_id"] == receipt["attempt_id"] and "text" not in replay and "2 + 2?" not in json.dumps(replay)
    assert sum(action == "serving_begin" for action, _, _ in events) == 1
    retired = owner("reconcile", service_id=sid)
    assert retired["lifecycle"] == "retired" and not lock_count(domain)
    ledger = retired["members"][0]["task_allocation"]
    assert ledger["status"] == "settled" and ledger["intervals"] == sum(len(n["gpu_ids"]) for n in allocation)
    assert ledger["online_requests"]["quality_passed"] == ledger["online_requests"]["assigned"] == 1
    assert ledger["online_requests"]["gpu_seconds_per_success"] == ledger["gpu_seconds"] > 0
    stopped = domain.get(tid)
    assert stopped["run_id"] == task["run_id"] and all(v["restored"] for v in stopped["cleanup_receipts"].values())


@pytest.mark.parametrize("original", ["succeeded", "failed", "cancelled", "unknown", "wrong_wire"])
def test_online_pd_reads_only_original_attempt_or_fences_both_nodes(online_pd, original):
    _, owner, domain, site, task, state, events = online_pd
    tid, sid = task["id"], "recovery"
    group = owner("create", service_id=sid, task_id=tid)
    state["result"] = "unknown"
    args = {"service_id": sid, "request_id": "disconnect", "prompt": "sum", "max_tokens": 4}
    uncertain = owner("generate", **args)
    assert uncertain["status"] == "unknown" and uncertain["pd_dispatch_intent"]
    assert owner("view", service_id=sid)["members"][0]["phase"] == "uncertain"
    assert owner("generate", **args)["attempt_id"] == uncertain["attempt_id"]
    state["wrong_wire"] = original == "wrong_wire"
    state["result"] = "succeeded" if state["wrong_wire"] else original
    result = owner("reconcile", service_id=sid)
    assert result["members"][0]["phase"] == ("ready" if original == "succeeded" else "uncertain")
    receipt = owner("view", service_id=sid, request_id="disconnect")["receipt"]
    assert ("generation_protocol" in receipt) == (original == "succeeded")
    assert {a for _, _, a in events if a} == {uncertain["attempt_id"]}
    assert sum(action == "serving_begin" for action, _, _ in events) == 1
    owner("retire", service_id=sid, expected_revision=group["revision"], request_id="retire")
    site.fail = "restoration"
    assert owner("reconcile", service_id=sid)["members"][0]["phase"] == "uncertain" and lock_count(domain) == 6
    site.fail = None
    assert owner("reconcile", service_id=sid)["lifecycle"] == "retired" and not lock_count(domain)


@pytest.mark.parametrize("defect", ["approval", "receipt", "lock", "generation", "lease", "permission"])
def test_online_pd_refuses_invalid_acceptance_or_each_node_binding(online_pd, defect):
    call, owner, domain, _, task, state, events = online_pd
    tid = task["id"]
    if defect == "generation":
        state["drift"] = "decode"
    elif defect == "permission":
        domain.registry.get("node-1")["policy"]["approvable_gpu_ids"] = []
    else:
        with domain.store.db() as db:
            if defect == "lock":
                db.execute("DELETE FROM locks WHERE resource='node-1:gpu:1'")
            else:
                if defect == "approval":
                    task["plan"].pop("pd_online_serving")
                elif defect == "receipt":
                    del task["site_collection"]["decode"]["receipt"]["ranks"][0]["received_content"]
                else:
                    task["deadline"] = 1
                db.execute("UPDATE pd_tasks SET data=? WHERE id=?", (json.dumps(task), tid))
    with pytest.raises(ValueError):
        call("online-target", task_id=tid)
    with pytest.raises(ValueError):
        owner("create", service_id="invalid", task_id=tid)
    assert not owner("list")["services"] and all(action != "serving_begin" for action, _, _ in events)


@pytest.mark.pilot_scenario("online_optimization")
@pytest.mark.parametrize("expire", [False, True], ids=["quality-gate", "original-leases"])
def test_partitioned_pd_canary_routes_rolls_back_and_releases_only_its_devices(online_pd, tmp_path, monkeypatch, expire):
    from pilot_infra import serving_control
    from pilot_infra.service import InfraService
    from tests.test_serving_control import route_ids

    call, owner, domain, _, first, _, events = online_pd
    topology = {**copy.deepcopy(first["plan"]), "request_id": "second-acceptance"}
    for node in topology["nodes"]:
        node["gpu_ids"] = [node["gpu_ids"][0] + 4]
        node["ports"] = {k: p + 200 for k, p in node["ports"].items()}
    second = domain.create(topology, session_id="private-pd")["id"]
    scope = call("review", task_id=second)["review_digest"]
    second_run = call("start", task_id=second, expected_digest=scope)
    assert second_run["status"] == "running" and lock_count(domain) == 12
    owner("create", service_id="chat", task_id=first["id"], policy={"max_gpus": 4})
    with pytest.raises(ValueError, match="standby"):
        owner("scale", service_id="chat", task_ids=[first["id"]], standby_task_ids=[second], request_id="standby", expected_revision=1)
    owner("release", service_id="chat", candidate_task_id=second, steps=[50, 100], min_samples=1, min_quality_rate=1.0,
          expected_revision=1, request_id="rollout")
    if expire:
        with monkeypatch.context() as expired:
            expired.setattr(serving_control, "time", SimpleNamespace(time=lambda: max(first["deadline"], second_run["deadline"]) + 1))
            owner("reconcile", service_id="chat")
            group = owner("reconcile", service_id="chat")
            assert group["release"]["state"] == "expired" and not lock_count(domain)
        replacement = domain.create({**topology, "request_id": "new-lease"}, session_id="private-pd")["id"]
        scope = call("review", task_id=replacement)["review_digest"]
        fresh = call("start", task_id=replacement, expected_digest=scope)
        group = owner("scale", service_id="chat", task_ids=[replacement], request_id="replace", expected_revision=group["revision"])
        receipt = owner("generate", service_id="chat", request_id="fresh", prompt="sum", max_tokens=4)
        assert receipt["status"] == "succeeded" and receipt["deployment"]["run_id"] == fresh["run_id"]
        owner("retire", service_id="chat", request_id="finish", expected_revision=group["revision"])
        assert owner("reconcile", service_id="chat")["lifecycle"] == "retired" and not lock_count(domain)
        return
    for lane, rid in route_ids().items():
        result = owner("generate", service_id="chat", request_id=rid, prompt="sum", max_tokens=4, expected_output="5" if lane == "canary" else "4")
        expected = second_run if lane == "canary" else first
        assert result["lane"] == lane and result["status"] == "succeeded" and result["deployment"]["run_id"] == expected["run_id"]
    view = owner("reconcile", service_id="chat")
    assert view["release"]["state"] == "rolled_back" and view["release"]["reason"] == "quality_rate"
    own = InfraService(tmp_path).call_tool("serving_status", "private-pd", "infra-lead", {})["services"]
    assert len(own) == 1 and own[0]["metrics"]["sample_count"] == len(own[0]["members"]) == 2
    rolls = owner("reconcile", service_id="chat")
    assert rolls["members"][1]["phase"] == "released" and domain.get(first["id"])["status"] == "running"
    assert domain.get(second)["restored"] and lock_count(domain) == 6
    owner("retire", service_id="chat", expected_revision=rolls["revision"], request_id="retire")
    assert owner("reconcile", service_id="chat")["lifecycle"] == "retired" and not lock_count(domain)
    assert sum(action == "serving_begin" for action, _, _ in events) == 2


def test_online_pd_cancellation_holds_capacity_until_original_attempt_is_settled(online_pd):
    _, owner, domain, _, task, state, events = online_pd
    sid = "cancel"
    group = owner("create", service_id=sid, task_id=task["id"], policy={"per_replica": 5, "max_queue": 0})
    arrivals = threading.Barrier(task["plan"]["max_concurrency"] + 1)
    resume = threading.Event()
    def hold():
        arrivals.wait(10)
        assert resume.wait(10)
    state["begin"] = hold
    def generate(index):
        return owner("generate", service_id=sid, request_id=f"r-{index}", prompt="sum", max_tokens=4)
    with ThreadPoolExecutor(max_workers=task["plan"]["max_concurrency"]) as pool:
        active = [pool.submit(generate, index) for index in range(task["plan"]["max_concurrency"])]
        try:
            arrivals.wait(10)
            assert generate(99)["reason"] == "queue_full"
            assert owner("cancel", service_id=sid, request_id="r-0")["cancel_requested"]
        finally:
            resume.set()
        assert active[0].result()["status"] == "cancelled"
        assert all(future.result()["status"] == "succeeded" for future in active[1:])
    state["result"] = "cancelled"
    assert owner("reconcile", service_id=sid)["members"][0]["phase"] == "uncertain"
    assert lock_count(domain) == 6 and sum(action == "serving_begin" for action, _, _ in events) == len(active)
    owner("retire", service_id=sid, expected_revision=group["revision"], request_id="finish")
    assert owner("reconcile", service_id=sid)["lifecycle"] == "retired" and not lock_count(domain)


def test_online_pd_maintenance_reclaims_expired_lease_without_extending_it(online_pd, monkeypatch, tmp_path):
    from pilot_infra import serving_control, serving_requests
    from pilot_infra.service import InfraService

    _, owner, data, _, task, _, events = online_pd
    owner("create", service_id="lease", task_id=task["id"])
    control = serving_control.ServingControl(InfraService(tmp_path))
    assert "lease" not in control.maintenance_candidates()
    clock = SimpleNamespace(time=lambda: task["deadline"] + 1, monotonic=time.monotonic, perf_counter=time.perf_counter, sleep=time.sleep)
    for mod in (serving_control, serving_requests):
        monkeypatch.setattr(mod, "time", clock)
    assert control.maintenance_candidates() == ["lease"]
    assert owner("generate", service_id="lease", request_id="late", prompt="sum", max_tokens=4)["reason"] == "no_healthy_replica"
    assert owner("reconcile", service_id="lease")["members"][0]["reason"] == "pd_lease_expired"
    assert owner("reconcile", service_id="lease")["members"][0]["phase"] == "released"
    assert not lock_count(data) and data.get(task["id"])["deadline"] == task["deadline"]
    assert not any(action == "serving_begin" for action, _, _ in events)


@pytest.mark.parametrize("pd_origin", [False, True], ids=["ordinary-to-pd", "pd-to-ordinary"])
@pytest.mark.pilot_scenario("online_optimization", workflow="ordinary_pd_rollout")
def test_shared_model_rollout_between_ordinary_and_pd_serving(online_pd, tmp_path, monkeypatch, pd_origin):
    from pilot_infra.service import InfraService
    from tests.test_serving_control import route_ids, serving_lifecycle

    _, _, domain, _, task, _, events = online_pd
    host = InfraService(tmp_path, spawn_jobs=False)
    with serving_lifecycle(tmp_path, monkeypatch, {}, host) as runtime:
        _, deploy, job, _, arrivals, stopped, *_ = runtime
        ordinary = deploy(7)
        pd = task["id"]
        baseline, candidate = (pd, ordinary) if pd_origin else (ordinary, pd)
        def owner(action, **args):
            return host.dispatch("infra-serving-" + action, "", "owner", {"service_id": "chat", **args})
        group = owner("create", task_id=baseline, policy={"max_gpus": 3})
        pins = {}
        if pd_origin:
            query = {"expected_revision": group["revision"]}
            for action, args in (("candidates", query), ("target", {**query, "task_id": ordinary})):
                with pytest.raises(ValueError, match="global Owner"):
                    host.dispatch("infra-serving-" + action, "private-pd", "owner", {"service_id": "chat", **args})
                with pytest.raises(ValueError, match="Owner"):
                    host.dispatch("infra-serving-" + action, "", "infra-lead", {"service_id": "chat", **args})
            stored = host.store.get(ordinary)["state"]["candidates"]
            host.store.update(ordinary, candidates=[{**c, "model_manifest_digest": "0" * 64} for c in stored])
            assert owner("candidates", **query)["candidates"] == []
            with pytest.raises(ValueError, match="no longer matches"):
                owner("target", **query, task_id=ordinary)
            host.store.update(ordinary, candidates=stored)
            listed = owner("candidates", **query)
            assert [r["task_id"] for r in listed["candidates"]] == [ordinary]
            verified = owner("target", **query, task_id=ordinary)
            assert verified["test_id"] == listed["candidates"][0]["test_id"] and verified["model_digest"] == group["model_digest"]
            with pytest.raises(ValueError, match="changed after acceptance"):
                owner("release", candidate_task_id=candidate, **query, request_id="outdated-selection",
                      expected_candidate={"task_id": candidate, "sha256": "0" * 64})
            pins = {"expected_candidate": {"task_id": candidate, "sha256": verified["sha256"]}}
            host.store.update(ordinary, deadline_epoch=verified["deadline"] + 60)
            with pytest.raises(ValueError, match="changed after acceptance"):
                owner("release", candidate_task_id=candidate, **query, request_id="changed-lease", **pins)
            host.store.update(ordinary, deadline_epoch=verified["deadline"])
        group = owner("release", candidate_task_id=candidate, expected_revision=group["revision"], request_id="rollout",
                      steps=[50, 100], min_samples=1, min_quality_rate=1.0, **pins)
        assert group["model_digest"] == task["review"]["scope"]["nodes"][0]["model_digest"]
        assert sum(m.get("backend") == "pd_site_v1" for m in group["members"]) == 1
        with pytest.raises(ValueError, match="session"):
            host.dispatch("infra-serving-view", "private-pd", "owner", {"service_id": "chat"})
        for lane, rid in route_ids().items():
            target = baseline if lane == "baseline" else candidate
            result = owner("generate", request_id=rid, prompt="sum", expected_output="4" if pd_origin else "ok", max_tokens=4)
            assert result["status"] == "succeeded" and result["lane"] == lane and result["task_id"] == target
            assert result["text"] == ("4" if target == pd else "ok")
            if target == pd:
                assert result["deployment"]["run_id"] == task["run_id"] and len(result["deployment"]["allocated_nodes"]) == 2
            else:
                assert result["deployment"]["allocated_gpu_ids"] == [7]
        assert len(arrivals) == 1 and sum(a == "serving_begin" for a, _, _ in events) == 1
        assert owner("reconcile")["release"]["reason"] == "quality_rate"
        own = host.call_tool("serving_status", "private-pd", "infra-lead", {})["services"][0]
        assert own["metrics"]["sample_count"] == 1 and ordinary not in json.dumps(own)
        group = owner("reconcile")
        member = next(m for m in group["members"] if m["task_id"] == candidate)
        if candidate == ordinary:
            assert member["phase"] == "stopping"
            job(member["job_id"])
            group = owner("reconcile")
        assert next(m for m in group["members"] if m["task_id"] == candidate)["phase"] == "released"
        receipt = owner("generate", request_id="rollback-traffic", prompt="sum", max_tokens=4)
        assert receipt["status"] == "succeeded" and receipt["task_id"] == baseline
        owner("retire", expected_revision=group["revision"], request_id="retirement")
        group = owner("reconcile")
        if baseline == ordinary:
            job(next(m["job_id"] for m in group["members"] if m["task_id"] == ordinary))
            group = owner("reconcile")
        assert group["lifecycle"] == "retired" and stopped == [ordinary] and domain.get(pd)["restored"] and not lock_count(domain)
