"""Verify fixed-size cross-node MUSA batch transfers from owned helper observations."""

import hashlib
import json
import math
import re
from functools import lru_cache

from .store import digest

BLOCK_BYTES = 512 * 1024
BLOCKS = 12
BYTES_PER_RANK = BLOCKS * BLOCK_BYTES
ROLES = ("prefill", "decode")
HASH_FIELDS = ("source_before", "source_after", "destination_before", "destination_after")
RANK_FIELDS = {"rank", "source_gpu", "destination_gpu", *HASH_FIELDS, "status", "seconds",
               "source_exited", "destination_exited", "source_mapped", "destination_mapped"}


def _hex(value, size):
    return isinstance(value, str) and len(value) == size and bool(re.fullmatch("[0-9a-f]+", value))


def round_challenge(challenge, count):
    if not _hex(challenge, 32) or type(count) is not int or not 1 <= count <= 8:
        raise ValueError("Invalid batch benchmark challenge or rank count")
    return hashlib.sha256(f"{challenge}/{count}".encode("ascii")).hexdigest()[:32]


def expected_digest(run_id, nonce, role, rank):
    if (not _hex(run_id, 32) or not _hex(nonce, 32) or role not in ROLES
            or type(rank) is not int or not 0 <= rank < 8):
        raise ValueError("Invalid batch benchmark payload binding")
    return _buffer_digest(f"pilot-state-batch-v1/{run_id}/{nonce}/{role}/{rank}".encode("ascii"))


@lru_cache(maxsize=192)
def _buffer_digest(seed):
    return hashlib.sha256(hashlib.shake_256(seed).digest(BYTES_PER_RANK)).hexdigest()


def verify_benchmark(result, *, run_id, challenge, worker_sha256, native_sha256, recipes, gpu_ids):
    """Check a single-rank control and the reviewed multi-rank batch with independent receiver digests."""
    if (not _hex(run_id, 32) or not _hex(challenge, 32) or not _hex(worker_sha256, 64) or not _hex(native_sha256, 64)
            or type(recipes) is not dict or set(recipes) != set(ROLES)
            or any(not _hex(v, 64) for v in recipes.values()) or type(gpu_ids) is not dict or set(gpu_ids) != set(ROLES)):
        raise ValueError("Invalid reviewed benchmark scope")
    for ids in gpu_ids.values():
        if (type(ids) is not list or not 1 <= len(ids) <= 8 or any(type(i) is not int or not 0 <= i <= 127 for i in ids)
                or len(set(ids)) != len(ids)):
            raise ValueError("Invalid reviewed benchmark devices")
    binding = {"run_id":run_id, "challenge":challenge, "worker_sha256":worker_sha256,
               "native_sha256":native_sha256, "recipes":dict(recipes)}
    if (type(result) is not dict or set(result) != {*binding, "rounds"}
            or any(result[k] != v for k,v in binding.items())):
        raise ValueError("Benchmark reply changed its run, challenge or reviewed material")
    count = min(len(ids) for ids in gpu_ids.values())
    counts = [1] if count == 1 else [1, count]
    if type(result["rounds"]) is not list or len(result["rounds"]) != len(counts):
        raise ValueError("Expected exactly the reviewed benchmark rounds")
    rounds = []
    for expected_count, item in zip(counts, result["rounds"], strict=True):
        nonce = round_challenge(challenge, expected_count)
        if (type(item) is not dict or set(item) != {"ranks"} or type(item["ranks"]) is not list
                or len(item["ranks"]) != expected_count):
            raise ValueError("Incomplete benchmark round")
        verified = {}
        for row in item["ranks"]:
            if type(row) is not dict or set(row) != RANK_FIELDS:
                raise ValueError("Unexpected benchmark rank fields")
            rank = row["rank"]
            if (type(rank) is not int or not 0 <= rank < expected_count or rank in verified
                    or type(row["source_gpu"]) is not int or row["source_gpu"] != gpu_ids["prefill"][rank]
                    or type(row["destination_gpu"]) is not int or row["destination_gpu"] != gpu_ids["decode"][rank]
                    or any(row[field] is not True for field in ("source_exited", "destination_exited", "source_mapped", "destination_mapped"))
                    or type(row["status"]) is not int or not -(2**31) <= row["status"] < 2**31
                    or type(row["seconds"]) not in (float, int) or not 0 < row["seconds"] <= 14400
                    or not math.isfinite(row["seconds"]) or any(not _hex(row[field], 64) for field in HASH_FIELDS)):
                raise ValueError("Benchmark helper identity, device, duration or observation is invalid")
            source = expected_digest(run_id, nonce, "prefill", rank)
            destination = expected_digest(run_id, nonce, "decode", rank)
            if row["source_before"] != source or row["source_after"] != source or row["destination_before"] != destination:
                raise ValueError("Benchmark buffer digests differ from the unique rank and round challenges")
            arrived = row["destination_after"] == source
            verified[rank] = {**row, "destination_matches_source":arrived, "passed":row["status"] == 0 and arrived}
        ranks = [verified[i] for i in range(expected_count)]
        successful = sum(r["passed"] for r in ranks)
        rounds.append({"rank_count":expected_count, "challenge":nonce, "passed":successful == expected_count,
                       "successful_ranks":successful, "max_rank_seconds":max(r["seconds"] for r in ranks), "ranks":ranks})
    return {**binding, "scope":"native_musa_batch_transfer", "block_bytes":BLOCK_BYTES, "blocks_per_rank":BLOCKS,
            "bytes_per_rank":BYTES_PER_RANK, "rounds":rounds, "passed":all(r["passed"] for r in rounds)}


def reviewed_benchmark(db, task, run_id, owner_namespace, targets=None):
    """Recheck the original challenges and both frozen role identities before proposing another run."""
    from .pd_owned_run import _stored_run
    from .pd_transfer_material import read_transfer_material

    task_id = task["id"]
    history, proofs = _stored_run(db, task_id, run_id)
    if (history.get("execution_mode") != "state_batch_diagnostic" or history.get("formal_acceptance") is not False
            or history.get("plan_digest") != task.get("plan_digest") or digest(task["plan"]) != task["plan_digest"]
            or any(p.get("workspace", {}).get("owner_namespace") != owner_namespace for p in proofs.values())):
        return None
    plan = task["plan"]
    roles = {node["role"]: node for node in plan["nodes"]}
    if set(roles) != set(ROLES) or plan.get("pd_transport") != "ssh_tcp":
        return None
    if targets is not None:
        for node in roles.values():
            key = node["server_id"]
            proof = proofs[key]
            if (key, node["image_asset"], proof["node_identity"], proof["binding"]["image_id"]) not in targets:
                return None

    stages = history["stages"]
    selected = {}
    for name in ("test_native_transfer", "test_transport_batch", "transport_benchmark_measured"):
        matches = [s for s in stages if s.get("stage") == name]
        if len(matches) != 1:
            return None
        selected[name] = matches[0]
    measured = selected["transport_benchmark_measured"]
    if measured.get("model_started") is not False:
        return None
    stored = measured["benchmark"]
    raw = {k: stored[k] for k in ("run_id", "challenge", "worker_sha256", "native_sha256", "recipes")}
    # Strip derived totals before independently repeating the original bounded verifier.
    if not isinstance(stored["rounds"], list) or not 1 <= len(stored["rounds"]) <= 2:
        return None
    raw["rounds"] = []
    for group in stored["rounds"]:
        if not isinstance(group["ranks"], list) or not 1 <= len(group["ranks"]) <= 8:
            return None
        raw["rounds"].append({"ranks": [{k: row[k] for k in RANK_FIELDS} for row in group["ranks"]]})
    start = selected["test_transport_batch"]
    recipes = {role: proofs[node["server_id"]]["binding"]["recipe_sha256"] for role, node in roles.items()}
    verified = verify_benchmark(raw, run_id=run_id, challenge=start["challenge"], worker_sha256=start["worker_sha256"],
                                native_sha256=selected["test_native_transfer"]["native_transfer_sha256"],
                                recipes=recipes, gpu_ids={role: n["gpu_ids"] for role, n in roles.items()})
    checksum = digest(verified)
    if checksum != digest(stored):
        return None
    material = read_transfer_material(db, task_id, run_id)
    if (not material or material["plan_digest"] != task["plan_digest"] or material["role_recipe_sha256"] != recipes
            or material["settings"].get("transfer_native_sha256") != verified["native_sha256"]):
        return None
    profile = material.get("relay_settings", {})
    if profile and profile.get("state_batch_worker_sha256") != verified["worker_sha256"]:
        return None
    rounds = [{key: group[key] for key in ("rank_count", "successful_ranks", "max_rank_seconds")}
              for group in verified["rounds"]]
    for row, group in zip(rounds, verified["rounds"], strict=True):
        row["receiver_matches"] = sum(r["destination_matches_source"] for r in group["ranks"])
        row["native_successes"] = sum(r["status"] == 0 for r in group["ranks"])
    path = {}
    if profile.get("data_path") == "peer_ssh_stdio":
        from .pd_peer_report import path_observation

        path = path_observation(db, history, recipes)
        peers = {r["challenge"]: r for r in path["rounds"]}
        for row, group in zip(rounds, verified["rounds"], strict=True):
            peer = peers.get(group["challenge"], {})
            sent = peer.get("endpoints", {}).get("prefill", {}).get("bytes_sent", 0)
            row["peer_path_confirmed"] = peer.get("clean_completion") is True and sent >= BYTES_PER_RANK * row["rank_count"]
    if not rounds[0]["successful_ranks"]:
        followup = "check_single_native_transfer"
    elif not verified["passed"]:
        followup = "check_concurrent_data_path"
    elif path and not all(row["peer_path_confirmed"] for row in rounds):
        followup = "reconcile_peer_data_counters"
    else:
        followup = "verify_model_request_on_pair"
    return {"run_id": run_id, "source_task_id": task_id, "scope": verified["scope"], "bytes_per_rank": BYTES_PER_RANK,
            "roles": {role: {k: node[k] for k in ("server_id", "image_asset", "gpu_ids")} for role, node in roles.items()},
            "rounds": rounds, "passed": verified["passed"], "next_check": followup, "evidence_sha256": checksum,
            "model_started": False, "formal_acceptance": False, "worker_sha256": verified["worker_sha256"],
            "native_sha256": verified["native_sha256"], **profile,
            **({"peer_path": path} if path else {}),
            **({"relay_evidence_sha256": material["relay_evidence_sha256"]} if profile else {})}


def previous_benchmarks(db, targets, owner_namespace):
    images = {(t["server_id"], t["image_asset"], t["node_identity"], t["image_id"]) for t in targets if t}
    servers = sorted({key[0] for key in images})
    if len(servers) < 2:
        return []
    rows = db.execute("""
        SELECT t.data,r.id FROM pd_rehearsal_runs r JOIN pd_tasks t ON t.id=r.task_id
        WHERE json_extract(t.data,'$.session_id') IS NULL AND json_extract(t.data,'$.plan.mode')='sglang_pd'
          AND json_extract(t.data,'$.plan.pd_transport')='ssh_tcp'
          AND json_extract(r.receipt,'$.execution_mode')='state_batch_diagnostic'
          AND json_type(r.receipt,'$.container_cleanup_confirmed')='true'
          AND json_extract(t.data,'$.plan.nodes[0].server_id') IN (SELECT value FROM json_each(?))
          AND json_extract(t.data,'$.plan.nodes[1].server_id') IN (SELECT value FROM json_each(?))
        ORDER BY r.rowid DESC LIMIT 48""", (json.dumps(servers), json.dumps(servers)))
    found = []
    for task_json, run_id in rows:
        try:
            result = reviewed_benchmark(db, json.loads(task_json), run_id, owner_namespace, images)
        except (ValueError, KeyError, TypeError):
            continue
        if result:
            found.append(result)
            if len(found) == 3:
                break
    return found


def advice_for_draft(plan, benchmarks):
    """Use a settled control only for the same ordered roles, images, physical GPUs and tested rank count."""
    if plan.pd_transport != "ssh_tcp":
        return None
    scope = {n.role: {"server_id": n.server_id, "image_asset": n.image_asset, "gpu_ids": n.gpu_ids} for n in plan.nodes}
    for report in benchmarks:
        if report["roles"] != scope:
            continue
        measured = report["rounds"][-1]
        if measured["rank_count"] != len(scope["prefill"]["gpu_ids"]):
            continue
        action = report["next_check"]
        if action == "check_concurrent_data_path" and not report.get("data_path"):
            action = "test_registered_peer_link"
        return {"action": action, "source_run_id": report["run_id"], "evidence_sha256": report["evidence_sha256"],
                "rank_count": measured["rank_count"], "successful_ranks": measured["successful_ranks"],
                "bytes_per_rank": report["bytes_per_rank"],
                **({"tested_path": report["data_path"]} if report.get("data_path") else {})}
    return None
