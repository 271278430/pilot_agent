"""Single-node observations reusable for the same registered model, node and image."""

import json
import math
import re
import sqlite3
from itertools import combinations

from .pd_baseline_report import paired_baselines
from .pd_workload import BaselineLookup, SamplerBatch, measured, verified_batches
from .store import digest


def baseline_target(server, model_asset, model_digest, image, gpu_ids=None):
    if not server or not image or image.get("kind") != "image" or image.get("operation_id"):
        return None
    check = server.get("last_node_check") or {}
    if (check.get("ready") is not True or image.get("server_id") != server["id"]
            or not all(re.fullmatch(r"[a-f0-9]{64}", str(value)) for value in (model_digest, check.get("node_identity")))):
        return None
    source = image.get("source") or {}
    image_id = source.get("location") if source.get("kind") == "existing" else None
    if source.get("kind") == "oci" and image.get("status") == "ready":
        image_id = (image.get("prepared") or {}).get("digest")
    if not re.fullmatch(r"sha256:[a-f0-9]{64}", str(image_id)):
        return None
    packages = image.get("runtime_packages")
    package_digest = (packages or {}).get("manifest_sha256")
    if packages is not None and (packages.get("image_id") != image_id or not re.fullmatch(r"[a-f0-9]{64}", str(package_digest))):
        return None
    return {"server_id": server["id"], "model_asset": model_asset, "model_manifest_sha256": model_digest,
            "image_asset": image["asset_id"], "image_id": image_id, "node_identity": check["node_identity"],
            "runtime_packages_sha256": package_digest, "gpu_ids": gpu_ids}


def _observed_baseline(run_id, task_id, receipt, plan, stages):
    server = receipt["server_id"]
    role = receipt.get("baseline_role")
    node = next((n for n in plan["nodes"] if n["role"] == role and n["server_id"] == server), None)
    generation = stages.get("generation_observed", {})
    probe = generation.get("probe_id")
    devices = (stages.get("verify_devices", {}).get("devices") or {}).get(server) or {}
    actual = devices.get("owned_gpu_ids")
    expected = receipt.get("gpu_ids")
    if (not node or receipt.get("run_id") != run_id or receipt.get("task_id") != task_id or receipt.get("formal_acceptance") is not False
            or node["model_asset"] != receipt["model_asset"] or node["image_asset"] != receipt["image_asset"]
            or not isinstance(actual, list) or not all(type(gpu) is int for gpu in actual)
            or expected != node["gpu_ids"] or sorted(actual) != sorted(expected)
            or type(devices.get("processes")) is not int or devices["processes"] < 1
            or generation.get("http_status") != 200 or generation.get("model") != plan["served_model_name"]
            or not isinstance(generation.get("output"), str) or generation["output"].strip().rstrip(".!").upper() != "OK"
            or not re.fullmatch(r"[a-f0-9]{32}", str(probe)) or stages.get("send_probe", {}).get("probe_id") != probe):
        return None
    assets = receipt["baseline_assets"]
    binding = assets.get("runtime_binding")
    if binding not in {"image_only", "registered_cache", "run_overlay"}:
        return None
    if binding == "registered_cache" and not assets.get("runtime_packages_sha256"):
        return None
    observation = {"source_task_id": task_id, "run_id": run_id, "execution_mode": "single_node_baseline",
                   "server_id": server, "gpu_ids": expected, "model_asset": node["model_asset"], "image_asset": node["image_asset"],
                   "model_manifest_sha256": assets["model_manifest_sha256"], "model_manifest_basis": assets["model_manifest_basis"],
                   "context_length": plan["context_length"], "runtime_binding": binding, "http_status": 200, "output": "OK",
                   "formal_acceptance": False, "next_checks": (["verify_baseline_overlay"] if binding == "run_overlay" else [])
                   + ["collect_two_node_request_evidence"]}
    for key in ("run_overlay_sha256", "engine_source_sha256"):
        if re.fullmatch(r"[a-f0-9]{64}", str(assets.get(key))):
            observation[key] = assets[key]
    start, ready = (stages.get(k, {}).get("elapsed_s") for k in ("start_engines", "engine_ready"))
    if all(type(v) in (int, float) and math.isfinite(v) for v in (start, ready)) and 0 <= start <= ready <= 14400:
        observation["engine_startup_seconds"] = round(ready - start, 3)
    sent, first = stages["send_probe"].get("elapsed_s"), generation.get("elapsed_s")
    if all(type(v) in (int, float) and math.isfinite(v) for v in (sent, first)) and 0 <= sent <= first <= 14400:
        observation["first_probe_seconds"] = round(first - sent, 3)
    limits = node.get("limits") or {}
    observation["requested_limits"] = {k: limits[k] for k in ("cpu_cores", "memory_gib", "disk_gib") if k in limits}
    sandbox = (stages.get("containers_verified", {}).get("sandbox_limits") or {}).get(server) or {}
    actual_limits = {k: sandbox[k] for k in ("nano_cpus", "pids_limit", "memory_bytes", "shm_bytes", "writable_bytes")
                     if type(sandbox.get(k)) is int and sandbox[k] > 0}
    if actual_limits:
        observation["container_limits"] = actual_limits
    scope = receipt.get("workload_scope") or {}
    settings = scope.get("settings") or {}
    fraction = settings.get(role + "_memory_fraction")
    if type(fraction) in (float, int) and 0 < fraction < 1:
        observation["mem_fraction_static"] = fraction
    if scope.get("plan_digest") == receipt["plan_digest"] and re.fullmatch("[a-f0-9]{64}", str(scope.get("environment_sha256"))):
        bounds = {"loader_threads": (0, 8), "gemv_autotune_max_tokens": (1, 32)}
        if all(k not in settings or type(settings[k]) is int and low <= settings[k] <= high for k, (low, high) in bounds.items()):
            observation["tuning_settings"] = {k: settings.get(k) for k in bounds}
    return observation


def matching_baselines(db, targets, *, context_length=None, concurrency=None, gpu_count=None, state_pool=False):
    """Project only bounded successful Owner observations that still match the selected assets."""
    targets = [target for target in targets if target]
    if not targets:
        return []
    rows = db.execute("""
        SELECT r.id,r.task_id,r.receipt,json_extract(t.data,'$.plan'),json_extract(t.data,'$.plan_digest'),
               b.raw,b.measured_digest,b.warm_ok
        FROM (SELECT id,task_id,rowid AS sequence,CASE WHEN json_valid(receipt) THEN receipt END AS receipt
              FROM pd_rehearsal_runs) r JOIN pd_tasks t ON t.id=r.task_id
        JOIN json_each(:targets) a ON json_extract(a.value,'$.server_id')=json_extract(r.receipt,'$.server_id')
          AND json_extract(a.value,'$.model_asset')=json_extract(r.receipt,'$.model_asset')
          AND json_extract(a.value,'$.image_asset')=json_extract(r.receipt,'$.image_asset')
          AND json_extract(a.value,'$.model_manifest_sha256')=json_extract(r.receipt,'$.baseline_assets.model_manifest_sha256')
          AND json_extract(a.value,'$.node_identity')=json_extract(r.receipt,'$.baseline_assets.node_identity')
          AND json_extract(a.value,'$.image_id')=json_extract(r.receipt,'$.baseline_assets.image_id')
          AND json_extract(a.value,'$.runtime_packages_sha256') IS json_extract(r.receipt,'$.baseline_assets.runtime_packages_sha256')
          AND (json_type(a.value,'$.gpu_ids')='null' OR json_extract(a.value,'$.gpu_ids')=json_extract(r.receipt,'$.gpu_ids'))
        LEFT JOIN pd_runner_batches b ON b.id=r.id AND b.task_id=r.task_id
        WHERE json_extract(t.data,'$.session_id') IS NULL AND json_extract(t.data,'$.plan.mode')='sglang_pd'
          AND (:context_length IS NULL OR json_extract(t.data,'$.plan.context_length')=:context_length)
          AND (:gpu_count IS NULL OR json_array_length(r.receipt,'$.gpu_ids')=:gpu_count)
          AND (:concurrency IS NULL OR (b.warm_ok=1 AND CASE WHEN json_valid(b.raw)
               THEN json_extract(b.raw,'$.measured.concurrency') END=:concurrency))
          AND json_extract(r.receipt,'$.execution_mode')='single_node_baseline'
          AND (:state_pool=0 OR (json_type(r.receipt,'$.container_cleanup_confirmed')='true'
               AND EXISTS (SELECT 1 FROM json_each(r.receipt,'$.stages') s
                   WHERE s.type='object' AND json_extract(s.value,'$.stage')='verify_devices' AND json_type(s.value,'$.state_pool_log')='object')))
          AND json_extract(r.receipt,'$.baseline_assets.model_manifest_basis') IN ('current','historical')
          AND json_type(r.receipt,'$.baseline_assets.runtime_packages_sha256') IS NOT NULL
          AND EXISTS (SELECT 1 FROM json_each(r.receipt,'$.stages') s WHERE s.type='object' AND json_extract(s.value,'$.stage')='generation_observed')
        ORDER BY r.sequence DESC""", {"targets": json.dumps(targets), "context_length": context_length,
                                   "concurrency": concurrency, "gpu_count": gpu_count, "state_pool": int(state_pool)})
    history = []
    for run_id, task_id, raw, saved, checksum, raw_batch, batch_sha, warm_ok in rows:
        receipt, plan = json.loads(raw), json.loads(saved)
        if receipt.get("plan_digest") != checksum or digest(plan) != checksum:
            continue
        stages = {s["stage"]: s for s in receipt["stages"] if isinstance(s, dict) and isinstance(s.get("stage"), str)}
        try:
            record = _observed_baseline(run_id, task_id, receipt, plan, stages)
        except (AttributeError, KeyError, TypeError, ValueError):
            continue
        if not record:
            continue
        workload = stages.get("workload_measured") or {}
        if raw_batch and workload:
            try:
                batches = verified_batches(raw_batch, batch_sha, receipt)
                batch = SamplerBatch.model_validate(batches["measured"], strict=True)
            except (KeyError, TypeError, ValueError):
                pass
            else:
                metrics = measured(batch, plan["served_model_name"])
                record["sample_outcome"] = {"attempted": metrics["attempted"], "successful": metrics["successful"],
                                            "concurrency": batch.concurrency, "warmup_verified": bool(warm_ok)}
                if warm_ok and metrics["attempted"] == metrics["successful"] == receipt.get("workload_requests") and metrics["successful"]:
                    record["metrics"] = metrics
        if concurrency is not None and "metrics" not in record:
            continue
        history.append(record)
        if len(history) == 3:
            break
    return history


def performance_experience(service, baselines, platforms_by_server):
    recent = {}
    for row in baselines[:3]:
        recent.setdefault(row["run_id"], row)
    observations = []
    for candidate, baseline in combinations(recent.values(), 2):
        server = candidate["server_id"]
        platform = platforms_by_server.get(server)
        same_scope = ("server_id", "image_asset", "model_asset", "model_manifest_sha256", "context_length", "gpu_ids")
        if platform not in {"cuda", "musa"} or any(candidate[k] != baseline[k] for k in same_scope):
            continue
        try:
            request = BaselineLookup(task_id=candidate["source_task_id"], run_id=candidate["run_id"],
                                     baseline_run_id=baseline["run_id"])
            report = paired_baselines(service, request)
        except (AttributeError, IndexError, KeyError, OSError, TypeError, ValueError, sqlite3.DatabaseError):
            continue
        result = report["comparison"]
        if result["status"] != "single_factor_observation" or report["baseline"]["task_id"] != baseline["source_task_id"]:
            continue
        change, = result["changed_settings"]
        if change["key"] not in {"loader_threads", "gemv_autotune_max_tokens"}:
            continue
        facts = report["candidate"]
        observations.append({
            "server_id": server, "image_asset": candidate["image_asset"], "platform": platform, "gpu_ids": candidate["gpu_ids"],
            "setting": change["key"], "baseline_value": change["baseline"], "candidate_value": change["candidate"],
            "baseline_run_id": baseline["run_id"], "candidate_run_id": candidate["run_id"],
            "context_length": candidate["context_length"], "concurrency": facts["concurrency"],
            "requests_per_setting": facts["requests"],
            "metrics": {key: result["warm_metrics"][key] for key in ("ttft_p95_ms", "output_tokens_per_second")},
            "limitations": report["limitations"], "evidence_sha256": report["sha256"],
            **({"weight_evidence": result["weight_evidence"]} if result.get("weight_evidence") else {}),
        })
        if len(observations) == 2:
            break
    return observations
