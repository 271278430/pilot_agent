import csv
import hashlib
import json

from . import benchmark
from .deployment_comparison import (
    approved_environment,
    measured_cases,
    read_artifact,
    read_result,
    require,
)
from .engine_source import EngineSource
from .service_profile import operator_inputs, review_profile, validated_operator
from .software_templates import SHAPED_OPERATORS, SWIGLU, SWIGLU_MODULE
from .store import deployment_assets, digest

LOCAL_CHECKS = ("devices", "image", "labels", "command", "mounts", "environment", "isolation", "user", "limits",
                "network", "private_network", "running", "weights", "frozen_assets")


def observed_devices(probe, selected):
    rows = {}
    require(probe["gpu"]["exit_code"] == 0, "device_observation_missing")
    for fields in csv.reader(probe["gpu"]["stdout"].splitlines()):
        if len(fields) != 7:
            continue
        index, uid, name, driver, capacity, *_ = (f.strip() for f in fields)
        if index.isdecimal() and int(index) in selected:
            require(uid.startswith("GPU-") and name and driver and capacity.isdecimal(), "invalid_device_observation")
            rows[int(index)] = (uid, name, driver, capacity)
    require(set(rows) == set(selected) and len({r[0] for r in rows.values()}) == len(selected), "device_observation_missing")
    return rows


def engine_measurement(infra, db, task, job, candidate, *, operator=False, build_id=None):
    tid, plan, cid = task["id"], task["plan"], candidate["id"]
    require(plan["kind"] == "deploy_verify" and not plan["target_task_id"], "job_not_eligible")
    if operator:
        require(plan["engine_source_profile"] and plan["workload"].get("operator_profile"), "operator_profile_not_reviewed")
    else:
        require(plan.get("authorization_id") and not candidate.get("engine_source"), "reviewed_deployment_required")
    require(job["action"] == "test" and job["status"] == "completed", "job_not_eligible")
    data = json.loads(job["data"])
    require(data["consumer_task_id"] == tid and data["candidate_id"] == cid and data["result"] in task["state"]["experiments"], "job_scope_changed")
    profile = None
    if operator or plan["workload"].get("operator_profile"):
        from .service_profile import require_profile_gate

        profile = review_profile(infra, db, task, job["id"], build_id)
        require_profile_gate(profile)
    raw = read_result(infra.store, tid, job, 16 << 20)
    identity = raw["identity"]
    if operator and identity.get("runtime") == "remote-docker":
        from .deployment_comparison import load_run

        summary = {"job_id": job["id"], "profile": profile}
        config, devices, cases, requests, container = load_run(infra, db, summary, max_bytes=16 << 20, operator_module=True,
                                                              optimization={"task_id": tid, "candidate_id": cid, "candidate_digest": candidate["digest"]})
        rows = {i: (uid, *config["gpu_type"]) for i, uid in devices.items()}
        ids = {profile["request_id"], profile["engine_request_id"]}
        require(requests.isdisjoint(ids), "profile_request_reused")
        if build_id:
            selected = list(rows.values())
            require(len(selected) == 1 and (profile["operator"]["device"], profile["operator"]["driver"]) == (selected[0][0], selected[0][2]),
                    "operator_environment_mismatch")
        return summary, (config, rows, cases, requests | ids, container), candidate
    require(raw["job_id"] == job["id"] and raw["candidate_id"] == cid and identity["runtime"] == "docker"
            and identity["engine"] == "sglang" and identity["passed"] is True and all(identity["checks"].get(k) is True for k in LOCAL_CHECKS)
            and raw["gates"]["identity"] is True and raw["candidate_digest"] == identity["config_digest"] == candidate["digest"]
            and identity.get("container_id") and identity.get("started_at"), "local_container_unverified")
    launch = db.execute("SELECT * FROM operations WHERE task_id=? AND action IN ('launch','rollback','stop') "
                        "AND rowid < (SELECT rowid FROM operations WHERE id=?) "
                        "AND json_extract(data,'$.dispatch_state') IS NOT 'not_started' ORDER BY rowid DESC LIMIT 1", (tid, job["id"])).fetchone()
    require(launch and launch["action"] == "launch" and launch["status"] == "completed", "launch_mismatch")
    launch_data = json.loads(launch["data"])
    require(launch_data["candidate_id"] == cid and launch_data["consumer_task_id"] == tid and
            launch_data["ended_epoch"] <= data["started_epoch"] <= raw["observed_at"] <= data["ended_epoch"]
            and read_result(infra.store, tid, launch, 16 << 20)["identity"] == identity, "launch_mismatch")
    frozen = json.loads(read_artifact(infra.store.path(tid, f"candidates/{cid}/candidate.json"), 2 << 20))
    require(frozen == candidate and digest({k: v for k, v in frozen.items() if k not in {"id", "digest", "created", "request_id", "parent_id", "reason"}})
            == candidate["digest"] and hashlib.sha256(read_artifact(infra.store.path(tid, f"candidates/{cid}/adapter.py"), 65536)).hexdigest()
            == candidate["source_sha256"], "candidate_mismatch")
    selected = plan["gpu_ids"]
    devices = [observed_devices(json.loads(read_artifact(infra.store.path(tid, f"jobs/{j}/probe.json"), 1 << 20)), selected)
               for j in (launch["id"], job["id"])]
    uuids = [devices[0][i][0] for i in selected]
    require(devices[0] == devices[1], "device_mismatch")
    if operator:
        artifact = EngineSource(infra).admitted(task, candidate)
        loaded = identity["engine_loaded"]
        require(identity["checks"]["engine_artifact"] is True and loaded["wheel_sha256"] == artifact["wheel_sha256"]
                and loaded["source_digest"] == artifact["source_digest"] and loaded.get("launch_nonce"), "engine_artifact_mismatch")
        require(loaded["cuda_visible_devices"].split(",") == uuids and loaded["gpu_ids"] == ",".join(map(str, selected)), "device_mismatch")
    else:
        assets, _, observation = approved_environment(db, tid, plan, raw["observed_at"])
        cards = {g["index"]: g for g in observation["gpus"]}
        require(identity.get("device_uuid_digest") == digest(uuids) and all(cards[i]["uuid"] == devices[0][i][0] for i in selected)
                and assets["model"]["manifest_digest"] == candidate["model_manifest_digest"] and assets["image"]["digest"] == candidate["image_digest"],
                "approval_mismatch")
    if build_id:
        device = devices[0][selected[0]]
        require(len(selected) == 1 and profile["operator"]["device"] == device[0] and profile["operator"]["driver"] == device[2],
                "operator_environment_mismatch")
    _, model, image = deployment_assets(infra.assets.read(), plan["machine_id"], plan["model_asset"], plan["image_asset"])
    require(model["manifest_digest"] == candidate["model_manifest_digest"] == identity["model_manifest"] and
            image["digest"] == candidate["image_digest"] == identity["image"] and raw["adapter_digest"]
            and raw["protocol_digest"] == benchmark.identity(plan["workload"]), "asset_mismatch")
    cases, ids = measured_cases(raw, plan, model, len(selected), data["started_epoch"])
    if profile:
        profile_ids = {profile["request_id"], profile["engine_request_id"]}
        require(profile_ids.isdisjoint(ids), "profile_request_reused")
        ids.update(profile_ids)
    objective = plan["ttft_slo_ms"]
    summary = {"task_id": tid, "job_id": job["id"], "launch_job_id": launch["id"], "ttft_slo_ms": objective,
               "ttft_target_met": None if objective is None else all(c["ttft_p95_ms"] <= objective for c in cases.values()),
               "evidence_sha256": data["result"]["evidence_sha256"], "effective_settings": raw.get("runtime_settings", {}), "profile": profile}
    conditions = {"metrics_protocol": raw.get("metrics_protocol"), "node": plan["machine_id"], "assets": [model["manifest_digest"], image["digest"]],
                  "runtime": [candidate["runtime_digest"], (candidate.get("engine_source") or {}).get("profile_digest")],
                  "settings": [candidate["serving"], plan["workload"], objective, candidate["source_sha256"], raw["adapter_digest"]]}
    return summary, (conditions, devices[0], cases, ids, identity["container_id"]), candidate


def select_operator(infra, db, task, first, build_id):
    parent = first[2]
    verified = validated_operator(db, build_id, task, parent["image_digest"])
    device = first[1][1][task["plan"]["gpu_ids"][0]]
    require(verified["device"] == device[0] and verified["driver"] == device[2], "operator_environment_mismatch")
    target = verified["benchmark_shape"]
    template = verified["template"]
    profile = first[0]["profile"]
    if template in SHAPED_OPERATORS:
        require({"template": template, "benchmark_shape": target} in profile.get("suggested_operator_recipes", []),
                "matching_service_hotspot_shape_missing")
    if template == SWIGLU:
        require(parent["engine_source"]["profile"]["version"] == verified["sglang_version"], "matching_service_hotspot_shape_missing")
    hits = [hit for hit, dtype, i in operator_inputs(profile["traces"], template)
            if hit["input_shapes"][i] == target and dtype == verified["benchmark_dtype"]
            and (template != SWIGLU or verified["native_output_index"] == 1 - i)]
    require(hits, "matching_service_hotspot_shape_missing")
    candidates = []
    for candidate in task["state"]["candidates"]:
        if candidate.get("parent_id") != parent["id"] or any(candidate.get(k) != parent.get(k) for k in (
                "serving", "source_sha256", "model_asset", "model_manifest_digest", "image_asset", "image_digest", "runtime_digest", "runtime_packages_sha256")):
            continue
        source = candidate.get("engine_source") or {}
        old = parent["engine_source"]["files"]
        files = source.get("files", {})
        changed = [k for k in old.keys() | files.keys() if old.get(k) != files.get(k)]
        if template == SWIGLU and changed != [SWIGLU_MODULE]:
            continue
        if source.get("profile_digest") == parent["engine_source"]["profile_digest"] and len(changed) == 1 and files.get(changed[0]) == verified["source_sha256"]:
            candidates.append(candidate)
    require(len(candidates) == 1, "prepare_one_reviewed_source_candidate_matching_operator")
    EngineSource(infra).admitted(task, candidates[0])
    return candidates[0], verified, hits[0]
