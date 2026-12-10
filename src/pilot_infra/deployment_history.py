import hashlib
import json
import re
import sqlite3

from .contracts import InfraPlan
from .deployment_comparison import (
    Incomparable,
    approved_environment,
    load_run,
    physical_devices,
    read_artifact,
    read_result,
    runtime_conditions,
    sha,
)
from .fleet_worker import cuda_driver_binding, pid_budget, pid_limit_matches
from .node_authority import allowed_operations
from .resource_assessment import calibration_conditions, calibration_devices
from .service import DEFAULT_ADAPTER
from .store import digest

MAX_ARTIFACT_BYTES = 2 * 1024 * 1024


def _quota(limits):
    return (limits["cpu_cores"], limits["memory_gib"], limits["disk_gib"],
            limits.get("cpu_ids"), limits.get("pid_limit"))


def _recent(db, plan, owner, session_id):
    return db.execute("""
        SELECT o.*, t.plan, json_extract(p.data,'$.recommendation_evidence.calibration') AS calibration_source
        FROM tasks t INDEXED BY deployment_task_placement
        JOIN resource_grants g ON g.id=json_extract(t.plan,'$.authorization_id') AND g.task_id=t.id
        JOIN resource_proposals p ON p.id=g.proposal_id
        CROSS JOIN operations o
        WHERE json_valid(t.plan) AND json_extract(t.plan,'$.kind')='deploy_verify'
          AND json_extract(t.plan,'$.machine_id')=? AND json_extract(t.plan,'$.model_asset')=?
          AND json_extract(t.plan,'$.image_asset')=? AND json_extract(t.plan,'$.gpu_ids')=json(?)
          AND (? OR (p.root_session=? AND json_extract(p.data,'$.root_session')=p.root_session
               AND json_extract(t.state,'$.session_id')=p.root_session AND
               EXISTS(SELECT 1 FROM bindings b WHERE b.task_id=t.id AND b.session_id=p.root_session)))
          AND o.rowid IN (SELECT j.rowid FROM operations j INDEXED BY deployment_task_operations
                          WHERE j.task_id=t.id AND j.action IN ('launch','rollback','test')
                            AND json_extract(j.data,'$.dispatch_state') IS NOT 'not_started'
                          ORDER BY j.rowid DESC LIMIT 8)
        ORDER BY o.rowid DESC LIMIT 8
        """, (plan["machine_id"], plan["model_asset"], plan["image_asset"], json.dumps(plan["gpu_ids"]), owner, session_id))


def _observation(service, db, option, model, image, observation, executor, owner, session_id, runs):
    template = option["proposal_template"]
    plan = InfraPlan.model_validate(template["plan"]).model_dump()
    gpu_ids = plan["gpu_ids"]
    machine = observation["identity"]["machine_fingerprint"]
    boot = executor["probe"]["boot_id"]
    manifest = model["manifest"]["digest"]
    environment = image["environment"]
    target = environment.get("probe_model")
    if (not sha(machine) or executor["machine_identity"] != machine or not boot or not sha(manifest)
            or image["platform"] == "musa" and not target or target and target["manifest_digest"] != manifest
            or len(plan["workload"]["concurrency"]) != 1 or len(plan["workload"]["input_lengths"]) != 1):
        return None
    current_devices = physical_devices(observation, gpu_ids)
    runtime = runtime_conditions(image)
    fields = ("serving", "workload", "performance_required", "ttft_slo_ms")
    default_source = hashlib.sha256(DEFAULT_ADAPTER.encode()).hexdigest()
    for job in _recent(db, plan, owner, session_id):
        historical, data = json.loads(job["plan"]), json.loads(job["data"])
        source = (template.get("recommendation_evidence") or {}).get("calibration")
        if source and (not job["calibration_source"] or digest(json.loads(job["calibration_source"])) != digest(source)):
            continue
        if (any(digest(plan[k]) != digest(historical[k]) for k in fields) or historical.get("engine_source_profile")
                or historical.get("target_task_id")):
            continue
        task_id, job_id = job["task_id"], job["id"]
        if not all(isinstance(k, str) and re.fullmatch("[0-9a-f]{32}", k) for k in (task_id, job_id)):
            return None
        approved, limits, previous = approved_environment(db, task_id, historical, data.get("started_epoch") or data["submitted_epoch"])
        original = approved["image"]
        if (approved["model"]["id"] != plan["model_asset"] or original["id"] != image["id"]
                or approved["model"]["manifest_digest"] != manifest or original["digest"] != image["digest"]
                or previous["identity"]["machine_fingerprint"] != machine
                or physical_devices(previous, gpu_ids) != current_devices
                or original["environment"].get("runtime_packages_sha256") != environment.get("runtime_packages_sha256")
                or runtime_conditions(original) != runtime or _quota(limits) != _quota(template["limits"])):
            continue
        cid = data.get("candidate_id")
        if not isinstance(cid, str) or not re.fullmatch("c[1-9][0-9]*", cid) or data.get("consumer_task_id") != task_id:
            return None
        candidate = json.loads(read_artifact(service.store.path(task_id, f"candidates/{cid}/candidate.json"), MAX_ARTIFACT_BYTES))
        material = {k: v for k, v in candidate.items() if k not in {"digest", "created", "id", "parent_id", "request_id", "reason"}}
        if candidate["id"] != cid or candidate["digest"] != digest(material):
            return None
        if (candidate["serving"] != historical["serving"] or candidate.get("engine_source")
                or candidate["source_sha256"] != default_source or candidate["model_manifest_digest"] != manifest
                or candidate["image_digest"] != image["digest"]):
            continue
        provenance = {"server_id": plan["machine_id"], "gpu_ids": gpu_ids, "model_manifest_sha256": manifest,
                      "image_digest": image["digest"], "tp_size": len(gpu_ids), "task_id": task_id,
                      "job_id": job_id, "action": job["action"]}
        if source:
            provenance["calibration"] = source
        if job["status"] not in {"completed", "failed"}:
            return None
        launch = job if job["action"] == "launch" else db.execute("""
            SELECT * FROM operations WHERE task_id=? AND rowid < (SELECT rowid FROM operations WHERE id=?)
              AND action IN ('launch','rollback','stop') AND json_extract(data,'$.dispatch_state') IS NOT 'not_started'
            ORDER BY rowid DESC LIMIT 1
            """, (task_id, job_id)).fetchone()
        if not launch or launch["action"] != "launch" or json.loads(launch["data"])["candidate_id"] != cid:
            return None
        live = read_result(service.store, task_id, launch, MAX_ARTIFACT_BYTES).get("identity") or {}
        if not live.get("boot_id"):
            return None
        if live["boot_id"] != boot or live.get("machine_identity") != machine:
            continue
        if image["platform"] == "cuda":
            cuda = executor.get("cuda_runtime") or {}
            if live.get("cuda_driver_binding_sha256") != cuda_driver_binding(cuda.get("mode", "nvidia"), cuda.get("driver_mounts", [])):
                continue
        if (live.get("passed") is not True or live.get("gpu_ids") != gpu_ids or live.get("config_digest") != candidate["digest"]
                or live.get("image") != image["digest"] or not pid_limit_matches(live, limits.get("pid_limit"))):
            return None
        try:
            if job["status"] == "failed" or job["action"] != "test":
                result = read_result(service.store, task_id, job, MAX_ARTIFACT_BYTES)
                if job["status"] == "failed" and result.get("passed") is not False:
                    return {**provenance, "status": "incomplete", "reason": "evidence_changed"}
                return {**provenance, "status": "incomplete", "reason": "job_failed" if job["status"] == "failed" else "test_required",
                        "evidence_sha256": data["result"]["evidence_sha256"]}
            summary = {"job_id": job_id}
            run = load_run(service, db, summary, max_bytes=MAX_ARTIFACT_BYTES)
            conditions, devices, cases, _, _ = run
            if (conditions["node"] != (plan["machine_id"], machine, boot) or devices != current_devices[0]
                    or conditions["settings"][-1] != digest({})):
                continue
            rows = [{"input_length": key[0], "concurrency": key[1], "expected_output_tokens": plan["workload"]["max_new_tokens"],
                     **{k: v for k, v in sample.items() if k != "cached_input_tokens"}} for key, sample in cases.items()]
            runs[job_id] = run
            return {**provenance, **summary, "status": "measured", "cases": rows}
        except Incomparable as exc:
            return {**provenance, "status": "incomplete", "reason": str(exc)}
        except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError):
            return {**provenance, "status": "incomplete", "reason": "evidence_missing"}
    return None


def attach_observations(service, advice, models, images, observations, executors, servers, *, owner=False, session_id=None):
    if owner is not True and not session_id:
        return
    runs = {}
    with service.store.db() as db:
        db.execute("BEGIN")
        for option in [advice["preferred"], *advice["alternatives"]]:
            if not option or option["topology"] not in {"single_gpu", "single_node_tp"} or option["engine"] != "sglang":
                continue
            node, = option["nodes"]
            server_id = node["server_id"]
            try:
                image = images[(server_id, node["image_asset"])]
                model = models[node["model_asset"]]
                server = servers[server_id]
                policy = server["policy"]
                if (not server["enabled"] or policy["mode"] != "review" or not {"inference", "containers"} <= allowed_operations(policy)
                        or model.get("basis") != "current" or image["platform"] not in ("musa", "cuda")
                        or not set(node["gpu_ids"]) <= set(policy["approvable_gpu_ids"])
                        or pid_budget(option["proposal_template"]["limits"].get("pid_limit")) > pid_budget(policy.get("max_pid_limit"))):
                    continue
                observed = _observation(service, db, option, model, image,
                                        observations[server_id], executors[server_id], owner is True, session_id, runs)
                if observed:
                    option["observed_baseline"] = observed
            except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError, sqlite3.DatabaseError):
                continue
    if "experiment_protocol" in advice:
        from .deployment_decision import attach_layout_comparison

        attach_layout_comparison(advice, runs)


def _calibration_result(service, db, target, observation, executor, owner, session_id):
    from .calibration_evidence import (
        calibration_measurements,
        calibration_scope,
        trace_observations,
    )
    from .container_runtime import runtime_digest
    from .deployment_advice import calibration_binding
    from .remote_engine import node_operation_id
    from .resource_contracts import ResourceProposal

    template = ResourceProposal.model_validate({"request_id": "history-check", **target["proposal_template"]})
    plan = template.plan.model_dump()
    evidence = template.recommendation_evidence.model_dump(exclude_none=True)
    node, ids = plan["machine_id"], plan["gpu_ids"]
    devices = calibration_devices(observation, ids)
    binding = calibration_binding(executor)
    if not binding or evidence["executor_binding_sha256"] != binding:
        return
    rows = db.execute("""
        SELECT o.*, t.plan, json_extract(t.state,'$.candidates[0]') AS candidate, p.data AS proposal
        FROM tasks t INDEXED BY deployment_task_placement
        JOIN resource_grants g ON g.id=json_extract(t.plan,'$.authorization_id') AND g.task_id=t.id
        JOIN resource_proposals p ON p.id=g.proposal_id
        JOIN operations o ON o.task_id=t.id AND o.action='calibrate'
        WHERE json_valid(t.plan) AND json_extract(t.plan,'$.kind')='capacity_calibration'
          AND json_extract(t.plan,'$.machine_id')=? AND json_extract(t.plan,'$.model_asset')=?
          AND json_extract(t.plan,'$.image_asset')=? AND json_extract(t.plan,'$.gpu_ids')=json(?)
          AND json_extract(o.data,'$.calibration_conditions')=?
          AND (? OR (p.root_session=? AND json_extract(p.data,'$.root_session')=p.root_session
              AND json_extract(t.state,'$.session_id')=p.root_session AND EXISTS
              (SELECT 1 FROM bindings WHERE task_id=t.id AND session_id=p.root_session))
              OR EXISTS (SELECT 1 FROM resource_proposals trial JOIN resource_grants grant_row ON grant_row.proposal_id=trial.id
                 JOIN bindings b ON b.task_id=grant_row.task_id AND b.session_id=trial.root_session
                 WHERE trial.root_session=? AND json_extract(trial.data,'$.decision')='allowed-once'
                   AND json_extract(trial.data,'$.status')='activated'
                   AND json_extract(grant_row.data,'$.revoked')=0
                   AND json_extract(trial.data,'$.recommendation_evidence.calibration.task_id')=t.id
                   AND json_extract(trial.data,'$.recommendation_evidence.calibration.job_id')=o.id
                   AND json_extract(trial.data,'$.recommendation_evidence.calibration.evidence_sha256')=json_extract(o.data,'$.result.evidence_sha256')))
        ORDER BY o.rowid DESC LIMIT 8
        """, (node, plan["model_asset"], plan["image_asset"], json.dumps(ids),
              calibration_conditions(plan, template.limits.model_dump(), evidence, observation), owner is True, session_id, session_id))
    for row in rows:
        old, proposal, data = (json.loads(row[k]) for k in ("plan", "proposal", "data"))
        if (old["serving"] != plan["serving"] or old["workload"] != plan["workload"]
                or proposal["limits"] != template.limits.model_dump()
                or any(proposal["recommendation_evidence"].get(k) != v for k, v in evidence.items() if k != "observation_digest")):
            continue
        task_id, job_id = row["task_id"], row["id"]
        if any(not re.fullmatch("[0-9a-f]{32}", s) for s in (task_id, job_id)) or row["status"] != "completed":
            return
        assets, _, previous = approved_environment(db, task_id, old, data["ended_epoch"])
        machine = executor["machine_identity"]
        if (previous["identity"]["machine_fingerprint"] != machine or observation["identity"]["machine_fingerprint"] != machine
                or calibration_devices(previous, ids) != devices):
            continue
        candidate = json.loads(row["candidate"])
        material = {k: v for k, v in candidate.items() if k not in {"digest", "id"}}
        result = read_result(service.store, task_id, row, MAX_ARTIFACT_BYTES)
        workload = {"input_tokens": plan["workload"]["input_lengths"][0], "concurrency": plan["workload"]["concurrency"][0],
                    "output_tokens": plan["workload"]["max_new_tokens"]}
        claim = data["calibration_binding"]
        operation = node_operation_id(job_id, "calibrate")
        expected = {"passed": True, "capacity_verified": False, "cleanup_confirmed": True, "task_id": task_id,
                    "node_operation_id": operation, "node_request_sha256": claim["request_sha256"], "candidate_digest": candidate["digest"],
                    "model_manifest_sha256": target["model_manifest_sha256"], "image_digest": target["image_digest"],
                    "machine_identity": machine, "boot_id": executor["probe"]["boot_id"], "gpu_ids": ids, "workload": workload}
        if (digest({k: result[k] for k in expected}) != digest(expected) or data["consumer_task_id"] != task_id
                or not sha(result["container_id"]) or not sha(claim["request_sha256"])
                or claim["operation_id"] != operation or claim["task_id"] != task_id or claim["candidate_digest"] != candidate["digest"]
                or calibration_scope(executor, claim["scope"]) != claim["scope"]
                or candidate["id"] != "c1" or data["candidate_id"] != "c1" or candidate["kind"] != plan["kind"]
                or candidate["serving"] != plan["serving"] or candidate["digest"] != digest(material) or candidate["plan_sha256"] != digest(old)
                or candidate["scope_sha256"] != proposal["digest"] or candidate["runtime_digest"] != runtime_digest(assets["image"])
                or not candidate["model_manifest_digest"] == expected["model_manifest_sha256"] == assets["model"]["manifest_digest"]
                or not candidate["image_digest"] == expected["image_digest"] == assets["image"]["digest"]):
            return
        observations = result["observations"]
        totals = [d[-1] for d in devices]
        verified = trace_observations(result.get("measurement_evidence", {}), result, [d[1] for d in devices],
                                      assets["image"]["stack_recipe"]["platform"], totals)
        recorded = {k: observations[k] for k in ("rank_device_mapping", "phase_memory_samples", "rank_state_pool") if k in observations}
        if digest(verified) != digest(recorded):
            return
        missing = calibration_measurements(observations, ids, workload, totals)
        if missing != result["missing_measurements"]:
            return
        return {"task_id": task_id, "job_id": job_id, "evidence_sha256": data["result"]["evidence_sha256"],
                "server_id": node, "gpu_ids": ids, "model_manifest_sha256": result["model_manifest_sha256"],
                "image_digest": result["image_digest"], "cleanup_confirmed": True, "capacity_verified": False, "workload": workload,
                "observations": {"device_free_mib": observations["device_free_mib"], "completed_sequences": workload["concurrency"],
                                 "state_pool_log": observations["state_pool_log"], **verified},
                "missing_measurements": sorted(missing)}


def attach_calibration_observations(service, plan, observations, executors, *, owner=False, session_id=None):
    targets = plan["targets"]
    if not targets or owner is not True and not session_id:
        return
    with service.store.db() as db:
        db.execute("BEGIN")
        for target in targets:
            if not target.get("proposal_template"):
                continue
            node = target["server_id"]
            try:
                result = _calibration_result(service, db, target, observations[node], executors[node], owner, session_id)
                if result:
                    target["calibration_observation"] = result
            except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError, sqlite3.DatabaseError):
                continue
