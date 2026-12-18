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
from .fleet_worker import cuda_driver_binding, musa_allocator_profile, pid_budget, pid_limit_matches
from .node_authority import allowed_operations
from .resource_assessment import calibration_conditions, calibration_devices
from .service import DEFAULT_ADAPTER
from .store import digest

MAX_ARTIFACT_BYTES = 2 * 1024 * 1024


def default_adapter_digest():
    return hashlib.sha256(DEFAULT_ADAPTER.encode()).hexdigest()


def _quota(limits):
    return (limits["cpu_cores"], limits["memory_gib"], limits["disk_gib"],
            limits.get("cpu_ids"), limits.get("pid_limit"))


def _recent(db, plan, owner, session_id):
    layout = plan["serving"].get("parallel") or {}
    return db.execute("""
        SELECT o.*, t.plan, json_extract(p.data,'$.recommendation_evidence.calibration') AS calibration_source
        FROM tasks t INDEXED BY deployment_task_placement
        JOIN resource_grants g ON g.id=json_extract(t.plan,'$.authorization_id') AND g.task_id=t.id
        JOIN resource_proposals p ON p.id=g.proposal_id
        CROSS JOIN operations o
        WHERE json_valid(t.plan) AND json_extract(t.plan,'$.kind')='deploy_verify'
          AND json_extract(t.plan,'$.machine_id')=? AND json_extract(t.plan,'$.model_asset')=?
          AND json_extract(t.plan,'$.image_asset')=? AND json_extract(t.plan,'$.gpu_ids')=json(?)
          AND json_extract(t.plan,'$.workload.input_lengths')=json(?) AND json_extract(t.plan,'$.workload.max_new_tokens')=?
          AND json_extract(t.plan,'$.workload.concurrency')=json(?)
          AND json_extract(t.plan,'$.serving.parallel.tensor_parallel_size') IS ?
          AND NOT EXISTS (SELECT 1 FROM json_each(?) field
              WHERE json_extract(t.plan,'$.serving.parallel.' || field.key) IS NOT field.value)
          AND (? OR (p.root_session=? AND json_extract(p.data,'$.root_session')=p.root_session
               AND json_extract(t.state,'$.session_id')=p.root_session AND
               EXISTS(SELECT 1 FROM bindings b WHERE b.task_id=t.id AND b.session_id=p.root_session)))
          AND o.rowid IN (SELECT j.rowid FROM operations j INDEXED BY deployment_task_operations
                          WHERE j.task_id=t.id AND j.action IN ('launch','rollback','test')
                            AND json_extract(j.data,'$.dispatch_state') IS NOT 'not_started'
                          ORDER BY j.rowid DESC LIMIT 8)
        ORDER BY o.rowid DESC LIMIT 8
        """, (plan["machine_id"], plan["model_asset"], plan["image_asset"], json.dumps(plan["gpu_ids"]),
              json.dumps(plan["workload"]["input_lengths"]), plan["workload"]["max_new_tokens"], json.dumps(plan["workload"]["concurrency"]),
              layout.get("tensor_parallel_size"), json.dumps(layout), owner, session_id))


def _observation(service, db, option, model, image, observation, executor, owner, session_id, runs, *, placement=False):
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
    default_source = default_adapter_digest()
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
        if (template.get("recommendation_evidence") or {}).get("single_node_host_limits") and limits["duration_seconds"] != template["limits"]["duration_seconds"]:
            continue
        if expected_pid := (template.get("recommendation_evidence") or {}).get("pid_parent_sha256"):
            from .fleet_worker import deployment_pid_binding

            parent = deployment_pid_binding(previous.get("pid_headroom"), limits.get("pid_limit"), machine)
            if not parent or digest(parent) != expected_pid:
                continue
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
                      "image_digest": image["digest"], "tp_size": (plan["serving"].get("parallel") or {}).get("tensor_parallel_size", len(gpu_ids)), "task_id": task_id,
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
                or live.get("pid_parent_sha256") != (template.get("recommendation_evidence") or {}).get("pid_parent_sha256")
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
            run = load_run(service, db, summary, max_bytes=MAX_ARTIFACT_BYTES, placement=placement)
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
    placement = len(servers) > 1
    with service.store.db() as db:
        db.execute("BEGIN")
        for option in [advice["preferred"], *advice["alternatives"]]:
            if (not option or not option.get("proposal_template") or len(option["nodes"]) != 1
                    or (option["topology"] not in {"single_gpu", "single_node_tp"} and not option.get("rank_capture_available"))
                    or option["engine"] not in {"sglang", "vllm"}):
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
                                        observations[server_id], executors[server_id], owner is True, session_id, runs,
                                        placement=placement or option["engine"] == "vllm")
                if observed:
                    option["observed_baseline"] = observed
                    if observed["status"] == "measured":
                        experiments = optimization_history(service.infra, db, observed)
                        if experiments:
                            option["optimization_history"] = experiments
            except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError, sqlite3.DatabaseError):
                continue
    if "experiment_protocol" in advice:
        from .deployment_decision import attach_layout_comparison

        attach_layout_comparison(advice, runs, server_ids=servers)


def optimization_history(infra, db, observed):
    from .inference_optimization import OptimizationService

    rows = db.execute("""
        SELECT id,config FROM (
            SELECT id,config,rowid AS created,row_number() OVER (
                PARTITION BY json_extract(config,'$.factor'),json_extract(config,'$.value'),
                             json_extract(config,'$.objective'),json_extract(config,'$.minimum_gain_pct'),
                             coalesce(json_extract(config,'$.maximum_rollback_regression_pct'),0)
                ORDER BY rowid DESC) AS position
            FROM optimization_experiments WHERE task_id=? AND json_valid(config)
                AND json_extract(config,'$.baseline_job_id')=? AND json_extract(config,'$.baseline_sha256')=?
        ) WHERE position=1 ORDER BY created DESC LIMIT 6
        """, (observed["task_id"], observed["job_id"], observed["evidence_sha256"])).fetchall()
    if not rows:
        return []
    task = infra.store.get(observed["task_id"])
    domain = OptimizationService(infra)
    entries = []
    for row in rows:
        config = json.loads(row["config"])
        entry = {k: config[k] for k in ("baseline_job_id", "factor", "value", "objective", "minimum_gain_pct")}
        entry["maximum_rollback_regression_pct"] = config.get("maximum_rollback_regression_pct", 0)
        report = domain.review(db, task, row["id"])
        assessment = report.get("assessment") or {}
        entry.update(experiment_id=row["id"], status=report["status"], jobs=report["jobs"])
        if report["status"] == "accepted":
            entry.update(cases=assessment["cases"], holdout=report["capacity_validation"])
        elif report.get("restoration"):
            entry["restoration"] = report["restoration"]
        entries.append(entry)
    return entries


def _calibration_result(service, db, target, observation, executor, owner, session_id, *, job_id=None):
    from .calibration_evidence import (
        calibration_measurements,
        calibration_scope,
        checked_rank_diagnostic,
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
          AND json_extract(o.data,'$.calibration_conditions')=? AND (? IS NULL OR o.id=?)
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
              calibration_conditions(plan, template.limits.model_dump(), evidence, observation), job_id, job_id, owner is True, session_id, session_id))
    for row in rows:
        old, proposal, data = (json.loads(row[k]) for k in ("plan", "proposal", "data"))
        if (old["serving"] != plan["serving"] or old["workload"] != plan["workload"]
                or proposal["limits"] != template.limits.model_dump()
                or any(proposal["recommendation_evidence"].get(k) != v for k, v in evidence.items()
                       if k not in {"observation_digest", "single_node_host_limits", "single_node_pid_limit"})):
            continue
        task_id, job_id = row["task_id"], row["id"]
        if any(not re.fullmatch("[0-9a-f]{32}", s) for s in (task_id, job_id)):
            return
        if row["status"] != "completed":
            if evidence.get("pid_limit_failure"):
                target["review_blocker"] = "review_pid_comparison"
            elif evidence.get("calibration_failure"):
                target["review_blocker"] = "review_weight_loading_retry"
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
        saved_observations = data["result"].get("observations")
        if ((saved_observations is not None or "rank_driver_high_water" in observations)
                and digest(observations) != digest(saved_observations)):
            return
        totals = [d[-1] for d in devices]
        verified = trace_observations(result.get("measurement_evidence", {}), result, [d[1] for d in devices],
                                      assets["image"]["stack_recipe"]["platform"], totals,
                                      musa_allocator_profile((assets["image"].get("environment") or {}).get("packages"))
                                      if assets["image"]["stack_recipe"]["platform"] == "musa" else None)
        recorded = {k: observations[k] for k in ("rank_device_mapping", "phase_memory_samples", "rank_state_pool", "rank_allocator_high_water", "rank_driver_high_water")
                    if k in observations}
        if digest(verified) != digest(recorded):
            return
        missing = calibration_measurements(observations, ids, workload, totals)
        if missing != result["missing_measurements"]:
            return
        diagnostic = {}
        if "rank_diagnostic" in result or "rank_diagnostic" in data["result"]:
            if verified.get("rank_device_mapping") is not None or digest(result.get("rank_diagnostic")) != digest(data["result"].get("rank_diagnostic")):
                return
            diagnostic["rank_diagnostic"] = checked_rank_diagnostic(result["rank_diagnostic"], ids)
        return {"task_id": task_id, "job_id": job_id, "evidence_sha256": data["result"]["evidence_sha256"],
                "server_id": node, "gpu_ids": ids, "model_manifest_sha256": result["model_manifest_sha256"],
                "image_digest": result["image_digest"], "cleanup_confirmed": True, "capacity_verified": False, "workload": workload,
                "observations": {"device_free_mib": observations["device_free_mib"], "completed_sequences": workload["concurrency"],
                                 "state_pool_log": observations["state_pool_log"], **verified},
                "missing_measurements": sorted(missing), **diagnostic}


def _retry_image_matches(original, current):
    from .container_runtime import runtime_digest

    if (original["digest"] != current["digest"] or original["platform"] != current["platform"]
            or runtime_digest(original) != runtime_digest({**current, "fleet_asset_revision": original["fleet_asset_revision"]})):
        return False
    try:
        return (runtime_conditions(original) == runtime_conditions(current)
                and all(original["environment"].get(key) == current["environment"].get(key) for key in
                        ("architecture", "toolkits", "probe_accelerator", "probe_model", "probe_profile", "runtime_packages_sha256")))
    except Incomparable:
        return False


def calibration_replay_source(service, db, plan, limits, evidence, observation, executor, model, image, source=None):
    from .calibration_evidence import verify_calibration_outcome
    from .fleet_worker import deployment_pid_binding

    ids, node = plan["gpu_ids"], plan["machine_id"]
    probe = executor.get("probe") or {}
    limit = evidence.get("single_node_pid_limit")
    supported = probe.get("sglang_sequential_weight_load")
    if (not limit or limit != limits.get("pid_limit") or type(supported) is not int or supported != 1
            or source and evidence.get("collector_sha256") != probe["worker_sha256"]):
        return None
    machine = executor["machine_identity"]
    parent = deployment_pid_binding(observation.get("pid_headroom"), limit, machine)
    if not parent or digest(parent) != evidence.get("pid_parent_sha256") or parent["boot_id"] != probe["boot_id"]:
        return None
    rows = db.execute("""
        SELECT t.id,t.plan,t.state,o.id AS job,o.data AS operation,p.data AS proposal,g.data AS grant_data
        FROM tasks t INDEXED BY deployment_task_placement
        JOIN resource_grants g ON g.task_id=t.id AND g.id=json_extract(t.plan,'$.authorization_id')
        JOIN resource_proposals p ON p.id=g.proposal_id
        JOIN bindings b ON b.task_id=t.id AND b.session_id=p.root_session
        JOIN operations o ON o.task_id=t.id AND o.id=json_extract(t.state,'$.outcome.job_id')
        WHERE json_extract(t.plan,'$.kind')='capacity_calibration' AND json_valid(t.plan)
          AND json_extract(t.plan,'$.machine_id')=? AND json_extract(t.plan,'$.model_asset')=?
          AND json_extract(t.plan,'$.gpu_ids')=json(?) AND json_extract(t.plan,'$.serving.weight_load_mode')='sequential'
          AND json_extract(t.state,'$.session_id')=p.root_session AND json_extract(p.data,'$.decision_source')='owner-web'
          AND json_extract(p.data,'$.root_session')=p.root_session AND o.action='calibrate' AND o.status='completed'
          AND json_extract(t.state,'$.status')='completed' AND json_extract(p.data,'$.limits.pid_limit')=?
          AND json_extract(p.data,'$.recommendation_evidence.image_digest')=?
          AND json_extract(p.data,'$.recommendation_evidence.model_manifest_sha256')=?
          AND (? IS NULL OR t.id=?) ORDER BY o.rowid DESC LIMIT 16
        """, (node, plan["model_asset"], json.dumps(ids), limit, image["digest"], model["manifest"]["digest"],
              source and source["task_id"], source and source["task_id"]))
    for row in rows:
        old, state, job, proposal, grant = (json.loads(row[k]) for k in ("plan", "state", "operation", "proposal", "grant_data"))
        scope = job["calibration_binding"]["scope"]
        serving = {**plan["serving"], "weight_load_mode": "sequential"}
        if (old != {**plan, "image_asset": old["image_asset"], "authorization_id": grant["id"], "serving": serving}
                or proposal["limits"] != limits or scope["worker_sha256"] == probe["worker_sha256"]
                or any(scope[k] != executor[k] for k in ("node_identity", "machine_identity", "root")) or scope["boot_id"] != probe["boot_id"]
                or not job["submitted_epoch"] <= job["started_epoch"] <= job["ended_epoch"] or len(state["candidates"]) != 1):
            continue
        assets, _, previous = approved_environment(db, row["id"], old, job["ended_epoch"])
        approved_environment(db, row["id"], old, job["started_epoch"])
        if (calibration_devices(previous, ids) != calibration_devices(observation, ids)
                or deployment_pid_binding(previous.get("pid_headroom"), limit, machine) != parent
                or assets["model"]["manifest"] != model["manifest"] or not _retry_image_matches(assets["image"], image)
                or state["candidates"][0].get("runtime_packages_sha256") != (image.get("environment") or {}).get("runtime_packages_sha256")):
            continue
        prior_executor = {**executor, "probe": {**probe, "executor_epoch": scope["executor_epoch"], "worker_sha256": scope["worker_sha256"]}}
        prior = {key: proposal[key] for key in ("plan", "reason", "limits", "recommendation_evidence")}
        target = {"proposal_template": prior, "model_manifest_sha256": model["manifest"]["digest"], "image_digest": image["digest"]}
        verify_calibration_outcome(service.store, db, row["id"], state, plan=old)
        result = _calibration_result(service, db, target, previous, prior_executor, True, None, job_id=row["job"])
        if result and result["task_id"] == row["id"] and result["job_id"] == row["job"]:
            reference = {k: result[k] for k in ("task_id", "job_id", "evidence_sha256")}
            reference["approval_sha256"] = digest({"scope": proposal["digest"], "grant": grant})
            return reference if source in (None, reference) else None
    return None


def calibration_replay_history(service, db, source, collector, current_task=None):
    from .calibration_evidence import verify_calibration_outcome

    after = None
    rows = db.execute("""SELECT t.id,t.state,t.plan,json_extract(p.data,'$.recommendation_evidence.collector_sha256') AS collector,
            json_extract(p.data,'$.recommendation_evidence.calibration_replay_after') AS predecessor,
            EXISTS(SELECT 1 FROM locks WHERE task_id=t.id) AS locked
        FROM resource_proposals p JOIN resource_grants g ON g.proposal_id=p.id JOIN tasks t ON t.id=g.task_id
        WHERE json_extract(p.data,'$.status')='activated' AND json_type(p.data,'$.recommendation_evidence.calibration_replay')='object'
          AND json_extract(p.data,'$.recommendation_evidence.calibration_replay.task_id')=?
          AND json_extract(p.data,'$.recommendation_evidence.calibration_replay.job_id')=?
        ORDER BY g.rowid DESC""", (source["task_id"], source["job_id"]))
    for row in rows:
        if row["id"] == current_task:
            continue
        state = json.loads(row["state"])
        if (row["locked"] or state.get("active_job") or state["status"] not in {"completed", "failed", "cancelled"}
                or (state.get("outcome") or {}).get("cleanup_confirmed") is not True):
            return None, "review_pending_collector_replay"
        try:
            verify_calibration_outcome(service.store, db, row["id"], state, plan=json.loads(row["plan"]))
        except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, RecursionError):
            return None, "review_pending_collector_replay"
        if row["collector"] == collector:
            if state["status"] == "completed":
                return json.loads(row["predecessor"]) if row["predecessor"] else None, "review_collector_replay"
            if after is None:
                outcome = state["outcome"]
                after = {"task_id": row["id"], "job_id": outcome["job_id"], "settlement_sha256": digest(outcome)}
    return after, None


def weight_loading_retry(service, db, target, observation, executor, model, image, owner, session_id, pid_limit=None, comparison_task_id=None):
    from .calibration_evidence import verified_pid_limit_failure, verified_weight_loader_failure
    from .container_runtime import runtime_digest
    from .deployment_advice import calibration_binding
    from .resource_contracts import ResourceProposal

    template = target["proposal_template"]
    supported = executor.get("probe", {}).get("sglang_sequential_weight_load")
    if image.get("engine") != "sglang" or target["engine"] != "sglang" or type(supported) is not int or supported != 1:
        return
    reviewed = ResourceProposal.model_validate({"request_id": "history-check", **template})
    plan, limits = reviewed.plan.model_dump(), reviewed.limits.model_dump()
    ids = plan["gpu_ids"]
    evidence = template["recommendation_evidence"]
    rows = db.execute("""
        WITH visible AS (
            SELECT p.data AS proposal, g.task_id FROM resource_proposals p
            JOIN resource_grants g ON g.proposal_id=p.id JOIN bindings b ON b.task_id=g.task_id AND b.session_id=p.root_session
            WHERE p.root_session=? AND json_extract(p.data,'$.decision')='allowed-once'
              AND json_extract(p.data,'$.status')='activated' AND json_extract(g.data,'$.revoked')=0
        )
        SELECT o.*, t.plan, t.state, p.data AS proposal FROM tasks t INDEXED BY deployment_task_placement
        JOIN resource_grants g ON g.id=json_extract(t.plan,'$.authorization_id') AND g.task_id=t.id
        JOIN resource_proposals p ON p.id=g.proposal_id JOIN operations o ON o.task_id=t.id AND o.action='calibrate'
        WHERE json_valid(t.plan) AND json_extract(t.plan,'$.kind')='capacity_calibration'
          AND json_extract(t.plan,'$.machine_id')=? AND json_extract(t.plan,'$.model_asset')=?
          AND json_extract(p.data,'$.recommendation_evidence.image_digest')=? AND json_extract(t.plan,'$.gpu_ids')=json(?)
          AND (? OR (p.root_session=? AND json_extract(t.state,'$.session_id')=p.root_session
                      AND EXISTS (SELECT 1 FROM bindings WHERE task_id=t.id AND session_id=p.root_session))
               OR EXISTS (SELECT 1 FROM visible WHERE json_extract(proposal,'$.recommendation_evidence.calibration.task_id')=t.id
                   AND json_extract(proposal,'$.recommendation_evidence.calibration.job_id')=o.id
                   AND json_extract(proposal,'$.recommendation_evidence.calibration.evidence_sha256')=json_extract(o.data,'$.result.evidence_sha256'))
               OR EXISTS (SELECT 1 FROM resource_proposals retry JOIN resource_grants rg ON rg.proposal_id=retry.id
                   JOIN json_each('["calibration_failure","pid_limit_failure"]') ref
                   WHERE json_extract(retry.data,'$.recommendation_evidence.'||ref.value||'.task_id')=t.id
                   AND json_extract(retry.data,'$.recommendation_evidence.'||ref.value||'.job_id')=o.id
                   AND json_extract(retry.data,'$.recommendation_evidence.'||ref.value||'.evidence_sha256')=json_extract(o.data,'$.result.evidence_sha256')
                   AND (rg.task_id IN (SELECT task_id FROM visible)
                        OR rg.task_id IN (SELECT json_extract(proposal,'$.recommendation_evidence.calibration.task_id') FROM visible))))
        ORDER BY o.rowid DESC LIMIT 16
        """, (session_id, plan["machine_id"], plan["model_asset"], image["digest"], json.dumps(ids), owner is True, session_id))
    devices = calibration_devices(observation, ids)
    ceiling = service.registry.get(plan["machine_id"])["policy"].get("max_pid_limit")
    pid_reference = weight_reference = None
    previous_comparison_task = None
    for row in rows:
        old, source, data = (json.loads(row[k]) for k in ("plan", "proposal", "data"))
        original_evidence = source["recommendation_evidence"]
        if pid_reference and row["task_id"] != weight_reference["task_id"]:
            continue
        original_image = source["assets"]["image"]
        original_model = source["assets"]["model"]
        mode = old["serving"].get("weight_load_mode")
        previous_comparison = original_evidence.get("pid_limit_failure")
        expected_limits = {**limits, "pid_limit": source["limits"].get("pid_limit")} if previous_comparison else limits
        if not previous_comparison and previous_comparison_task and pid_budget(limits.get("pid_limit")) < 512:
            expected_limits = {k: v for k, v in limits.items() if k != "pid_limit"}
        if ({k: v for k, v in old["serving"].items() if k != "weight_load_mode"} != plan["serving"]
                or any(old.get(k) != plan.get(k) for k in ("workload", "deadline_seconds", "max_tokens", "strategy", "engine_source_profile"))
                or source["limits"] != expected_limits
                or any(original_evidence.get(k) != evidence[k] for k in ("image_digest", "model_manifest_sha256", "model_revision"))
                or original_model["id"] != plan["model_asset"] or original_model["fleet_asset_revision"] != evidence["model_revision"]
                or original_model["manifest_digest"] != model["manifest"]["digest"] or original_model["manifest"]["config"] != model["manifest"]["config"]
                or original_image["id"] != old["image_asset"] or original_image["fleet_asset_revision"] != original_evidence["image_revision"]
                or image["id"] != plan["image_asset"] or image["fleet_asset_revision"] != evidence["image_revision"]
                or not _retry_image_matches(original_image, image)):
            continue
        same_registration = (old["image_asset"] == plan["image_asset"]
                             and all(original_evidence.get(k) == evidence[k] for k in ("image_revision", "executor_binding_sha256")))
        if previous_comparison:
            if same_registration and source["limits"].get("pid_limit") == 640:
                previous_comparison_task = row["task_id"]
            continue
        if mode == "sequential" and same_registration and not previous_comparison and (row["status"] != "failed" or not data.get("calibration_binding")):
            continue
        ended = data.get("ended_epoch")
        started = data.get("started_epoch", ended)
        submitted = data.get("submitted_epoch", started)
        if any(type(v) not in (float, int) for v in (submitted, started, ended)) or not 0 < submitted <= started <= ended:
            return
        try:
            original, _, observed = approved_environment(db, row["task_id"], old, started)
        except Incomparable:
            return
        state = json.loads(row["state"])
        if not data.get("calibration_binding"):
            return
        candidate = state["candidates"][0]
        scope = data["calibration_binding"]["scope"]
        if (calibration_devices(observed, ids) != devices or original["image"].get("engine") != "sglang"
                or not observed["identity"]["machine_fingerprint"] == observation["identity"]["machine_fingerprint"] == executor["machine_identity"]
                or any(scope.get(k) != executor.get(k) for k in ("node_identity", "machine_identity"))
                or scope.get("boot_id") != executor["probe"]["boot_id"]
                or scope.get("root") != executor["root"]
                or calibration_binding({**executor, "probe": {**executor["probe"], "executor_epoch": scope["executor_epoch"],
                                                              "worker_sha256": scope["worker_sha256"]}}) != original_evidence["executor_binding_sha256"]):
            continue
        if row["status"] != "failed":
            return
        if (data["calibration_conditions"] != calibration_conditions(old, source["limits"], original_evidence, observed)
                or candidate["kind"] != "capacity_calibration" or candidate["serving"] != old["serving"]
                or candidate["digest"] != digest({k: v for k, v in candidate.items() if k not in {"digest", "id"}})
                or candidate["plan_sha256"] != digest(old) or candidate["scope_sha256"] != source["digest"]
                or not candidate["image_digest"] == original["image"]["digest"] == image["digest"] == target["image_digest"]
                or not candidate["model_manifest_digest"] == original["model"]["manifest_digest"] == target["model_manifest_sha256"]
                or candidate["runtime_digest"] != runtime_digest(original["image"])
                or not candidate.get("runtime_packages_sha256") == original["image"].get("environment", {}).get("runtime_packages_sha256")
                == image.get("environment", {}).get("runtime_packages_sha256")):
            return
        if mode:
            if mode != "sequential" or not original_evidence.get("calibration_failure"):
                return
            current = verified_pid_limit_failure(service.store, db, row["task_id"], state, include_target=True)
            if not current:
                if same_registration and pid_reference is None:
                    continue
                return
            if current["job_id"] != row["id"] or current["pid_limit"] != pid_budget(source["limits"].get("pid_limit")):
                return
            pid_reference, weight_reference = current, original_evidence["calibration_failure"]
            continue
        reference = verified_weight_loader_failure(service.store, db, row["task_id"], state)
        if not reference or reference["job_id"] != row["id"] or pid_reference and reference != weight_reference:
            return
        retry = {**template, "plan": {**template["plan"], "serving": {**template["plan"]["serving"], "weight_load_mode": "sequential"}},
                 "recommendation_evidence": {**evidence, "calibration_failure": reference},
                 "reason": "The original SGLang safetensors loader failed to start a worker thread. Review a fixed calibration with sequential weight loading."}
        if pid_reference:
            public = {k: v for k, v in pid_reference.items() if k != "pid_target"}
            target["pid_limit_failure"] = public
            consumed = db.execute("""SELECT g.task_id FROM resource_proposals p JOIN resource_grants g ON g.proposal_id=p.id
                WHERE json_extract(p.data,'$.recommendation_evidence.pid_limit_failure.task_id')=?
                AND json_extract(p.data,'$.recommendation_evidence.pid_limit_failure.job_id')=? LIMIT 1""",
                                  (pid_reference["task_id"], pid_reference["job_id"])).fetchone()
            readback = bool(consumed and consumed[0] == previous_comparison_task and consumed[0] != comparison_task_id)
            if consumed and consumed[0] != comparison_task_id:
                target["review_blocker"] = "review_pid_comparison"
                if not readback:
                    return
            selected = 640 if readback else pid_limit
            if pid_reference["pid_limit"] != 512 or not readback and ceiling is not None and ceiling < 640:
                target["review_blocker"] = "review_pid_limit"
                return
            if selected != 640:
                target["review_blocker"] = "review_pid_limit"
                target["pid_limit_review_available"] = owner is True
                return
            if not readback:
                from .resource_probe import pid_headroom

                if not pid_headroom(observation, pid_reference, selected):
                    target["review_blocker"] = "review_pid_headroom"
                    target["pid_limit_review_available"] = owner is True
                    return
            retry["limits"] = {**limits, "pid_limit": selected}
            retry["recommendation_evidence"]["pid_limit_failure"] = public
            retry["reason"] = "The MUSA device linker failed while the sequential calibration container reached its PID limit and recorded new denials. Review a calibration changing only the container PID limit."
        return retry


def apply_calibration_history(service, db, target, observation, executor, model, image, owner, session_id, pid_limit=None, comparison_task_id=None,
                              *, ttft_slo_ms=None):
    from .deployment_advice import calibrated_trial

    result = _calibration_result(service, db, target, observation, executor, owner, session_id)
    try:
        template = target["proposal_template"]
        evidence = template["recommendation_evidence"]
        if not result and owner is True and evidence.get("single_node_pid_limit"):
            from .resource_contracts import ResourceProposal

            reviewed = ResourceProposal.model_validate({"request_id": "history-check", **template})
            replay = calibration_replay_source(service, db, reviewed.plan.model_dump(), reviewed.limits.model_dump(),
                                               evidence, observation, executor, model, image)
            if replay:
                collector = executor["probe"]["worker_sha256"]
                target.update(calibration_replay=replay, collector_sha256=collector)
                after, blocker = calibration_replay_history(service, db, replay, collector, comparison_task_id)
                retry = {"calibration_replay_after": after} if after else {}
                target.update(retry)
                template = {**template, "plan": {**template["plan"], "serving": {**template["plan"]["serving"], "weight_load_mode": "sequential"}},
                            "recommendation_evidence": {**evidence, "calibration_replay": replay, "collector_sha256": collector, **retry},
                            "reason": "Repeat the verified sequential calibration with the current collector and an independent resource grant."}
                target["proposal_template"] = template
                if blocker:
                    target["review_blocker"] = blocker
                result = _calibration_result(service, db, target, observation, executor, owner, session_id)
        if not result and not evidence.get("single_node_pid_limit"):
            retry = weight_loading_retry(service, db, target, observation, executor, model, image, owner, session_id, pid_limit, comparison_task_id)
            if retry:
                target["proposal_template"] = retry
                result = _calibration_result(service, db, target, observation, executor, owner, session_id)
        if result:
            target["calibration_observation"] = result
            pid_ceiling = None
            if target["proposal_template"]["recommendation_evidence"].get("pid_limit_failure"):
                pid_ceiling = service.registry.get(target["server_id"])["policy"].get("max_pid_limit")
            option, gap = calibrated_trial(target, model, observation, ttft_slo_ms, max_pid_limit=pid_ceiling)
            if gap:
                target["trial_blocker"] = gap
            return option
    finally:
        if target.get("review_blocker") in {"review_weight_loading_retry", "review_pid_limit", "review_pid_headroom", "review_pid_comparison",
                                            "review_collector_replay", "review_pending_collector_replay"}:
            target.pop("proposal_template", None)


def attach_calibration_observations(service, plan, observations, executors, models, images, *, owner=False, session_id=None, pid_limit=None, ttft_slo_ms=None):
    targets = plan["targets"]
    trials = []
    if not targets or owner is not True and not session_id:
        return trials
    with service.store.db() as db:
        db.execute("BEGIN")
        for target in targets:
            if not target.get("proposal_template"):
                continue
            node = target["server_id"]
            try:
                trial = apply_calibration_history(service, db, target, observations[node], executors[node], models[target["model_asset"]],
                                                  images[node, target["image_asset"]], owner, session_id, pid_limit, ttft_slo_ms=ttft_slo_ms)
                if trial:
                    trials.append(trial)
            except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError, sqlite3.DatabaseError):
                continue
    if all(not target.get("proposal_template") for target in targets):
        plan["execution_blockers"] = sorted({target["review_blocker"] for target in targets})
    return trials
