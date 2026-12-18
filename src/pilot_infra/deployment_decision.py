"""Compare reviewed single-node layouts and retain the owner's selected evidence."""

import json
from itertools import combinations

from repopilot.storage import now

from .contracts import InfraPlan, ServingConfig
from .deployment_comparison import (
    layout_difference,
    load_run,
    physical_devices,
    placement_difference,
    read_result,
    runtime_conditions,
    sha,
)
from .fleet_worker import cuda_driver_binding
from .resource_contracts import SingleNodeHostLimits
from .store import digest

LAYOUT_FIELDS = ("topology", "parallel", "layout_sha256", "rank_evidence_sha256")


def site_measurement(run, objective):
    conditions, _devices, cases, _, _ = run
    case, = cases.values()
    source = conditions["comparison"]
    metric = case["ttft_goodput"]["requests_per_second"] if objective == "throughput" else case[
        "ttft_p95_ms" if objective == "latency" else "gpu_seconds_per_success"]
    return {"engine": source["engine"], "engine_version": conditions["runtime"][0][1][source["engine"]], "platform": source["platform"],
            "gpu_model": conditions["gpu_type"][0], "driver": conditions["gpu_type"][1], "gpu_memory_mib": conditions["gpu_type"][2],
            "cpu_cores": conditions["settings"][4]["cpu_cores"], "host_memory_gib": conditions["settings"][4]["memory_gib"],
            "gpu_seconds_per_success": case["gpu_seconds_per_success"], "value": metric}


def attach_layout_comparison(advice, runs, *, server_ids=()):
    options = [o for o in (advice["preferred"], *advice["alternatives"]) if o]
    eligible = [o for o in options if len(o["nodes"]) == 1 and o.get("proposal_template") and
                (o["topology"] in ("single_gpu", "single_node_tp") or o.get("rank_capture_available"))]
    calibration = advice.get("calibration") or {}
    targets = [t for t in calibration.get("targets", []) if t.get("proposal_template")]
    site = len({o["nodes"][0]["server_id"] for o in eligible} | {t["server_id"] for t in targets}) > 1
    engine = advice.get("comparison_engine")
    if not engine and not site:
        engines = {o["engine"] for o in eligible} | {t["engine"] for t in targets}
        engine = "vllm" if engines == {"vllm"} else "sglang"
    if engine:
        eligible = [o for o in eligible if o["engine"] == engine]
        targets = [t for t in targets if t.get("engine") == engine]
    def placement(node, layout):
        return (node["server_id"], node["model_asset"], node["image_asset"], tuple(node["gpu_ids"]), layout)

    distinct = {placement(o["nodes"][0], o.get("layout_sha256")): o for o in eligible}
    eligible = list(distinct.values())
    keys = distinct.keys() | {placement(t, None) for t in targets}
    if len(keys) < 2:
        return
    protocol = advice["experiment_protocol"]
    measured = [(o, obs) for o in eligible if (obs := o.get("observed_baseline") or {}).get("job_id") in runs
                and o.get("layout_sha256") == obs.get("layout_sha256")]
    report = {"status": "awaiting_tests", "reason": "awaiting_tests", "objective": advice["objective"],
              "metric": protocol["metric"], "ttft_slo_ms": protocol["ttft_slo_ms"],
              "model_asset": advice["model_asset"], "context_length": advice["context_length"],
              **{k: advice[k] for k in ("input_tokens", "output_tokens", "single_node_gpu_count", "single_node_host_limits", "single_node_pid_limit") if k in advice},
              "concurrency": advice["concurrency"], "total_layouts": len(keys), "tested_layouts": len(measured)}
    advice["layout_comparison"] = report
    if advice.get("single_node_gpu_count"):
        report["selected_server_ids"] = sorted(server_ids)
    site = len({k[0] for k in keys}) > 1
    if advice.get("comparison_engine"):
        report["comparison_engine"] = advice["comparison_engine"]
    if site:
        report.update(comparison_scope="across_servers", server_ids=sorted({k[0] for k in keys}), comparison_engine=advice.get("comparison_engine"))
    elif engine == "vllm":
        report["comparison_scope"] = "within_server"
    unavailable = {o["topology"] for o in options if o.get("rank_capture_available") is False}
    if engine == "vllm":
        unavailable.update(t for check in advice.get("prefill_context_checks", []) for t in check["topologies"])
    if unavailable:
        report["unmeasured_topologies"] = sorted(unavailable)
    check_origin = site or engine == "vllm"
    if (calibration.get("target_count", 0) > len(calibration.get("targets", []))
            or advice["alternatives_total"] > len(advice["alternatives"])):
        report.update(status="not_comparable", reason="candidate_limit")
        return
    if site and len({o["engine"] for o in eligible} | {t["engine"] for t in targets}) > 1:
        report.update(status="not_comparable", reason="engine_protocol_mismatch")
        return
    if not site and len({k[1:3] for k in keys}) > 1:
        report.update(status="not_comparable", reason="asset_mismatch")
        return
    if protocol["needs_ttft_slo"]:
        report.update(status="not_comparable", reason="needs_ttft_slo")
        return
    if len(measured) != len(keys):
        return
    for (_, left), (_, right) in combinations(measured, 2):
        first, second = runs[left["job_id"]], runs[right["job_id"]]
        reason = placement_difference(first, second) if check_origin else layout_difference(first, second, compare_recipes=True)
        if reason:
            report.update(status="not_comparable", reason=reason)
            return
    results = []
    for option, observed in measured:
        case, = observed["cases"]
        metric = report["metric"]
        value = case["ttft_goodput"]["requests_per_second"] if metric == "ttft_goodput.requests_per_second" else case[metric]
        row = {k: observed[k] for k in ("server_id", "gpu_ids", "job_id", "task_id", "evidence_sha256",
                                         "launch_job_id", "launch_evidence_sha256", "ttft_target_met", "model_manifest_sha256", "image_digest")}
        if "parallel" in observed:
            row.update({k: observed[k] for k in LAYOUT_FIELDS})
        node, = option["nodes"]
        if check_origin:
            run = runs[observed["job_id"]]
            sample = run[0]["comparison"]
            row.update(site_measurement(run, report["objective"]))
            report.update(timing_scope="host_client_end_to_end", transport=sample["origin"]["transport"],
                          precision=sample["origin"]["dtype"], cost_scope="timed_gpu_seconds_only")
        row.update(model_asset=node["model_asset"], image_asset=node["image_asset"], value=value,
                   attempted=case["attempted"], successful=case["successful"], peak_client_concurrency=case["peak_client_concurrency"], input_tokens=case["input_length"],
                   output_tokens=case["expected_output_tokens"], mem_fraction_static=option["mem_fraction_static"])
        if observed.get("calibration"):
            row["calibration"] = observed["calibration"]
        results.append(row)
    results.sort(key=lambda r: (r["server_id"], len(r["gpu_ids"]), r["gpu_ids"], r.get("layout_sha256", "")))
    eligible_results = [r for r in results if r["ttft_target_met"] is not False]
    report.update(status="measured", results=results, winner=None, reason="slo_unmet")
    if eligible_results:
        select = max if report["objective"] == "throughput" else min
        best = select(r["value"] for r in eligible_results)
        winners = [r for r in eligible_results if r["value"] == best]
        report["winner"] = winners[0] if len(winners) == 1 else None
        report["reason"] = None if report["winner"] else "tied"
    if report["winner"] and all(o in eligible or not o.get("proposal_template") and not o.get("source_task_id") for o in options):
        selected = next(o for o, sample in measured if sample["job_id"] == report["winner"]["job_id"])
        advice["preferred"] = selected
        advice["alternatives"] = [o for o in options if o is not selected]
    report["evidence_sha256"] = digest(report)


def sources_verified(service, db, report, *, runs=None):
    try:
        site_runs = []
        if report.get("single_node_gpu_count") is not None:
            selected = report["selected_server_ids"]
            if (type(report["single_node_gpu_count"]) is not int or not 1 <= report["single_node_gpu_count"] <= 8
                    or not isinstance(selected, list) or selected != sorted(set(selected))
                    or any(r["server_id"] not in selected for r in report["results"])):
                return False
        for result in report["results"]:
            summary = {"job_id": result["job_id"]}
            check_origin = report.get("comparison_scope") in {"across_servers", "within_server"}
            run = load_run(service, db, summary, max_bytes=2 << 20, placement=check_origin)
            if report.get("single_node_host_limits") or report.get("single_node_pid_limit") is not None:
                selected_host = SingleNodeHostLimits.model_validate(report["single_node_host_limits"]).model_dump() if report.get("single_node_host_limits") else {}
                if report.get("single_node_pid_limit") is not None:
                    if not run[0].get("pid_parent_sha256"):
                        return False
                    selected_host["pid_limit"] = report["single_node_pid_limit"]
                row = db.execute("SELECT json_extract(data,'$.limits') FROM resource_grants WHERE task_id=?", (result["task_id"],)).fetchone()
                approved = json.loads(row[0]) if row else {}
                if any(approved.get(k) != requested for k, requested in selected_host.items()):
                    return False
            workload = run[0]["settings"][1]
            if (workload["input_lengths"] != [result["input_tokens"]] or workload["max_new_tokens"] != result["output_tokens"]
                    or any(report[k] != result[k] for k in ("input_tokens", "output_tokens") if k in report)):
                return False
            if (any(result.get(k) != summary.get(k) for k in LAYOUT_FIELDS) or result["server_id"] != run[0]["node"][0]
                    or result["gpu_ids"] != list(run[1]) or result["mem_fraction_static"] != run[0]["settings"][0]["mem_fraction_static"]
                    or report.get("single_node_gpu_count") not in (None, len(run[1]))
                    or (result["model_manifest_sha256"], result["image_digest"]) != run[0]["assets"][:2]):
                return False
            if check_origin:
                observed = site_measurement(run, report["objective"])
                origin = run[0]["comparison"]["origin"] or {}
                if (any(result.get(k) != v for k, v in observed.items()) or report.get("transport") != origin.get("transport")
                        or report.get("precision") != origin.get("dtype")):
                    return False
                site_runs.append(run)
            if any(summary[k] != result[k] for k in ("task_id", "launch_job_id", "launch_evidence_sha256", "evidence_sha256")):
                return False
            if source := result.get("calibration"):
                job = db.execute("SELECT * FROM operations WHERE id=? AND task_id=? AND action='calibrate' AND status='completed'",
                                 (source["job_id"], source["task_id"])).fetchone()
                if not job or json.loads(job["data"])["result"]["evidence_sha256"] != source["evidence_sha256"]:
                    return False
                read_result(service.store, source["task_id"], job, 2 << 20)
            if runs is not None:
                runs[result["job_id"]] = run
        if any(placement_difference(a, b) for a, b in combinations(site_runs, 2)):
            return False
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError):
        return False
    return True


def read_decision(db, key):
    row = db.execute("SELECT * FROM deployment_decisions WHERE id=?", (key,)).fetchone()
    if not row:
        raise ValueError("Unknown layout decision")
    report = json.loads(row["report"])
    if report.pop("evidence_sha256", None) != key or digest(report) != key:
        raise ValueError("Saved layout decision changed")
    return {"id": key, "created": row["created"], "report": {**report, "evidence_sha256": key}}


def placement_key(node, layout):
    return node["server_id"], tuple(node["gpu_ids"]), node["model_asset"], node["image_asset"], layout


def current_placement(row, run, options, images, observations, executors):
    from .deployment_history import default_adapter_digest

    server, cards = row["server_id"], row["gpu_ids"]
    try:
        proposal = options[placement_key(row, row.get("layout_sha256"))]["proposal_template"]
        plan = InfraPlan.model_validate(proposal["plan"]).model_dump()
        limits = proposal["limits"]
        conditions, devices = run[:2]
        serving, workload, slo, performance, quota, cpus, pids = conditions["settings"][:7]
        observation, executor = observations[server], executors[server]
        image = images[server, row["image_asset"]]
        cuda = executor.get("cuda_runtime") or {}
        binding = cuda_driver_binding(cuda.get("mode", "nvidia"), cuda.get("driver_mounts", [])) if image["platform"] == "cuda" else None
        return (conditions.get("pid_parent_sha256") == (proposal.get("recommendation_evidence") or {}).get("pid_parent_sha256")
                and plan["serving"] == ServingConfig.model_validate(serving).model_dump() and plan["workload"] == workload
                and (plan["ttft_slo_ms"], plan["performance_required"]) == (slo, performance)
                and conditions["settings"][7:] == (default_adapter_digest(), digest({}))
                and {k: limits[k] for k in quota} == quota and (limits.get("cpu_ids"), limits.get("pid_limit")) == (cpus, pids)
                and conditions["node"] == (server, observation["identity"]["machine_fingerprint"], executor["probe"]["boot_id"])
                and executor["machine_identity"] == conditions["node"][1]
                and physical_devices(observation, cards) == (devices, conditions["gpu_type"])
                and conditions["runtime"] == (runtime_conditions(image), binding)
                and conditions["assets"][1:] == (image["digest"], image["environment"].get("runtime_packages_sha256")))
    except (KeyError, ValueError, TypeError, AttributeError):
        return False


def newer_observation(db, results, options):
    for row in results:
        option = options[placement_key(row, row.get("layout_sha256"))]
        current = (option.get("observed_baseline") or {}).get("job_id")
        if current and current != row["job_id"] and db.execute(
                "SELECT 1 FROM operations n JOIN operations o ON o.id=? WHERE n.id=? AND n.rowid>o.rowid",
                (row["job_id"], current)).fetchone():
            return True
    return False


def shared_decision(service, session, request, manifest, advice, images, observations, executors):
    server_ids = list(observations)
    with service.store.db() as db:
        db.execute("BEGIN")
        row = db.execute("""
            SELECT d.id FROM deployment_decision_shares s JOIN deployment_decisions d ON d.id=s.decision_id
            JOIN bindings b ON b.session_id=s.session_id JOIN tasks t ON t.id=b.task_id
            WHERE s.session_id=? AND json_extract(d.report,'$.model_asset')=? AND json_extract(d.report,'$.context_length')=?
              AND json_extract(d.report,'$.concurrency')=? AND json_extract(d.report,'$.objective')=?
              AND json_extract(d.report,'$.ttft_slo_ms') IS ? AND json_extract(d.report,'$.results[0].model_manifest_sha256')=?
              AND json_extract(d.report,'$.comparison_engine') IS ?
              AND json_extract(d.report,'$.single_node_gpu_count') IS ?
              AND json_extract(d.report,'$.single_node_pid_limit') IS ?
              AND json_extract(d.report,'$.single_node_host_limits') IS json(?)
              AND NOT EXISTS (SELECT 1 FROM json_each(d.report,'$.results')
                  WHERE json_extract(value,'$.output_tokens') IS NOT ?
                     OR json_extract(value,'$.input_tokens') IS NOT coalesce(?,min(1024,? -
                         CASE WHEN coalesce(json_extract(value,'$.engine'),'sglang')='sglang' THEN 2 ELSE 0 END)))
              AND (json_extract(d.report,'$.selected_server_ids')=json(?) OR
                  (json_type(d.report,'$.selected_server_ids') IS NULL AND
                   (SELECT count(DISTINCT json_extract(value,'$.server_id')) FROM json_each(d.report,'$.results'))=?))
              AND NOT EXISTS (SELECT 1 FROM json_each(d.report,'$.results')
                  WHERE json_extract(value,'$.server_id') NOT IN (SELECT value FROM json_each(?)))
              AND json_extract(t.state,'$.session_id')=s.session_id
            ORDER BY d.rowid DESC LIMIT 1""", (session, request.model_asset, request.effective_context, request.concurrency or 1,
                                              request.objective, request.ttft_slo_ms, manifest, request.comparison_engine, request.single_node_gpu_count, request.single_node_pid_limit,
                                              request.single_node_host_limits.model_dump_json() if request.single_node_host_limits else None,
                                              request.output_tokens or 48, request.input_tokens, request.effective_context - (request.output_tokens or 48),
                                              json.dumps(sorted(server_ids)), len(server_ids), json.dumps(server_ids))).fetchone()
        if not row:
            return None
        try:
            saved = read_decision(db, row["id"])
        except (ValueError, TypeError, KeyError):
            return {"id": row["id"], "basis": "owner_shared_archive", "source_status": "changed_or_missing"}
        report = saved["report"]
        value = {"id": saved["id"], "created": saved["created"], "objective": report["objective"], "metric": report["metric"],
                 **{k: report[k] for k in ("input_tokens", "output_tokens", "single_node_gpu_count", "single_node_host_limits", "single_node_pid_limit") if k in report},
                 "tested_layouts": report["tested_layouts"], "basis": "owner_shared_archive"}
        if report.get("comparison_scope") in {"across_servers", "within_server"}:
            value.update(comparison_scope=report["comparison_scope"], timing_scope=report["timing_scope"], cost_scope=report["cost_scope"])
        runs = {}
        if not sources_verified(service, db, report, runs=runs):
            return {**value, "source_status": "changed_or_missing"}
        options = {placement_key(o["nodes"][0], o.get("layout_sha256")): o
                   for o in (advice["preferred"], *advice["alternatives"]) if o and o.get("proposal_template") and len(o["nodes"]) == 1}
        latest = advice.get("layout_comparison") or {}
        if latest.get("status") == "not_comparable" or latest.get("total_layouts") != report["total_layouts"] or not all(
                current_placement(r, runs[r["job_id"]], options, images, observations, executors) for r in report["results"]):
            return {**value, "source_status": "verified", "applicability": "recheck_placement"}
        if newer_observation(db, report["results"], options):
            return {**value, "source_status": "verified", "applicability": "newer_observation"}
        winner = report["winner"]
        return {**value, "source_status": "verified", "applicability": "placement_matches", "reason": report["reason"],
                "winner": {k: winner[k] for k in ("server_id", "gpu_ids", "job_id", "value", "attempted", "successful", *LAYOUT_FIELDS)
                           if k in winner} if winner else None}


def layout_decisions(service, action, args, session=""):
    if action == "save":
        from .distributed_service import DistributedService

        if not isinstance(args, dict) or set(args) != {"query", "expected_sha256"} or not sha(args["expected_sha256"]):
            raise ValueError("Select a measured layout comparison to save")
        result = DistributedService(service).readiness(args["query"], owner=True)
        report = result.get("deployment_advice", {}).get("layout_comparison") or {}
        if report.get("status") != "measured" or report.get("evidence_sha256") != args["expected_sha256"]:
            raise ValueError("Layout comparison changed; compare the current selection again")
        with service.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            if not sources_verified(service, db, report):
                raise ValueError("Layout comparison evidence changed")
            db.execute("INSERT OR IGNORE INTO deployment_decisions(id,created,report) VALUES(?,?,?)",
                       (report["evidence_sha256"], now(), json.dumps(report, ensure_ascii=False)))
        args = {"id": report["evidence_sha256"]}
    with service.store.db() as db:
        if action == "list" and args == {}:
            rows = db.execute("SELECT id,created,json_extract(report,'$.model_asset') model_asset,"
                              "json_extract(report,'$.objective') objective FROM deployment_decisions ORDER BY rowid DESC LIMIT 50")
            return {"decisions": [dict(row) for row in rows]}
        if action not in ("get", "save", "share", "unshare") or not isinstance(args, dict) or set(args) != {"id"} or not sha(args["id"]):
            raise ValueError("Select a saved layout decision")
        db.execute("BEGIN IMMEDIATE" if action in ("share", "unshare") else "BEGIN")
        key = args["id"]
        if action in ("share", "unshare") and (not session or not db.execute(
                "SELECT 1 FROM bindings b JOIN tasks t ON t.id=b.task_id WHERE b.session_id=? AND json_extract(t.state,'$.session_id')=?",
                (session, session)).fetchone()):
            raise ValueError("Select the owning Pilot task Session")
        if action == "unshare":
            db.execute("DELETE FROM deployment_decision_shares WHERE session_id=? AND decision_id=?", (session, key))
            return {"id": key, "session_id": session, "shared": False}
        saved = read_decision(db, key)
        verified = sources_verified(service, db, saved["report"])
        if action == "share":
            if not verified:
                raise ValueError("Layout comparison evidence changed")
            db.execute("INSERT OR IGNORE INTO deployment_decision_shares VALUES(?,?)", (session, key))
            return {"id": key, "session_id": session, "shared": True}
        if session:
            saved["shared"] = bool(db.execute("SELECT 1 FROM deployment_decision_shares WHERE session_id=? AND decision_id=?", (session, key)).fetchone())
        return {**saved, "source_status": "verified" if verified else "changed_or_missing"}
