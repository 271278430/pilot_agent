"""Compare reviewed single-node layouts and retain the owner's selected evidence."""

import json
from itertools import combinations

from repopilot.storage import now

from .deployment_comparison import (
    layout_difference,
    load_run,
    placement_difference,
    read_result,
    sha,
)
from .store import digest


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


def attach_layout_comparison(advice, runs):
    options = [o for o in (advice["preferred"], *advice["alternatives"]) if o]
    eligible = [o for o in options if o["topology"] in ("single_gpu", "single_node_tp") and o.get("proposal_template")]
    calibration = advice.get("calibration") or {}
    targets = [t for t in calibration.get("targets", []) if t.get("proposal_template")]
    site = len({o["nodes"][0]["server_id"] for o in eligible} | {t["server_id"] for t in targets}) > 1
    engine = advice.get("comparison_engine") or (None if site else "sglang")
    if engine:
        eligible = [o for o in eligible if o["engine"] == engine]
        targets = [t for t in targets if t.get("engine") == engine]
    layouts = [o["nodes"][0] for o in eligible] + targets
    keys = {(n["server_id"], n["model_asset"], n["image_asset"], tuple(n["gpu_ids"])) for n in layouts}
    if len(keys) < 2 or (engine == "vllm" and len({k[0] for k in keys}) < 2):
        return
    protocol = advice["experiment_protocol"]
    measured = [(o, o["observed_baseline"]) for o in eligible if (o.get("observed_baseline") or {}).get("job_id") in runs]
    report = {"status": "awaiting_tests", "reason": "awaiting_tests", "objective": advice["objective"],
              "metric": protocol["metric"], "ttft_slo_ms": protocol["ttft_slo_ms"],
              "model_asset": advice["model_asset"], "context_length": advice["context_length"],
              "concurrency": advice["concurrency"], "total_layouts": len(keys), "tested_layouts": len(measured)}
    advice["layout_comparison"] = report
    site = len({k[0] for k in keys}) > 1
    if advice.get("comparison_engine"):
        report["comparison_engine"] = advice["comparison_engine"]
    if site:
        report.update(comparison_scope="across_servers", server_ids=sorted({k[0] for k in keys}), comparison_engine=advice.get("comparison_engine"))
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
        reason = placement_difference(first, second) if site else layout_difference(first, second, compare_recipes=True)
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
        node, = option["nodes"]
        if site:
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
    results.sort(key=lambda r: (r["server_id"], len(r["gpu_ids"]), r["gpu_ids"]))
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


def sources_verified(service, db, report):
    try:
        site_runs = []
        for result in report["results"]:
            summary = {"job_id": result["job_id"]}
            site = report.get("comparison_scope") == "across_servers"
            run = load_run(service, db, summary, max_bytes=2 << 20, placement=site)
            if site:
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


def shared_decision(service, session, request, manifest, server_ids):
    with service.store.db() as db:
        db.execute("BEGIN")
        row = db.execute("""
            SELECT d.id FROM deployment_decision_shares s JOIN deployment_decisions d ON d.id=s.decision_id
            JOIN bindings b ON b.session_id=s.session_id JOIN tasks t ON t.id=b.task_id
            WHERE s.session_id=? AND json_extract(d.report,'$.model_asset')=? AND json_extract(d.report,'$.context_length')=?
              AND json_extract(d.report,'$.concurrency')=? AND json_extract(d.report,'$.objective')=?
              AND json_extract(d.report,'$.ttft_slo_ms') IS ? AND json_extract(d.report,'$.results[0].model_manifest_sha256')=?
              AND json_extract(d.report,'$.comparison_engine') IS ?
              AND (SELECT count(DISTINCT json_extract(value,'$.server_id')) FROM json_each(d.report,'$.results'))=?
              AND NOT EXISTS (SELECT 1 FROM json_each(d.report,'$.results')
                  WHERE json_extract(value,'$.server_id') NOT IN (SELECT value FROM json_each(?)))
              AND json_extract(t.state,'$.session_id')=s.session_id
            ORDER BY d.rowid DESC LIMIT 1""", (session, request.model_asset, request.context_length or 1024, request.concurrency or 1,
                                              request.objective, request.ttft_slo_ms, manifest, request.comparison_engine,
                                              len(server_ids), json.dumps(server_ids))).fetchone()
        if not row:
            return None
        try:
            saved = read_decision(db, row["id"])
        except (ValueError, TypeError, KeyError):
            return {"id": row["id"], "basis": "owner_shared_archive", "source_status": "changed_or_missing"}
        report = saved["report"]
        value = {"id": saved["id"], "created": saved["created"], "objective": report["objective"], "metric": report["metric"],
                 "tested_layouts": report["tested_layouts"], "basis": "owner_shared_archive"}
        if report.get("comparison_scope") == "across_servers":
            value.update(comparison_scope="across_servers", timing_scope=report["timing_scope"], cost_scope=report["cost_scope"])
        if not sources_verified(service, db, report):
            return {**value, "source_status": "changed_or_missing"}
        winner = report["winner"]
        return {**value, "source_status": "verified", "reason": report["reason"],
                "winner": {k: winner[k] for k in ("server_id", "gpu_ids", "job_id", "value", "attempted", "successful")} if winner else None}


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
