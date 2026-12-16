import hashlib
import http.client
import json
import math
import re
import time
import uuid
from typing import Annotated, Literal
from urllib.parse import urlsplit

from pydantic import Field

from repopilot.storage import now

from .benchmark import quality_scope
from .contracts import IDLE_PAUSE_REASON, Contract, ServingConfig
from .deployment_comparison import Incomparable, load_run, read_artifact, read_result, require
from .store import digest

ID = Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]
Factor = Literal["operator_build", "context_length", "mem_fraction_static", "attention_backend", "disable_cuda_graph",
                 "max_running_requests", "chunked_prefill_size", "disable_radix_cache", "speculative_algorithm"]
Objective = Literal["ttft_p95_ms", "latency_p95_ms", "output_tokens_per_second", "gpu_seconds_per_success"]
SETTING_TYPES = {"context_length": int, "mem_fraction_static": float, "attention_backend": str,
                 "disable_cuda_graph": bool, "max_running_requests": int, "chunked_prefill_size": int, "disable_radix_cache": bool,
                 "speculative_algorithm": str}
EVIDENCE_LIMIT = 16 << 20
LOG_LIMIT = 2 << 20
RECORD_ERRORS = (OSError, ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError, RecursionError)


class OptimizationInspect(Contract):
    task_id: ID
    experiment_id: ID | None = None
    profile_job_id: ID | None = None
    operator_build_task_id: ID | None = None


class OptimizationPrepare(Contract):
    task_id: ID
    baseline_job_id: ID
    request_id: str = Field(pattern=r"^[a-zA-Z0-9_-]{8,100}$")
    factor: Factor
    value: bool | int | float | str
    objective: Objective
    minimum_gain_pct: float = Field(gt=0, le=100, strict=True, allow_inf_nan=False)
    maximum_rollback_regression_pct: float = Field(0, ge=0, lt=100, strict=True, allow_inf_nan=False)
    gpu_hour_price: float | None = Field(default=None, ge=0, le=1e6, strict=True, allow_inf_nan=False)


class OptimizationAdvance(Contract):
    task_id: ID
    experiment_id: ID


def read_runtime_settings(endpoint, image=None, serving=None):
    from .fleet_worker import ngram_supported
    from .speculative_decoding import ngram_setting

    address = urlsplit(endpoint)
    if address.scheme != "http" or not address.hostname:
        return {}
    for route in ("/server_info", "/get_server_info"):
        connection = http.client.HTTPConnection(address.hostname, address.port, timeout=2)
        try:
            connection.request("GET", address.path.rstrip("/") + route)
            response = connection.getresponse()
            if response.status == 404:
                continue
            if response.status != 200:
                return {}
            data = response.read(262145)
            if len(data) > 262144:
                return {}
            info = json.loads(data)
            if not isinstance(info, dict):
                return {}
            args = info.get("server_args", info)
            if not isinstance(args, dict):
                return {}
            settings = {key: args[key] for key, kind in SETTING_TYPES.items() if key != "speculative_algorithm" and type(args.get(key)) is kind
                    and (kind is not float or math.isfinite(args[key])) and (kind is not str or re.fullmatch("[a-z0-9_]{1,40}", args[key]))}
            if ngram_supported(image) and (algorithm := ngram_setting(info, args, serving or {})):
                settings["speculative_algorithm"] = algorithm
                settings["ngram_runtime"] = {k: args[k] for k in ("page_size", "disable_overlap_schedule")}
            return settings
        except (OSError, ValueError, http.client.HTTPException, RecursionError):
            return {}
        finally:
            connection.close()
    return {}


def latest_change(db, task_id):
    row = db.execute("SELECT id FROM operations WHERE task_id=? AND action IN ('launch','rollback','stop') "
                     "AND json_extract(data,'$.dispatch_state') IS NOT 'not_started' ORDER BY rowid DESC LIMIT 1",
                     (task_id,)).fetchone()
    return row[0] if row else None


def bind_stage(db, task_id, operation, action, data, binding):
    experiment, stage, change, expected_candidate, owner = binding
    row = db.execute("SELECT state FROM optimization_experiments WHERE id=? AND task_id=?", (experiment, task_id)).fetchone()
    require(row, "experiment_not_found")
    state = json.loads(row[0])
    require(stage not in state["jobs"], "stage_already_submitted")
    require(latest_change(db, task_id) == change, "service_changed")
    live = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()[0])
    require(live.get("service_candidate") == expected_candidate, "service_changed")
    require(live.get("owner_optimization_id") in (None, experiment), "different_owner_experiment")
    require(owner or live.get("execution_mode") != "manual", "manual_control")
    state["jobs"][stage] = operation
    data.update(optimization_id=experiment, optimization_stage=stage)
    db.execute("UPDATE optimization_experiments SET state=? WHERE id=?", (json.dumps(state), experiment))


def measured_run(service, db, task_id, job_id, cid=None, frozen_digest=None, *, operator=False, build_id=None):
    row = db.execute("SELECT * FROM operations WHERE id=? AND task_id=?", (job_id, task_id)).fetchone()
    require(row, "job_not_found")
    cid = cid or json.loads(row["data"])["candidate_id"]
    state = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (task_id,)).fetchone()[0])
    candidate = next((c for c in state["candidates"] if c["id"] == cid), None)
    require(candidate and (frozen_digest is None or candidate["digest"] == frozen_digest), "candidate_mismatch")
    if operator or json.loads(row["data"]).get("result", {}).get("identity", {}).get("runtime") == "docker":
        from .operator_experiment import engine_measurement

        summary, run, candidate = engine_measurement(service, db, service.store.get(task_id), row, candidate, operator=operator, build_id=build_id)
    else:
        summary = {"job_id": job_id}
        run = load_run(service, db, summary, max_bytes=EVIDENCE_LIMIT,
                       optimization={"task_id": task_id, "candidate_id": cid, "candidate_digest": candidate["digest"]})
    if candidate["serving"].get("speculative_algorithm") == "NGRAM":
        from .speculative_decoding import review_ngram

        raw = read_result(service.store, task_id, row, EVIDENCE_LIMIT)
        stats = review_ngram(raw, candidate["digest"], job_id, run[4], json.loads(row["data"])["started_epoch"], run[3])
        summary["speculative_decoding"] = stats
        run[3].add(stats["request_id"])
    return summary, run, candidate


def compare_experiment(first, second, config, *, restoring=False):
    summary, (before, devices, baseline, requests, container), parent = first
    measured, (after, placed, cases, new_requests, new_container), candidate = second
    factor, objective = config["factor"], config["objective"]
    require(requests.isdisjoint(new_requests) and container != new_container, "reused_evidence")
    require(devices == placed and {k: v for k, v in before.items() if k != "settings"} ==
            {k: v for k, v in after.items() if k != "settings"}, "environment_changed")
    require(before["settings"][1:] == after["settings"][1:] and baseline.keys() == cases.keys(), "workload_changed")
    expected = dict(parent["serving"])
    if not restoring and factor != "operator_build":
        expected[factor] = config["value"]
    if not restoring:
        require(candidate["parent_id"] == parent["id"], "candidate_mismatch")
    require(digest(expected) == digest(candidate["serving"]), "multiple_factors")
    actual, reference = measured["effective_settings"], summary["effective_settings"]
    if factor == "operator_build":
        if not restoring:
            require(candidate["digest"] == config["operator_candidate_digest"] and measured["profile"]["operator"]["source_sha256"]
                    == config["operator"]["source_sha256"], "operator_execution_unverified")
    else:
        require(factor in actual and factor in reference and type(actual[factor]) is SETTING_TYPES[factor]
                and actual[factor] == (reference[factor] if restoring else config["value"]), "setting_unverified")
    def other_settings(values):
        return {k: v for k, v in values.items() if k != factor and (k, v) != ("speculative_algorithm", "disabled")
                and (k != "ngram_runtime" or factor == "speculative_algorithm")}
    require(other_settings(actual) == other_settings(reference),
            "other_runtime_settings_changed")
    values = []
    for key, a in baseline.items():
        b = cases[key]
        require(factor == "disable_radix_cache" and not restoring or a["cached_input_tokens"] == b["cached_input_tokens"], "cache_conditions_changed")
        previous, current = a[objective], b[objective]
        require(all(type(v) in (int, float) and math.isfinite(v) and v > 0 for v in (previous, current)), "measurement_missing")
        gain = (current - previous) / previous * (100 if objective == "output_tokens_per_second" else -100)
        values.append({"input_length": key[0], "concurrency": key[1], "baseline": previous, "candidate": current,
                       "gain_pct": gain, "attempted": b["attempted"], "successful": b["successful"]})
        if factor == "disable_radix_cache":
            values[-1].update(baseline_cached_input_tokens=a["cached_input_tokens"], candidate_cached_input_tokens=b["cached_input_tokens"])
    target = measured["ttft_target_met"]
    tolerance = config.get("maximum_rollback_regression_pct", 0)
    required_gain = -tolerance if restoring else config["minimum_gain_pct"]
    objective_met = all(item["gain_pct"] >= required_gain or math.isclose(item["gain_pct"], required_gain, abs_tol=1e-12)
                        for item in values)
    accepted = target is not False and objective_met
    return {"accepted": accepted, "ttft_target_met": target, "objective": objective, "cases": values,
            **({"configuration_verified": True, "objective_recovered": objective_met, "maximum_rollback_regression_pct": tolerance} if restoring else {}),
            **({"operator_execution": measured["profile"]["operator"]} if factor == "operator_build" and not restoring else {}),
            **({"speculative_decoding": measured["speculative_decoding"]} if factor == "speculative_algorithm" and not restoring else {}),
            "job_id": measured["job_id"], "baseline_sha256": summary["evidence_sha256"], "candidate_sha256": measured["evidence_sha256"],
            **quality_scope(before["settings"][1]), "timing_scope": "client_stream",
            "statistical_significance_established": False}


def validate_capacity(first, holdout):
    a, b = first[1], holdout[1]
    require(first[2]["digest"] == holdout[2]["digest"] and first[0]["launch_job_id"] == holdout[0]["launch_job_id"]
            and a[0] == b[0] and a[1] == b[1] and a[4] == b[4] and a[3].isdisjoint(b[3]), "holdout_mismatch")
    estimates = []
    for key, batch in a[2].items():
        observed = b[2][key]
        require(batch["cached_input_tokens"] == observed["cached_input_tokens"], "holdout_cache_conditions_changed")
        def rate(case):
            goodput = case.get("ttft_goodput")
            return goodput["requests_per_second"] if goodput else case["successful"] / case["elapsed_seconds"]
        prediction, actual = rate(batch), rate(observed)
        estimates.append({"input_length": key[0], "concurrency": key[1], "predicted_rps": prediction,
                          "observed_rps": actual, "error_rps": prediction - actual,
                          "absolute_error_pct": abs(prediction - actual) / actual * 100 if actual > 0 else None,
                          "attempted": observed["attempted"], "successful": observed["successful"]})
    return {"scope": "independent_same_workload_replay", "forecast_job_id": first[0]["job_id"],
            "holdout_job_id": holdout[0]["job_id"], "ttft_slo_ms": first[0]["ttft_slo_ms"], "cases": estimates}


def request_counts(raw):
    rows = [row for case in raw["cases"] for row in case["rows"]]
    ids = {r["client_request_id"] for r in rows}
    require(rows and len(ids) == len(rows) and all(re.fullmatch("[0-9a-f]{32}", i) for i in ids)
            and all(type(r.get("ok")) is bool for r in rows), "request_count_unverified")
    return ids, {"attempted": len(rows), "successful": sum(r["ok"] for r in rows),
                 "failed": sum(not r["ok"] for r in rows)}


def diagnostics(store, db, task_id):
    output = []
    owner = db.execute("SELECT coalesce(json_extract(plan,'$.target_task_id'),id) FROM tasks WHERE id=?", (task_id,)).fetchone()[0]
    for row in db.execute("SELECT * FROM operations WHERE task_id=? AND coalesce(json_extract(data,'$.consumer_task_id'),task_id)=? "
                          "AND (status IN ('failed','unknown') OR json_extract(data,'$.result.passed')=0) ORDER BY rowid DESC LIMIT 20",
                          (owner, task_id)):
        item = {"job_id": row["id"], "status": row["status"], "action": row["action"], "finding": "unverified"}
        try:
            original = read_result(store, task_id, row, EVIDENCE_LIMIT)
            log = ""
            if original.get("engine_log_sha256"):
                blob = read_artifact(store.path(task_id, f"jobs/{row['id']}/engine.log"), LOG_LIMIT)
                require(hashlib.sha256(blob).hexdigest() == original["engine_log_sha256"], "failure_log_changed")
                log = blob.decode("utf-8", errors="replace")
                item["engine_log_sha256"] = original["engine_log_sha256"]
            finding, check = diagnose_failure(original, log)
            item.update(finding=finding, next_check=check, evidence_sha256=json.loads(row["data"])["result"]["evidence_sha256"],
                        evidence=f"jobs/{row['id']}/result.json")
        except RECORD_ERRORS as error:
            item["reason"] = str(error) if isinstance(error, Incomparable) else "evidence_unverified"
        output.append(item)
    return output


def diagnose_failure(result, log):
    cgroup = result.get("startup_cgroup_v2") or {}
    if cgroup.get("sample_count", 0) >= 2:
        for key, counter, finding, check in (
            ("memory.events.local", "oom_kill", "capacity", "review_container_memory_limit"),
            ("pids.events.local", "max", "pid_limit", "review_container_pid_limit"),
        ):
            before, after = ((cgroup[k]["counters"].get(key) or {}).get(counter) for k in ("first", "latest"))
            if type(before) is int and type(after) is int and 0 <= before < after:
                return finding, check
    gates = result.get("gates", {})
    if gates.get("quality") is False:
        return "quality", "replay_failed_quality_prompt"
    if gates.get("performance") is False:
        return "performance", "compare_fixed_workload_timings"
    details = (str(result.get("error", "")) + "\n" + log).lower()
    for pattern, finding, check in (
        (r"out of memory|outofmemory|insufficient[^\n]{0,80}memory|oom.kill", "capacity", "measure_model_and_cache_capacity"),
        (r"(?:nccl|mccl|gloo|collective|communication)[^\n]{0,300}(?:timeout|timed out)|(?:timeout|timed out)[^\n]{0,100}collective", "communication_timeout", "verify_rank_membership_and_transport"),
        (r"compil(?:ation|er)[^\n]{0,100}fail|ninja[^\n]{0,100}fail|missing compiler|compiler[^\n]{0,70}not found", "compilation", "verify_pinned_build_toolchain"),
    ):
        if re.search(pattern, details):
            return finding, check
    if result.get("failure_layer") == "engine_build":
        return "build_failure", "inspect_original_build_log"
    return "unclassified", "inspect_original_operation"


def repair_evidence(service, task, owner, candidate):
    parent = next((c for c in owner["state"]["candidates"] if c["id"] == candidate.get("parent_id")), None)
    require(parent, "repair_baseline_missing")
    for key in ("model_asset", "image_asset", "model_manifest_digest", "image_digest", "runtime_digest", "runtime_packages_sha256"):
        require(parent.get(key) == candidate.get(key), "repair_environment_changed")
    require((parent.get("engine_source") or {}).get("profile_digest") == (candidate.get("engine_source") or {}).get("profile_digest"),
            "repair_build_recipe_changed")
    factors = [k for k in set(parent["serving"]) | set(candidate["serving"]) if parent["serving"].get(k) != candidate["serving"].get(k)]
    if parent["source_sha256"] != candidate["source_sha256"]:
        factors.append("adapter")
    old, new = ((c.get("engine_source") or {}).get("files", {}) for c in (parent, candidate))
    factors.extend("engine:" + key for key in set(old) | set(new) if old.get(key) != new.get(key))
    require(len(factors) == 1, "repair_requires_single_changed_factor")
    failure_ids, linked = {}, {}
    with service.store.db() as db:
        for event in service.store.events(task["id"]):
            data = event["data"]
            if event["kind"] == "job_settled" and data.get("candidate_id") == parent["id"] and data.get("action") in {"test", "launch", "adapter_check", "engine_build"}:
                op = db.execute("SELECT * FROM operations WHERE id=? AND task_id=?", (data["id"], owner["id"])).fetchone()
                require(op and json.loads(op["data"]).get("consumer_task_id") == task["id"]
                        and json.loads(op["data"]).get("candidate_id") == parent["id"], "repair_job_scope_changed")
                original = read_result(service.store, task["id"], op, EVIDENCE_LIMIT)
                if op["status"] in {"failed", "completed"} and original.get("passed") is False:
                    failure_ids[str(event["seq"])] = data["id"]
            elif event["kind"] == "hypothesis":
                for ref in data.get("evidence_ids", []):
                    if ref in failure_ids:
                        linked[ref] = failure_ids[ref]
            elif event["kind"] == "candidate" and data.get("id") == candidate["id"]:
                break
    require(linked, "repair_requires_prior_evidence_linked_hypothesis")
    return {"baseline": parent["id"], "accepted": candidate["id"], "factor": factors[0],
            "baseline_jobs": list(linked.values()), "evidence_events": list(linked)}


def device_reservations(db, task_id, expected=None):
    rows = db.execute("SELECT resource,acquired,released FROM gpu_reservations WHERE task_id=? ORDER BY resource,acquired",
                      (task_id,)).fetchall()
    intervals = {}
    active = set()
    starts = []
    seconds = 0.0
    valid = bool(rows)
    windows = []
    for resource, acquired, released in rows:
        if released is None:
            active.add(resource)
        history = intervals.setdefault(resource, [])
        if (type(acquired) not in (float, int) or not math.isfinite(acquired) or acquired <= 0
                or history and acquired < history[-1][1] or released is not None and
                (type(released) not in (float, int) or not math.isfinite(released) or released < acquired)):
            valid = False
            continue
        starts.append(acquired)
        history.append((acquired, math.inf if released is None else released))
        if released is not None:
            seconds += released - acquired
    locks = {r[0] for r in db.execute("SELECT resource FROM locks WHERE task_id=? AND resource GLOB '*:gpu:[0-9]*'", (task_id,))}
    first = db.execute("SELECT min(json_extract(data,'$.started_epoch')) FROM operations WHERE task_id=?", (task_id,)).fetchone()[0]
    if not active and first is not None and (type(first) not in (float, int) or not math.isfinite(first) or not starts or first + .001 < min(starts)):
        valid = False
    if expected is not None:
        if not expected or set(intervals) != expected or active and active != expected:
            valid = False
        elif len({len(history) for history in intervals.values()}) != 1:
            valid = False
        elif valid:
            for generation in zip(*intervals.values(), strict=True):
                start, end = max(start for start, _ in generation), min(end for _, end in generation)
                if start > end:
                    valid = False
                    break
                windows.append((start, end))
            if valid and windows and not active:
                invalid_call = db.execute("""
                    SELECT 1 FROM serving_requests WHERE task_id=? AND attempt_id IS NOT NULL AND status='succeeded'
                    AND (started IS NULL OR ended IS NULL OR ended<started OR NOT EXISTS (
                        SELECT 1 FROM json_each(?) WHERE json_extract(value,'$[0]')<=started+.001
                            AND json_extract(value,'$[1]')>=ended-.001
                    )) LIMIT 1
                    """, (task_id, json.dumps(windows))).fetchone()
                valid = not invalid_call
    status = "unmeasured" if not valid or active != locks or not math.isfinite(seconds) else "open" if active else "settled"
    usage = {"scope": "task_device_reservations", "status": status, "intervals": len(rows),
             "gpu_seconds": seconds if status == "settled" else None}
    return usage, windows if status != "unmeasured" else []


def online_allocation(db, task_id, seconds):
    online = dict(db.execute("""
        SELECT count(*) AS assigned,
               count(CASE WHEN status='succeeded' AND ended IS NOT NULL THEN 1 END) AS succeeded,
               count(CASE WHEN status IN ('cancelled','expired','failed') AND ended IS NOT NULL THEN 1 END) AS unsuccessful,
               count(CASE WHEN status='succeeded' AND ended IS NOT NULL THEN quality END) AS quality_checked,
               count(CASE WHEN status='succeeded' AND ended IS NOT NULL AND quality=1 THEN 1 END) AS quality_passed
        FROM serving_requests WHERE task_id=? AND attempt_id IS NOT NULL
        """, (task_id,)).fetchone())
    online["unresolved"] = online["assigned"] - online["succeeded"] - online["unsuccessful"]
    online["gpu_seconds_per_success"] = (seconds / online["succeeded"]
                                         if seconds is not None and not online["unresolved"] and online["succeeded"] else None)
    return online


def serving_gpu_resources(frozen):
    nodes = frozen.get("allocated_nodes", [{"server_id": frozen.get("machine_id"), "gpu_ids": frozen.get("gpu_ids", [])}])
    resources = []
    if isinstance(nodes, list):
        for node in nodes:
            if (not isinstance(node, dict) or not isinstance(node.get("server_id"), str) or not node["server_id"]
                    or not isinstance(node.get("gpu_ids"), list) or not node["gpu_ids"]
                    or any(type(gpu) is not int or gpu < 0 for gpu in node["gpu_ids"])):
                resources.clear()
                break
            resources.extend(f"{node['server_id']}:gpu:{gpu}" for gpu in node["gpu_ids"])
    if type(frozen.get("gpus")) is not int or not len(set(resources)) == len(resources) == frozen["gpus"]:
        return []
    return sorted(resources)


def serving_reservations(db, frozen):
    expected = set(serving_gpu_resources(frozen))
    result, windows = device_reservations(db, frozen["task_id"], expected)
    result["online_requests"] = online_allocation(db, frozen["task_id"], result["gpu_seconds"])
    return result, len(expected), windows


def serving_allocation(db, frozen):
    usage, _, _ = serving_reservations(db, frozen)
    return usage


def allocation(store, db, task_id, price=None):
    usage, _ = device_reservations(db, task_id)
    seconds = usage["gpu_seconds"]
    known = usage["status"] == "settled"
    totals = {"attempted": 0, "successful": 0, "failed": 0}
    seen = set()
    count_known = True
    if known:
        for job in db.execute("SELECT * FROM operations WHERE task_id=? AND action IN ('test','rollback') ORDER BY rowid", (task_id,)):
            data = json.loads(job["data"])
            if data.get("dispatch_state") == "not_started":
                continue
            try:
                ids, counts = request_counts(read_result(store, data["consumer_task_id"], job, EVIDENCE_LIMIT))
                require(not ids & seen, "reused_evidence")
                seen.update(ids)
                for key in totals:
                    totals[key] += counts[key]
            except RECORD_ERRORS:
                count_known = False
                break
    success = totals["successful"] if count_known and known else 0
    online = None
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='serving_requests'").fetchone():
        online = online_allocation(db, task_id, seconds)
    return {**usage, "gpu_hour_price": price,
            "measured_requests": totals if known and count_known else None, "online_requests": online,
            "gpu_seconds_per_success": seconds / success if success else None,
            "cost": seconds / 3600 * price if known and price is not None else None}


class OptimizationService:
    def __init__(self, infra):
        self.infra = infra
        self.store = infra.store

    def dispatch(self, action, args, *, session_id=None, owner=False):
        contracts = {"inspect": OptimizationInspect, "prepare": OptimizationPrepare, "advance": OptimizationAdvance}
        if action not in contracts:
            raise ValueError("Unknown optimization operation")
        req = contracts[action].model_validate(args)
        task = self.store.get(req.task_id)
        if not owner:
            bound = self.infra.task(session_id)
            require(bound["id"] == task["id"] and task["state"].get("session_id") == session_id, "task_session_mismatch")
            require(action == "inspect" or task["state"].get("execution_mode") != "manual", "manual_control")
        if action == "prepare":
            return self.prepare(task, req, owner)
        if action == "advance":
            with self.store.db() as db:
                before = self.review(db, task, req.experiment_id)
            try:
                if (owner and before.get("initiator") is None and before["status"] == "prepared"
                        and task["state"].get("execution_mode") == "agent" and task["state"].get("phase") == "optimization"):
                    task = self.recover_owner_experiment(task, before)
                return self.advance(task, req.experiment_id, before, owner)
            except ValueError:
                with self.store.db() as db:
                    after = self.review(db, task, req.experiment_id)
                if before["jobs"] != after["jobs"]:
                    return after
                raise
        with self.store.db() as db:
            db.execute("BEGIN")
            if req.profile_job_id or req.operator_build_task_id:
                from .service_profile import review_profile

                require(req.profile_job_id and not req.experiment_id, "select_one_profile_job")
                require(not req.operator_build_task_id or owner, "operator_review_requires_owner")
                try:
                    return review_profile(self.infra, db, task, req.profile_job_id, req.operator_build_task_id)
                except Incomparable:
                    raise
                except RECORD_ERRORS as error:
                    raise ValueError("profile_evidence_unverified") from error
            if req.experiment_id:
                return self.review(db, task, req.experiment_id)
            rows = db.execute("SELECT id FROM optimization_experiments WHERE task_id=? ORDER BY rowid DESC LIMIT 32", (task["id"],))
            return {"task_id": task["id"], "experiments": [self.review(db, task, r[0]) for r in rows],
                    "diagnostics": diagnostics(self.store, db, task["id"]), "allocation": allocation(self.store, db, task["id"])}

    def prepare(self, task, request, owner):
        config = request.model_dump()
        tid, factor, value = task["id"], request.factor, request.value
        operator = factor == "operator_build"
        require(not operator or owner, "operator_cross_task_review_requires_owner")
        require(type(value) is (str if operator else SETTING_TYPES[factor]), "setting_type_mismatch")
        with self.store.db() as db:
            previous = db.execute("SELECT id,config FROM optimization_experiments WHERE task_id=? AND request_id=?",
                                  (tid, request.request_id)).fetchone()
            if previous:
                saved = {"maximum_rollback_regression_pct": 0, **json.loads(previous["config"])}
                require(all(saved[k] == v for k, v in config.items()), "changed_request")
                return self.review(db, task, previous["id"])
        reopening = task["state"]["status"] == "completed"
        if reopening:
            require(owner and task["state"].get("deadline_epoch", 0) > time.time(), "delivered_service_needs_valid_owner_lease")
            _, _, accepted, _, engine = self.infra.verified_acceptance(task)
            try:
                require(accepted["job_id"] == request.baseline_job_id, "live_baseline_changed")
            finally:
                if hasattr(engine, "close"):
                    engine.close()
        else:
            self.infra.running(task)
        selected = None
        with self.store.db() as db:
            require(not self.store.online_member(db, tid), "use_an_independent_deployment_for_online_service")
            first = measured_run(self.infra, db, tid, request.baseline_job_id, operator=operator)
            summary, _, baseline = first
            if operator:
                from .operator_experiment import select_operator

                require(re.fullmatch("[a-f0-9]{32}", value), "operator_build_not_found")
                selected, validated, hotspot = select_operator(self.infra, db, task, first, value)
                config.update(operator_candidate_digest=selected["digest"], operator=validated, hotspot=hotspot)
            elif factor == "speculative_algorithm":
                from .deployment_comparison import approved_environment
                from .fleet_worker import ngram_supported

                recorded = db.execute("SELECT * FROM operations WHERE id=? AND task_id=?", (request.baseline_job_id, tid)).fetchone()
                observed = read_result(self.store, tid, recorded, EVIDENCE_LIMIT)["observed_at"]
                assets, _, _ = approved_environment(db, tid, task["plan"], observed)
                cap = baseline["serving"].get("max_running_requests")
                require(value == "NGRAM" and summary["effective_settings"].get(factor) == "disabled" and
                        type(cap) is int and cap == summary["effective_settings"].get("max_running_requests")
                        and isinstance(summary["effective_settings"].get("ngram_runtime"), dict)
                        and ngram_supported(assets["image"]), "ngram_site_unverified")
        serving = dict(baseline["serving"])
        if not operator:
            effective = summary["effective_settings"].get(factor)
            require(type(effective) is SETTING_TYPES[factor] and effective != value
                    and (factor not in serving or effective == serving[factor]), "baseline_setting_unverified_or_unchanged")
            serving = ServingConfig.model_validate({**serving, factor: value}, strict=True).model_dump()
        require(max(task["plan"]["workload"]["input_lengths"]) + task["plan"]["workload"]["max_new_tokens"] <= serving["context_length"],
                "workload_exceeds_context")
        self.infra.resources.check_task(task, "candidate", {"serving": serving})
        config.update(baseline_candidate=baseline["id"], baseline_digest=baseline["digest"],
                      baseline_launch=summary["launch_job_id"], baseline_sha256=summary["evidence_sha256"])
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT id,config FROM optimization_experiments WHERE task_id=? AND request_id=?",
                                  (tid, request.request_id)).fetchone()
            if existing:
                require({"maximum_rollback_regression_pct": 0, **json.loads(existing["config"])} == config, "changed_request")
                db.commit()
                return self.review(db, task, existing["id"])
            state = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (tid,)).fetchone()[0])
            require(state.get("service_candidate") == baseline["id"] and not state.get("active_job") and not self.store.online_member(db, tid)
                    and latest_change(db, tid) == summary["launch_job_id"], "service_changed")
            require(owner or state.get("execution_mode") != "manual", "manual_control")
            for row in db.execute("SELECT id FROM optimization_experiments WHERE task_id=? AND "
                                  "(json_extract(config,'$.baseline_launch')=? OR id=?)", (tid, summary["launch_job_id"], state.get("owner_optimization_id"))):
                require(self.review(db, task, row[0])["status"] in {"accepted", "restored"}, "existing_experiment_requires_settlement")
            if reopening:
                require(state == task["state"] and state["deadline_epoch"] > time.time(), "delivered_service_changed")
                reserved = {r[0] for r in db.execute("SELECT resource FROM locks WHERE task_id=?", (tid,))}
                require(all(f"{task['plan']['machine_id']}:gpu:{i}" in reserved for i in task["plan"]["gpu_ids"]), "delivered_service_lease_changed")
                prior = {k: v for k, v in state["outcome"].items() if k != "outcome_history"}
                state.update(status="running", phase="optimization", outcome_history=[*state.get("outcome_history", []), prior], outcome={})
            else:
                require(state["status"] == "running", "task_no_longer_running")
            experiment = uuid.uuid5(uuid.NAMESPACE_URL, "pilot:optimization:" + tid + ":" + request.request_id).hex
            if owner:
                state.update(execution_mode="manual", owner_optimization_id=experiment)
                db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(state), tid))
            db.execute("INSERT INTO optimization_experiments VALUES(?,?,?,?,?)",
                       (experiment, tid, request.request_id, json.dumps(config), json.dumps({"jobs": {}, "candidate_id": selected["id"] if selected else None,
                                                                                           "initiator": "owner" if owner else "agent"})))
        with self.store.db() as db:
            return self.review(db, task, experiment)

    def legacy_recovery_available(self, db, task, state, report):
        tid, plan = task["id"], task["plan"]
        if (report.get("initiator") is not None or report["status"] != "prepared" or report["jobs"] or not state.get("outcome_history")
                or state.get("phase") != "optimization" or state.get("execution_mode") != "agent" or state.get("owner_optimization_id")
                or state.get("active_job") or state.get("authority_stop_reason") or state.get("deadline_epoch", 0) <= time.time()
                or state["status"] != "running" and (state["status"] != "paused" or state.get("error") != IDLE_PAUSE_REASON)
                or state.get("service_candidate") != report["baseline_candidate"] or latest_change(db, tid) != report["baseline_launch"]
                or self.store.online_member(db, tid)):
            return False
        if db.execute("SELECT 1 FROM operations WHERE task_id=? AND status IN ('submitted','running','unknown')", (tid,)).fetchone():
            return False
        if db.execute("SELECT 1 FROM optimization_experiments WHERE task_id=? AND id!=? AND json_extract(config,'$.baseline_launch')=?",
                      (tid, report["experiment_id"], report["baseline_launch"])).fetchone():
            return False
        locks = {r[0] for r in db.execute("SELECT resource FROM locks WHERE task_id=?", (tid,))}
        return (all(f"{plan['machine_id']}:gpu:{i}" in locks for i in plan["gpu_ids"])
                and db.execute("SELECT 1 FROM resource_grants WHERE id=? AND task_id=? AND json_extract(data,'$.revoked')=0 "
                               "AND json_extract(data,'$.expires_at')>?", (plan.get("authorization_id"), tid, time.time())).fetchone() is not None)

    def recover_owner_experiment(self, task, report):
        tid, experiment = task["id"], report["experiment_id"]
        grant = self.infra.resources.check_task(task, "execute")
        require(grant and grant["id"] == task["plan"].get("authorization_id"), "delivered_service_needs_valid_owner_lease")
        with self.store.db() as db:
            db.execute("BEGIN IMMEDIATE")
            live = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (tid,)).fetchone()[0])
            if live.get("owner_optimization_id") == experiment and live.get("execution_mode") == "manual" and live["status"] == "running":
                return self.store.get(tid)
            require(live == task["state"] and self.legacy_recovery_available(db, task, live, report), "owner_optimization_recovery_unavailable")
            live.update(status="running", execution_mode="manual", error=None, owner_optimization_id=experiment)
            db.execute("UPDATE tasks SET state=? WHERE id=?", (json.dumps(live), tid))
            db.execute("UPDATE optimization_experiments SET state=json_set(state,'$.initiator','owner') WHERE id=? AND task_id=?", (experiment, tid))
            db.execute("INSERT INTO events(task_id,kind,data,created) VALUES(?,?,?,?)",
                       (tid, "owner_optimization_recovered", json.dumps({"experiment_id": report["experiment_id"]}), now()))
        return self.store.get(tid)

    def review(self, db, task, experiment):
        row = db.execute("SELECT config,state FROM optimization_experiments WHERE id=? AND task_id=?", (experiment, task["id"])).fetchone()
        require(row, "experiment_not_found")
        config, state = map(json.loads, row)
        report = {**config, **state, "experiment_id": experiment, "status": "prepared", "assessment": {},
                  "allocation": allocation(self.store, db, task["id"], config["gpu_hour_price"])}
        jobs = state["jobs"]
        try:
            operator = config["factor"] == "operator_build"
            baseline = measured_run(self.infra, db, task["id"], config["baseline_job_id"], config["baseline_candidate"], config["baseline_digest"], operator=operator)
            require(baseline[0]["evidence_sha256"] == config["baseline_sha256"], "baseline_changed")
            first_candidate = None
            observed_requests = set(baseline[1][3])
            for stage in ("launch", "test", "confirm", "rollback", "rollback_test"):
                if stage not in jobs:
                    continue
                job = db.execute("SELECT * FROM operations WHERE id=? AND task_id=?", (jobs[stage], task["id"])).fetchone()
                require(job, "job_not_found")
                data = json.loads(job["data"])
                candidate = config["baseline_candidate"] if stage.startswith("rollback") else state["candidate_id"]
                require(data.get("optimization_id") == experiment and data.get("optimization_stage") == stage
                        and data["candidate_id"] == candidate and job["action"] == ("launch" if stage in {"launch", "rollback"} else "test"), "job_scope_changed")
                if stage == "rollback" and "reason" in report:
                    report["rollback_reason"] = report.pop("reason")
                if job["status"] in ("submitted", "running"):
                    return {**report, "status": stage + "_pending"}
                if job["status"] != "completed":
                    if job["status"] == "unknown" or stage.startswith("rollback") or data.get("dispatch_state") == "not_started":
                        return {**report, "status": "review_required", "reason": job["status"] + "_" + stage}
                    if "rollback" not in jobs:
                        return {**report, "status": "rollback_required", "reason": stage + "_failed"}
                    report["reason"] = stage + "_failed"
                    continue
                if stage == "launch":
                    report["status"] = "test_required"
                elif stage == "rollback":
                    report["status"] = "rollback_test_required"
                else:
                    restoring = stage == "rollback_test"
                    try:
                        measured = measured_run(self.infra, db, task["id"], jobs[stage], candidate, operator=operator,
                                                build_id=config["value"] if operator and not restoring else None)
                        expected_launch = jobs["rollback" if restoring else "launch"]
                        require(measured[0]["launch_job_id"] == expected_launch, "service_changed")
                        require(observed_requests.isdisjoint(measured[1][3]), "reused_evidence")
                        observed_requests.update(measured[1][3])
                        report["assessment" if not restoring else "restoration"] = assessment = compare_experiment(
                            baseline, measured, config, restoring=restoring)
                        if restoring:
                            report["status"] = "restored" if assessment["accepted"] else "restoration_failed"
                            if not assessment["accepted"]:
                                report["reason"] = "rollback_objective_regression" if not assessment["objective_recovered"] else "rollback_ttft_slo_unmet"
                        elif stage == "confirm":
                            require(first_candidate is not None, "missing_initial_candidate_run")
                            require(report.get("initial_assessment", {}).get("accepted") is True, "initial_run_did_not_pass")
                            report["capacity_validation"] = validate_capacity(first_candidate, measured)
                            report["status"] = "accepted" if assessment["accepted"] else "rollback_required"
                        else:
                            first_candidate = measured
                            report["initial_assessment"] = assessment
                            report["status"] = "confirm_required" if assessment["accepted"] else "rollback_required"
                    except RECORD_ERRORS as error:
                        report.update(status="restoration_failed" if restoring else "rollback_required",
                                      reason=str(error) if isinstance(error, Incomparable) else "measurement_unverified")
                        try:
                            report["measured_requests"] = request_counts(read_result(self.store, task["id"], job, EVIDENCE_LIMIT))[1]
                        except RECORD_ERRORS:
                            pass
            if self.legacy_recovery_available(db, task, task["state"], report):
                try:
                    grant = self.infra.resources.check_task(task, "execute")
                except ValueError:
                    grant = None
                if grant and grant["id"] == task["plan"].get("authorization_id"):
                    report["owner_idle_recovery"] = True
            return report
        except RECORD_ERRORS as error:
            return {**report, "status": "review_required", "reason": str(error) if isinstance(error, Incomparable) else "evidence_unverified"}

    def advance(self, task, experiment, report, owner):
        tid = task["id"]
        stages = {"prepared": "launch", "test_required": "test", "confirm_required": "confirm", "rollback_required": "rollback",
                  "rollback_test_required": "rollback_test"}
        stage = stages.get(report["status"])
        if not stage:
            return report
        require(task["state"].get("owner_optimization_id") in (None, experiment), "different_owner_experiment")
        self.infra.running(task)
        base = next(c for c in task["state"]["candidates"] if c["id"] == report["baseline_candidate"])
        current = task["state"].get("service_candidate")
        jobs = report["jobs"]
        expected_change = (report["baseline_launch"] if stage == "launch" else
                           jobs["rollback"] if stage == "rollback_test" else jobs["launch"])
        with self.store.db() as db:
            require(latest_change(db, tid) == expected_change, "service_changed")
            require(not self.store.online_member(db, tid), "use_an_independent_deployment_for_online_service")
        if stage == "launch" and report["factor"] == "operator_build":
            require(current == base["id"], "service_changed")
            target = report["candidate_id"]
        elif stage == "launch":
            require(current == base["id"], "service_changed")
            require(hashlib.sha256((self.infra.workspace(task) / "adapter.py").read_text(encoding="utf-8").encode()).hexdigest()
                    == base["source_sha256"], "adapter_changed")
            candidate = self.infra.candidate(task, {"request_id": experiment, "parent_id": base["id"],
                "serving": {**base["serving"], report["factor"]: report["value"]}, "reason": "Single-factor inference experiment"})
            require(all(candidate.get(k) == v for k, v in base.items() if k not in
                        {"id", "created", "parent_id", "request_id", "reason", "digest", "serving"}), "candidate_mismatch")
            with self.store.db() as db:
                db.execute("UPDATE optimization_experiments SET state=json_set(state,'$.candidate_id',?) WHERE id=? AND task_id=?",
                           (candidate["id"], experiment, tid))
            target = candidate["id"]
        else:
            target = report["candidate_id"] if stage in {"test", "confirm"} else base["id"]
            allowed = {report["candidate_id"], None} if stage == "rollback" else {target}
            require(current in allowed, "service_changed")
        try:
            self.infra.submit(task, "launch" if stage in {"launch", "rollback"} else "test", target,
                              optimization=(experiment, stage, expected_change, current, owner))
        except ValueError:
            with self.store.db() as db:
                updated = self.review(db, task, experiment)
                if stage in updated["jobs"]:
                    return updated
            raise
        with self.store.db() as db:
            return self.review(db, task, experiment)
