"""Candidate-scoped evidence; build and restoration never attest service quality."""

import hashlib
import json
import math
import re
import statistics

from .operator_trace import GPU_CATEGORIES, MAX_EVENTS, MAX_GROUPS
from .software_templates import (
    GPU_PROFILE_TEMPLATES,
    MUSA_BF16_RMS,
    OPERATOR_TEMPLATES,
    SHAPED_OPERATORS,
    SWIGLU,
    operator_shape,
    valid_bf16_shape,
)


def trusted_template(task, allowed):
    """A custom check may run, but cannot claim a built-in template verdict."""
    template = task.get("validation_template")
    if template not in allowed or not isinstance(task.get("checks_manifest"), dict):
        return False
    from .build_worker import RUNNER
    from .software_templates import material

    python, timeout, gpu = task.get("validation_python"), task.get("validation_timeout"), task.get("gpu_execution")
    if not isinstance(python, str) or type(timeout) is not int or type(gpu) is not bool:
        return False
    shape = task.get("benchmark_shape")
    if template in SHAPED_OPERATORS and not operator_shape(template, shape):
        return False
    spec = material(template, python, shape)
    expected = {
        **spec["checks"],
        "runner.py": RUNNER,
        "steps.json": json.dumps(spec["steps"], ensure_ascii=False),
        "policy.json": json.dumps({"timeout": timeout, "gpu_execution": gpu}, ensure_ascii=False),
    }
    expected = {name: hashlib.sha256(value.encode("utf-8")).hexdigest() for name, value in expected.items()}
    prior_cuda_check = "e21c1a34207d697bfca46aadbe9d06792544f7ddf026fff97de111d10027b89a"
    if template == "rmsnorm_bf16_cuda" and task["checks_manifest"].get("verify.py") == prior_cuda_check:
        expected["verify.py"] = prior_cuda_check
    return (task["checks_manifest"] == expected
            and task.get("pipeline_stages") == [spec["steps"][0]["stage"]])


def gpu_profile_summary(evidence, platform):
    if (evidence.get("platform") != platform or type(evidence.get("iterations")) is not int or evidence.get("iterations") != 4
            or evidence.get("shape") != [256, 1024] or evidence.get("dtype") != "torch.float32"):
        return None
    value = evidence.get("summary")
    if not isinstance(value, dict):
        return None
    operator = value.get("protocol") == "pilot-gpu-operator-events-v1"
    if (not operator and (value.get("protocol") != "pilot-gpu-trace-summary-v1" or evidence.get("fallback_reason") is not None)
            or operator and evidence.get("fallback_reason") not in ("no_device_activity", "no_kernel_events")):
        return None
    count_key = "operator_calls" if operator else "kernel_events"
    total, groups, events, rows = (value.get(k) for k in ("event_duration_us", "distinct_groups", count_key, "top"))
    max_events = 128 if operator else MAX_EVENTS
    categories = {"operator"} if operator else GPU_CATEGORIES
    if (type(total) not in (int, float) or not 0 < total <= MAX_EVENTS * 1e15
            or type(groups) is not int or not 1 <= groups <= MAX_GROUPS
            or type(events) is not int or not 1 <= events <= max_events
            or not isinstance(rows, list) or len(rows) != min(6, groups)):
        return None
    previous, seen, durations = total, set(), []
    for row in rows:
        if not isinstance(row, dict):
            return None
        name, count, duration = (row.get(k) for k in ("name", "count", "total_us"))
        category = row.get("category")
        if (not isinstance(category, str) or category not in categories or not isinstance(name, str)
                or not name.strip() or len(name) > 512 or not name.isprintable() or (category, name) in seen
                or type(count) is not int or not 1 <= count <= max_events
                or type(duration) not in (int, float) or not 0 < duration <= previous):
            return None
        seen.add((category, name))
        durations.append(duration)
        previous = duration
    covered = math.fsum(durations)
    if covered > total and not math.isclose(covered, total):
        return None
    visible = sum(r["count"] for r in rows if operator or r["category"] == "kernel")
    if visible > events or (len(rows) == groups and (not math.isclose(covered, total) or events != visible)):
        return None
    return {"platform": platform, "iterations": 4, "shape": evidence['shape'], "dtype": evidence['dtype'],
            "method": "operator_events" if operator else "kernel_trace",
            count_key: events, "event_duration_us": total,
            "top": [{k: r[k] for k in ("name", "category", "count", "total_us")} for r in rows]}


def hotspot_experiment(task, candidate_id, run, profile):
    task_id, operation = task.get('id'), run.get('operation_id')
    if not (isinstance(task_id, str) and re.fullmatch(r'[a-f0-9]{32}', task_id)
            and isinstance(operation, str) and re.fullmatch(r'[a-f0-9]{32}', operation)
            and isinstance(candidate_id, str) and re.fullmatch(r'c[1-9][0-9]*', candidate_id)):
        return None
    first = profile['top'][0]
    experiment = {'task_id': task_id, 'candidate_id': candidate_id, 'operation_id': operation,
                  'event': first['name'], 'category': first['category'], 'action': 'profile_one_change'}
    # A reduction, a backward pass, and a fused residual operation each need a
    # different correctness contract. Match reviewed forward labels exactly.
    rms_events = {
        'operator': {'aten.rms_norm.default', 'aten::rms_norm', 'aten._fused_rms_norm.default', 'aten::_fused_rms_norm'},
        'kernel': {'rms_norm_forward_kernel', 'rmsnorm_forward_kernel', 'rms_norm_fwd_kernel'},
    }
    if first['category'] in {'gpu_memcpy', 'gpu_memset'}:
        experiment['action'] = 'profile_transfer'
    elif first['name'] in rms_events.get(first['category'], ()):
        experiment.update(action='test_rmsnorm', template='rmsnorm_musa' if profile['platform'] == 'musa' else 'rmsnorm_torch')
    return experiment


def legacy_rms_numerics(evidence, musa):
    cases = evidence.get("cases", [])
    return (
        evidence.get("protocol") == ("pilot-rmsnorm-musa-v1" if musa else "pilot-rmsnorm-cuda-v2")
        and evidence.get("correctness_passed") is True
        and evidence.get("extra_cases") == ["noncontiguous", "custom_eps"]
        and isinstance(cases, list)
        and len(cases) == 8
        and all(
            isinstance(c, dict)
            and isinstance(c.get("shape"), list)
            and len(c["shape"]) == 2
            and all(type(n) is int for n in c["shape"])
            and isinstance(c.get("dtype"), str)
            for c in cases
        )
        and {(tuple(c.get("shape", [])), c.get("dtype")) for c in cases if isinstance(c, dict)}
        == {
            (shape, dtype)
            for shape in [(1, 32), (17, 137), (256, 1024), (2048, 4096)]
            for dtype in ["torch.float16", "torch.float32"]
        }
        and all(
            isinstance(c, dict)
            and type(c.get("max_abs_error")) in {int, float}
            and math.isfinite(c["max_abs_error"])
            and isinstance(c.get("tolerance"), (int, float))
            and math.isfinite(c["tolerance"])
            and 0 <= c["max_abs_error"] <= c["tolerance"]
            and c["tolerance"] == (0.003 if c.get("dtype") == "torch.float16" else 0.00003)
            for c in cases
        )
    )


def bf16_numerics(evidence, shape, template):
    capability, cases = evidence.get("compute_capability"), evidence.get("cases")
    musa = template == MUSA_BF16_RMS
    platform = "musa" if musa else "cuda"
    protocol = "pilot-swiglu-cuda-bf16-v1" if template == SWIGLU else f"pilot-rmsnorm-{platform}-bf16-v1"
    if (evidence.get("protocol") != protocol or evidence.get("native_bf16") is not True
            or evidence.get("reference_dtype") != "torch.float64" or evidence.get("correctness_passed") is not True
            or not isinstance(evidence.get("device"), str) or not evidence["device"].strip()
            or not isinstance(capability, list) or len(capability) != 2 or any(type(n) is not int for n in capability)
            or not (0 < capability[0] <= 99 and 0 <= capability[1] <= 99) or not isinstance(cases, list)):
        return False
    minimum = [2, 2] if musa else [8, 0]
    if capability < minimum or (musa and evidence.get("reference_device") != "cpu"):
        return False
    if template == SWIGLU:
        if (evidence.get("sglang_version") != "0.5.17" or evidence.get("native_operator") != "sgl_kernel::silu_and_mul"
                or type(evidence.get("native_output_index")) is not int or evidence["native_output_index"] not in (0, 1)):
            return False
        expected = {(s, "random") for s in ((1, 16), (17, 272), (256, 1024), tuple(shape))} | {((1, 16), "signed_extremes")}
        for row in cases:
            if not isinstance(row, dict) or not operator_shape(template, row.get("shape")):
                return False
            rows, packed = row["shape"]
            key = (tuple(row["shape"]), row.get("case"))
            if (not isinstance(row.get("case"), str) or key not in expected or row.get("dtype") != "torch.bfloat16"
                    or not valid_bf16_shape(row.get("output_shape")) or row["output_shape"] != [rows, packed // 2]
                    or row.get("tolerance") != 1 / 128
                    or any(type(row.get(k)) not in (int, float) or not 0 <= row[k] <= 1 / 128 for k in ("max_scaled_error", "reference_error"))):
                return False
            expected.remove(key)
        return not expected
    expected = {(s, "contiguous", 1e-6) for s in ((1, 32), (17, 137), (256, 1024), tuple(shape))}
    expected.update({((17, 137), "noncontiguous", 1e-6), ((17, 137), "custom_eps", .125)})
    if len(cases) != len(expected):
        return False
    for case in cases:
        if (not isinstance(case, dict) or not valid_bf16_shape(case.get("shape")) or case.get("dtype") != "torch.bfloat16"
                or not isinstance(case.get("layout"), str) or type(case.get("eps")) is not float
                or type(case.get("max_scaled_error")) not in (int, float)
                or case.get("tolerance") != 1 / 128 or not 0 <= case["max_scaled_error"] <= 1 / 128):
            return False
        key = (tuple(case["shape"]), case["layout"], case["eps"])
        if key not in expected:
            return False
        expected.remove(key)
    return not expected


def run_validation(task, candidate, run):
    candidate_id = candidate["candidate_id"] if candidate else None
    state, reason = "not_run", "no_candidate_run"
    bound = None
    if task.get("active_operation") or task.get("status") == "unknown":
        state, reason = "unsettled", "original_operation_needs_review"
    elif run:
        bound = (
            bool(candidate and candidate.get("files"))
            and run.get("source_manifest") == candidate["files"]
            and run.get("frozen_source_unchanged") is True
            and (
                not task.get("checks_manifest")
                or run.get("checks_manifest") == task["checks_manifest"]
                and run.get("checks_unchanged") is True
            )
        )
        steps = run.get("steps", [])
        if not bound:
            state, reason = "unverified", "candidate_evidence_mismatch"
        elif run.get("status") == "failed" or run.get("passed") is False:
            state, reason = "failed", "registered_pipeline_failed"
        elif (
            run.get("status") == "completed"
            and run.get("passed") is True
            and task.get("pipeline_stages")
            and [s.get("stage") for s in steps] == task["pipeline_stages"]
            and all(s.get("exit_code") == 0 for s in steps)
        ):
            state, reason = "passed", "registered_pipeline_passed"
        else:
            state, reason = "unverified", "incomplete_pipeline_receipt"
    business, numerical, performance = "not_validated", "not_validated", "not_validated"
    profile = None
    evidence = run.get("business_evidence", {}) if run else {}
    evidence = evidence if isinstance(evidence, dict) else {}
    if (
        state == "passed"
        and task.get("kind") == "operator"
        and run.get("gpu_execution") is True
        and trusted_template(task, OPERATOR_TEMPLATES)
    ):
        musa = task.get("validation_template") in {"rmsnorm_musa", MUSA_BF16_RMS}
        bf16 = task.get("validation_template") in SHAPED_OPERATORS
        benchmark_shape = task["benchmark_shape"] if bf16 else [2048, 4096]
        correct = bf16_numerics(evidence, benchmark_shape, task["validation_template"]) if bf16 else legacy_rms_numerics(evidence, musa)
        if correct:
            numerical = "passed"
            speedup = evidence.get("speedup")
            times = [evidence.get("baseline_ms"), evidence.get("candidate_ms")]
            pairs = evidence.get("timings_ms")
            if (
                type(speedup) in {int, float}
                and math.isfinite(speedup)
                and speedup > 0
                and evidence.get("timing_method") == ("musa_events_alternating_20" if musa else "cuda_events_alternating_20")
                and evidence.get("benchmark_shape") == benchmark_shape
                and (not bf16 or operator_shape(task["validation_template"], evidence.get("benchmark_shape")))
                and evidence.get("benchmark_dtype") == ("torch.bfloat16" if bf16 else "torch.float16")
                and isinstance(pairs, list) and len(pairs) == 20
                and all(isinstance(pair, list) and len(pair) == 2 and all(
                    type(t) in {int, float} and math.isfinite(t) and t > 0 for t in pair
                ) for pair in pairs)
                and all(type(t) in {int, float} and math.isfinite(t) and t > 0 for t in times)
                and all(math.isclose(times[i], statistics.median(p[i] for p in pairs), rel_tol=1e-6)
                        for i in (0, 1))
                and math.isclose(speedup, times[0] / times[1], rel_tol=1e-6)
            ):
                lower_quartile = sorted(b / c for b, c in pairs)[4]
                performance = ("improved" if lower_quartile >= 1 else "inconclusive") if speedup >= 1.05 else "measured_no_improvement"
                business = "partial"
    elif state == "passed" and evidence.get("passed") is True:
        if (
            task.get("kind") == "script"
            and evidence.get("protocol") == "pilot-http-metrics-contract-v1"
            and trusted_template(task, {"http_metrics"})
        ):
            business = "passed_script_contract"
        elif (task.get("kind") == "profile" and evidence.get("protocol") == "pilot-cpu-profile-v1"
              and trusted_template(task, {"cpu_profile"})):
            business = "passed_cpu_profile"
        elif (task.get("kind") == "profile" and evidence.get("protocol") == "pilot-gpu-profile-v1"
              and run.get("gpu_execution") is True and trusted_template(task, GPU_PROFILE_TEMPLATES)):
            profile = gpu_profile_summary(evidence, GPU_PROFILE_TEMPLATES[task["validation_template"]])
            if profile:
                business = "passed_gpu_profile"
                experiment = hotspot_experiment(task, candidate_id, run, profile)
                if experiment:
                    profile['next_experiment'] = experiment
        elif (
            task.get("kind") == "pd"
            and evidence.get("protocol") == "pilot-pd-shared-storage-v1"
            and run.get("gpu_execution") is True
            and evidence.get("tokens_match") is True
            and evidence.get("external_cache_hit") is True
            and evidence.get("kv_files", 0) > 0
            and trusted_template(task, {"pd_vllm_shared"})
        ):
            business = "passed_same_node_pd_debug"
    return {
        "candidate_id": candidate_id,
        "operation_id": run.get("operation_id") if run else None,
        "pipeline": state,
        "reason": reason,
        "candidate_evidence_bound": bound,
        "expected_stages": task.get("pipeline_stages", []),
        "working_copy_matches_candidate": (
            task.get("files") == candidate["files"] if candidate and task.get("files") else None
        ),
        "business_goal": business,
        "inference_service": "not_validated",
        "gpu_numerical": numerical,
        "gpu_profile": profile,
        "operator_performance": performance,
        "restoration": (
            "passed"
            if task.get("status") == "restored" and task.get("restored") is True
            else "pending"
        ),
    }


def benchmark_environment(run, scope):
    environment = run.get('benchmark_environment')
    if not isinstance(environment, dict) or not isinstance(scope, dict):
        return None
    gpu = environment.get('gpu_id')
    if (type(gpu) is not int or scope.get('gpu_ids') != [gpu]
            or environment.get('image_digest') != scope.get('image_digest')
            or not re.fullmatch(r'sha256:[a-f0-9]{64}', str(environment.get('image_digest', '')))
            or environment.get('platform') not in ('musa', 'cuda') or environment['platform'] != scope.get('platform')
            or not all(isinstance(environment.get(k), str) and environment[k].strip() for k in ('device', 'driver'))):
        return None
    return environment


def build_validation(task):
    candidates = task.get('candidates', [])
    candidate = candidates[-1] if candidates else None
    runs = [r for r in task.get('results', []) if candidate and r.get('candidate_id') == candidate['candidate_id']]
    latest = runs[-1] if runs else None
    verdict = run_validation(task, candidate, latest)
    template = task.get("validation_template")
    if task.get('kind') != 'operator' or template not in OPERATOR_TEMPLATES:
        return verdict

    verdict['operator_retest'] = 'needs_measurement'
    if verdict['operator_performance'] == 'not_validated':
        return verdict
    if verdict['operator_performance'] != 'improved':
        verdict['operator_retest'] = 'no_reproducible_gain'
        return verdict
    scope = task.get('execution_scope')
    environment = benchmark_environment(latest, scope)
    platform = "musa" if template in {MUSA_BF16_RMS, "rmsnorm_musa"} else "cuda"
    if (environment is None or environment["platform"] != platform
            or not re.fullmatch(r'[a-f0-9]{32}', str(latest.get('operation_id', '')))):
        verdict['operator_retest'] = 'missing_environment'
        return verdict
    verdict['operator_retest'] = 'needs_retest'
    if len(runs) < 2:
        return verdict
    previous = runs[-2]
    operation = previous.get('operation_id')
    if not re.fullmatch(r'[a-f0-9]{32}', str(operation)) or operation == latest['operation_id']:
        return verdict
    if benchmark_environment(previous, scope) != environment:
        verdict['operator_retest'] = 'different_conditions'
    elif run_validation(task, candidate, previous)['operator_performance'] != 'improved':
        verdict['operator_retest'] = 'no_reproducible_gain'
    elif template in SHAPED_OPERATORS and any(latest["business_evidence"].get(k) != previous["business_evidence"].get(k)
                                             for k in ("compute_capability", "device", "native_output_index")):
        verdict['operator_retest'] = 'different_conditions'
    else:
        verdict.update(operator_retest='reproduced', business_goal='passed')
    return verdict


def replay_bf16_results(db, task):
    from .build_worker import business_evidence
    from .store import digest

    if (task.get("validation_template") != MUSA_BF16_RMS or all("business_evidence" in r for r in task.get("results", []))
            or not trusted_template(task, {MUSA_BF16_RMS})):
        return task
    if not task.get("id") or not task.get("execution_scope"):
        return task
    scope = task.get("execution_scope")
    candidates = {row["candidate_id"]: row for row in task["candidates"]}
    results = list(task["results"])
    for i, run in enumerate(results):
        if "business_evidence" in run:
            continue
        steps, operation = run.get("steps"), run.get("operation_id")
        if (not isinstance(steps, list) or len(steps) != 1 or not isinstance(steps[0], dict)
                or steps[0].get("stage") != "operator_validation" or type(steps[0].get("exit_code")) is not int
                or steps[0]["exit_code"] != 0 or not re.fullmatch(r"[0-9a-f]{32}", str(operation))
                or run.get("gpu_execution") is not True or not benchmark_environment(run, scope) or scope["platform"] != "musa"
                or run_validation(task, candidates.get(run.get("candidate_id")), run)["pipeline"] != "passed"):
            continue
        proof = business_evidence(steps[0])
        if not proof or proof["protocol"] != "pilot-rmsnorm-musa-bf16-v1":
            continue
        row = db.execute("SELECT request_id,payload,result FROM build_operations WHERE id=? AND task_id=?",
                         (operation, task["id"])).fetchone()
        if not row or not row[2]:
            continue
        expected = {"task_id": task["id"], "candidate_id": run["candidate_id"], "request_id": row[0]}
        try:
            if json.loads(row[1]) == expected and digest(json.loads(row[2])) == digest(run):
                results[i] = {**run, "business_evidence": proof}
        except (ValueError, TypeError, RecursionError):
            continue
    return {**task, "results": results}


def with_validation(task):
    return {**task, "validation": build_validation(task)}
