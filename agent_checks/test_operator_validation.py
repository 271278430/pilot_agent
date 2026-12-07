"""Built-in operator verdicts require bound checks and consistent measurements."""

import copy
import hashlib
import json

import pytest

from pilot_infra.build_validation import build_validation, trusted_template
from pilot_infra.build_worker import RUNNER, perform
from pilot_infra.software_templates import RMS_CHECK, RMS_NATIVE_SEED, material


def candidate():
    files = {"kernel.py": "a" * 64}
    checks = {name: hashlib.sha256(value.encode()).hexdigest() for name, value in {
        "verify.py": RMS_CHECK, "runner.py": RUNNER,
        "steps.json": json.dumps(material("rmsnorm_torch", "/usr/bin/python3")["steps"], ensure_ascii=False),
        "policy.json": json.dumps({"timeout": 120, "gpu_execution": True}, ensure_ascii=False),
    }.items()}
    cases = [{"shape": list(shape), "dtype": dtype, "max_abs_error": 0.0,
              "tolerance": 0.003 if dtype == "torch.float16" else 0.00003}
             for dtype in ("torch.float16", "torch.float32")
             for shape in ((1, 32), (17, 137), (256, 1024), (2048, 4096))]
    proof = {"protocol": "pilot-rmsnorm-cuda-v2", "correctness_passed": True, "cases": cases,
             "extra_cases": ["noncontiguous", "custom_eps"], "benchmark_shape": [2048, 4096],
             "benchmark_dtype": "torch.float16", "timing_method": "cuda_events_alternating_20",
             "timings_ms": [[2.0, 1.0] for _ in range(20)], "baseline_ms": 2.0,
             "candidate_ms": 1.0, "speedup": 2.0}
    run = {"candidate_id": "c1", "source_manifest": files, "frozen_source_unchanged": True,
           "checks_manifest": checks, "checks_unchanged": True, "status": "completed", "passed": True,
           "steps": [{"stage": "operator_validation", "exit_code": 0}], "gpu_execution": True,
           "business_evidence": proof}
    return {"kind": "operator", "validation_template": "rmsnorm_torch", "status": "prepared",
            "validation_python": "/usr/bin/python3", "validation_timeout": 120, "gpu_execution": True,
            "pipeline_stages": ["operator_validation"], "checks_manifest": checks, "files": files,
            "candidates": [{"candidate_id": "c1", "files": files}], "results": [run]}


def test_native_candidate_and_verifier_are_packaged_and_compile():
    spec = material("rmsnorm_torch", "/usr/bin/python3")
    assert spec["kind"] == "operator" and spec["platform"] == "cuda"
    assert spec["files"]["kernel.py"] == RMS_NATIVE_SEED
    compile(spec["files"]["kernel.py"], "kernel.py", "exec")
    compile(spec["checks"]["verify.py"], "verify.py", "exec")


def test_worker_materials_match_the_reviewed_template(tmp_path):
    task_id = "a" * 32
    root = tmp_path / ("pilot-workbench-" + task_id)
    root.mkdir()
    (root / "lease.json").write_text(json.dumps({"task_id": task_id, "root": str(root)}))
    spec = material("rmsnorm_torch", "/usr/bin/python3")
    prepared = perform("prepare", root, task_id, {
        "files": spec["files"], "checks": spec["checks"],
        "profile": {"image_digest": "sha256:" + "f" * 64, "steps": spec["steps"],
                    "timeout": 120, "gpu_ids": [0]},
    })
    task = candidate()
    task["checks_manifest"] = prepared["checks_manifest"]
    assert trusted_template(task, {"rmsnorm_torch"})


def test_musa_verdict_requires_the_musa_check_and_measurement_protocol():
    task = candidate()
    spec = material("rmsnorm_musa", "/usr/bin/python3")
    assert spec["platform"] == "musa"
    compile(spec["checks"]["verify.py"], "verify.py", "exec")
    task["validation_template"] = "rmsnorm_musa"
    task["checks_manifest"]["verify.py"] = hashlib.sha256(spec["checks"]["verify.py"].encode()).hexdigest()
    proof = task["results"][0]["business_evidence"]
    proof["protocol"] = "pilot-rmsnorm-musa-v1"
    proof["timing_method"] = "musa_events_alternating_20"
    assert build_validation(task)["operator_performance"] == "improved"
    proof["timing_method"] = "cuda_events_alternating_20"
    assert build_validation(task)["operator_performance"] == "not_validated"


@pytest.mark.parametrize("defect", ["custom_check", "wrong_check_hash", "custom_stage", "no_gpu", "old_protocol",
                                   "false_correctness", "missing_extra", "nan_error", "duplicate_shape"])
def test_no_numerical_verdict_for_unbound_or_incomplete_evidence(defect):
    task = candidate()
    run, proof = task["results"][0], task["results"][0]["business_evidence"]
    assert build_validation(task)["gpu_numerical"] == "passed"
    if defect == "custom_check":
        task["validation_template"] = None
    elif defect == "wrong_check_hash":
        task["checks_manifest"]["verify.py"] = "b" * 64
    elif defect == "custom_stage":
        task["pipeline_stages"] = ["other"]
        run["steps"][0]["stage"] = "other"
    elif defect == "no_gpu":
        run["gpu_execution"] = False
    elif defect == "old_protocol":
        proof["protocol"] = "pilot-rmsnorm-cuda-v1"
    elif defect == "false_correctness":
        proof["correctness_passed"] = False
    elif defect == "missing_extra":
        proof["extra_cases"].pop()
    elif defect == "nan_error":
        proof["cases"][0]["max_abs_error"] = float("nan")
    else:
        proof["cases"][1] = copy.deepcopy(proof["cases"][0])
    assert build_validation(task)["gpu_numerical"] == "not_validated"


@pytest.mark.parametrize("defect", ["invented_speedup", "negative", "nan", "missing_pair", "wrong_shape"])
def test_invalid_or_mismatched_samples_cannot_become_a_speedup(defect):
    task = candidate()
    proof = task["results"][0]["business_evidence"]
    if defect == "invented_speedup":
        proof["speedup"] = 200.0
    elif defect == "negative":
        proof["timings_ms"][0][1] = -1.0
    elif defect == "nan":
        proof["timings_ms"][0][0] = float("nan")
    elif defect == "missing_pair":
        proof["timings_ms"].pop()
    else:
        proof["benchmark_shape"] = [1, 32]
    verdict = build_validation(task)
    assert verdict["gpu_numerical"] == "passed"
    assert verdict["operator_performance"] == "not_validated"


def test_unstable_samples_do_not_claim_an_improvement():
    task = candidate()
    proof = task["results"][0]["business_evidence"]
    proof["timings_ms"][:6] = [[0.5, 1.0] for _ in range(6)]
    verdict = build_validation(task)
    assert verdict["operator_performance"] == "inconclusive"
    assert verdict["business_goal"] == "partial"


def test_independent_operator_repeat_requires_the_same_candidate_device_driver_and_passing_checks():
    task = candidate()
    first = task['results'][0]
    first['operation_id'] = 'a' * 32
    task['execution_scope'] = {'image_digest': 'sha256:' + 'b' * 64, 'platform': 'cuda', 'gpu_ids': [3]}
    assert build_validation(task)['operator_retest'] == 'missing_environment'
    first['benchmark_environment'] = {'image_digest': task['execution_scope']['image_digest'], 'platform': 'cuda',
                                      'gpu_id': 3, 'device': 'GPU-fixture', 'driver': 'fixture-driver'}
    assert build_validation(task)['operator_retest'] == 'needs_retest'
    assert build_validation(task)['business_goal'] == 'partial'
    repeat = copy.deepcopy(first)
    task['results'].append(repeat)
    assert build_validation(task)['operator_retest'] == 'needs_retest'
    repeat['operation_id'] = 'c' * 32
    assert build_validation(task)['operator_retest'] == 'reproduced'
    assert build_validation(task)['business_goal'] == 'passed'
    for key in ('device', 'driver'):
        real_value = repeat['benchmark_environment'][key]
        repeat['benchmark_environment'][key] = 'different'
        assert build_validation(task)['operator_retest'] == 'different_conditions'
        repeat['benchmark_environment'][key] = real_value
    first['source_manifest'] = {'kernel.py': 'd' * 64}
    assert build_validation(task)['operator_retest'] == 'no_reproducible_gain'
    first['source_manifest'] = dict(task['files'])
    first['business_evidence']['timings_ms'][:6] = [[0.5, 1.0]] * 6
    assert build_validation(task)['operator_retest'] == 'no_reproducible_gain'
    first['candidate_id'] = 'other'
    assert build_validation(task)['operator_retest'] == 'needs_retest'
    repeat['gpu_execution'] = False
    assert build_validation(task)['operator_retest'] == 'needs_measurement'
