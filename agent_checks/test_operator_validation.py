"""Built-in operator verdicts require bound checks and consistent measurements."""

import copy
import hashlib
import json

import pytest

from pilot_infra.build_validation import build_validation, trusted_template
from pilot_infra.build_worker import RUNNER, perform
from pilot_infra.software_templates import MUSA_BF16_RMS, RMS_NATIVE_SEED, material


def candidate(bf16_shape=None, template=None):
    files = {"kernel.py": "a" * 64}
    template = template or ("rmsnorm_bf16_cuda" if bf16_shape is not None else "rmsnorm_torch")
    spec = material(template, "/usr/bin/python3", bf16_shape)
    checks = {name: hashlib.sha256(value.encode()).hexdigest() for name, value in {
        "verify.py": spec["checks"]["verify.py"], "runner.py": RUNNER,
        "steps.json": json.dumps(spec["steps"], ensure_ascii=False),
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
    if bf16_shape is not None:
        rows = [(shape, "contiguous", 1e-6) for shape in dict.fromkeys(((1, 32), (17, 137), (256, 1024), tuple(bf16_shape)))]
        rows.extend([((17, 137), "noncontiguous", 1e-6), ((17, 137), "custom_eps", .125)])
        proof.pop("extra_cases")
        proof.update(protocol="pilot-rmsnorm-cuda-bf16-v1", reference_dtype="torch.float64", native_bf16=True,
                     compute_capability=[8, 0], device="Native BF16 fixture", benchmark_dtype="torch.bfloat16", benchmark_shape=list(bf16_shape),
                     cases=[{"shape": list(shape), "layout": layout, "eps": eps, "dtype": "torch.bfloat16",
                             "max_scaled_error": .003, "tolerance": 1/128} for shape, layout, eps in rows])
    if template in {"rmsnorm_musa", MUSA_BF16_RMS}:
        proof.update(protocol="pilot-rmsnorm-musa-v1", timing_method="musa_events_alternating_20")
        if template == MUSA_BF16_RMS:
            proof.update(protocol="pilot-rmsnorm-musa-bf16-v1", compute_capability=[3, 1], reference_device="cpu")
    if template == "swiglu_bf16_cuda":
        shapes = list(dict.fromkeys(((1, 16), (17, 272), (256, 1024), tuple(bf16_shape))))
        proof.update(protocol="pilot-swiglu-cuda-bf16-v1", sglang_version="0.5.17", native_operator="sgl_kernel::silu_and_mul",
                     native_output_index=0, cases=[{"shape": list(shape), "case": label, "dtype": "torch.bfloat16",
                     "output_shape": [shape[0], shape[1] // 2], "reference_error": .002, "max_scaled_error": .003, "tolerance": 1/128}
                     for shape, label in [*((s, "random") for s in shapes), ((1, 16), "signed_extremes")]])
    run = {"candidate_id": "c1", "source_manifest": files, "frozen_source_unchanged": True,
           "checks_manifest": checks, "checks_unchanged": True, "status": "completed", "passed": True,
           "steps": [{"stage": "operator_validation", "exit_code": 0}], "gpu_execution": True,
           "business_evidence": proof}
    return {"kind": "operator", "validation_template": template, "status": "prepared",
            **({"benchmark_shape": list(bf16_shape)} if bf16_shape is not None else {}),
            "validation_python": "/usr/bin/python3", "validation_timeout": 120, "gpu_execution": True,
            "pipeline_stages": ["operator_validation"], "checks_manifest": checks, "files": files,
            "candidates": [{"candidate_id": "c1", "files": files}], "results": [run]}


def test_native_candidate_and_verifier_are_packaged_and_compile():
    spec = material("rmsnorm_torch", "/usr/bin/python3")
    assert spec["kind"] == "operator" and spec["platform"] == "cuda"
    assert spec["files"]["kernel.py"] == RMS_NATIVE_SEED
    compile(spec["files"]["kernel.py"], "kernel.py", "exec")
    compile(spec["checks"]["verify.py"], "verify.py", "exec")


@pytest.mark.parametrize("field,value", [("protocol", "pilot-rmsnorm-cuda-bf16-v1"), ("sglang_version", "0.5.18"),
    ("native_output_index", True), ("native_operator", "aten::silu"), ("native_bf16", False), ("reference_dtype", "torch.float16"),
    ("output_shape", [17, 272]), ("reference_error", .1), ("max_scaled_error", float("nan")), ("case", "random")])
def test_fused_gate_requires_packed_reference_and_original_native_operator(field, value):
    task = candidate([64, 2048], "swiglu_bf16_cuda")
    proof = task["results"][0]["business_evidence"]
    assert build_validation(task)["operator_performance"] == "improved"
    if field in proof:
        proof[field] = value
    else:
        proof["cases"][-1][field] = value
    assert build_validation(task)["gpu_numerical"] == "not_validated"


def test_swiglu_comparison_binds_the_native_kernel_to_the_workbench_image():
    from pilot_infra.software_templates import swiglu_image

    image = {"engine": "sglang", "platform": "cuda", "environment": {"packages": {"sglang": "0.5.17"}}}
    assert swiglu_image(image)
    assert not swiglu_image({**image, "engine": "vllm"}) and not swiglu_image({**image, "platform": "musa"})
    env = image["environment"]
    env["runtime_packages_sha256"] = "e" * 64
    assert not swiglu_image(image)
    loaded = {"schema": 1, "package": {"source": "image", "sha256": "f" * 64}, "gelu_and_mul": True,
              "native_modules": [{"name": "sgl_kernel.common_ops", "source": "image", "sha256": "a" * 64}]}
    env["cli_diagnostics"] = {"sglang_model_class_import": {"loaded_kernel": loaded}}
    assert swiglu_image(image)
    loaded["native_modules"][0]["source"] = "pilot_packages"
    assert not swiglu_image(image)


@pytest.mark.parametrize("native,version,devices", [(False, "0.5.17", 1), (True, "0.5.18", 1), (True, "0.5.17", 0)])
def test_swiglu_verifier_rejects_an_unmatched_runtime_before_benchmarking(monkeypatch, native, version, devices):
    import sys
    from types import SimpleNamespace

    from pilot_infra import swiglu_bf16_check

    cuda = SimpleNamespace(get_device_capability=lambda: (8, 0), device_count=lambda: devices,
                           is_bf16_supported=lambda *, including_emulated: native and not including_emulated)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(version=SimpleNamespace(cuda="12.4", hip=None), cuda=cuda))
    monkeypatch.setattr(swiglu_bf16_check, "version", lambda _: version)
    with pytest.raises(RuntimeError):
        swiglu_bf16_check.verify(64, 2048)


@pytest.mark.parametrize("field,value", [
    ("native_bf16", False), ("compute_capability", [7, 5]), ("compute_capability", [8, True]),
    ("reference_dtype", "torch.float16"), ("protocol", "pilot-rmsnorm-cuda-v2"),
    ("cases", []), ("timing_method", "cpu_timer"), ("benchmark_shape", [2048, 4096]),
    ("benchmark_dtype", "torch.float16"),
])
def test_bf16_checks_source_native_capability_oracle_and_timing_shape(field, value):
    task = candidate([64, 2048])
    assert build_validation(task)["operator_performance"] == "improved"
    proof = task["results"][0]["business_evidence"]
    proof[field] = value
    assert build_validation(task)["operator_performance"] == "not_validated"


@pytest.mark.parametrize("field,value", [("max_scaled_error", .01), ("tolerance", .010), ("max_scaled_error", float("nan")),
                                         ("layout", "contiguous"), ("eps", 1e-6), ("dtype", "torch.float16")])
def test_bf16_rechecks_every_case_and_bound_shape(field, value):
    task = candidate([17, 137])
    task["results"][0]["business_evidence"]["cases"][-1][field] = value
    assert build_validation(task)["gpu_numerical"] == "not_validated"
    task = candidate([17, 137])
    assert build_validation(task)["gpu_numerical"] == "passed"
    task["benchmark_shape"] = [1, 32]
    assert not trusted_template(task, {"rmsnorm_bf16_cuda"})


@pytest.mark.parametrize("capability,native", [((7, 5), True), ((8, 0), False)])
def test_bf16_packaged_verifier_refuses_unsupported_hardware_before_generating_samples(monkeypatch, capability, native):
    import sys
    from types import SimpleNamespace

    spec = material("rmsnorm_bf16_cuda", "/usr/bin/python3", [64, 2048])
    assert spec["steps"][0]["argv"][-2:] == ["64", "2048"]
    namespace = {"__name__": "test_verifier"}
    exec(compile(spec["checks"]["verify.py"], "verify.py", "exec"), namespace)
    def supported(*, including_emulated):
        assert including_emulated is False
        return native
    cuda = SimpleNamespace(is_available=lambda: True, get_device_capability=lambda: capability, is_bf16_supported=supported)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(cuda=cuda, version=SimpleNamespace(cuda="test")))
    monkeypatch.setitem(sys.modules, "kernel", SimpleNamespace())
    with pytest.raises(RuntimeError, match="Native CUDA BF16"):
        namespace["verify"](64, 2048)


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


@pytest.mark.parametrize("field,value", [("native_bf16", False), ("compute_capability", [2, 1]), ("reference_device", "cuda"),
                                        ("protocol", "pilot-rmsnorm-cuda-bf16-v1"), ("timing_method", "cuda_events_alternating_20")])
def test_musa_bf16_requires_native_support_cpu_oracle_and_musa_timings(field, value):
    task = candidate([64, 2048], MUSA_BF16_RMS)
    assert build_validation(task)["operator_performance"] == "improved"
    task["results"][0]["business_evidence"][field] = value
    assert build_validation(task)["operator_performance"] == "not_validated"


def test_archived_cuda_bf16_verifier_is_only_valid_for_its_original_recipe():
    old = "e21c1a34207d697bfca46aadbe9d06792544f7ddf026fff97de111d10027b89a"
    for template in ("rmsnorm_bf16_cuda", MUSA_BF16_RMS):
        task = candidate([64, 2048], template)
        task["checks_manifest"]["verify.py"] = old
        assert trusted_template(task, {template}) is (template == "rmsnorm_bf16_cuda")
        task["checks_manifest"]["steps.json"] = "0" * 64
        assert not trusted_template(task, {template})


@pytest.mark.parametrize("device_count,native", [(0, True), (2, True), (1, False)])
def test_musa_bf16_verifier_rejects_unbound_or_emulated_devices(monkeypatch, device_count, native):
    import sys
    from types import SimpleNamespace

    from pilot_infra.rmsnorm_bf16_check import verify

    def supported(*, including_emulation):
        assert including_emulation is False
        return native
    musa = SimpleNamespace(is_available=lambda: True, device_count=lambda: device_count,
                           get_device_capability=lambda: (3, 1), is_bf16_supported=supported)
    monkeypatch.setitem(sys.modules, "torch_musa", musa)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(get_device_module=lambda key: musa if key == "musa" else None))
    with pytest.raises(RuntimeError, match="MUSA"):
        verify(64, 2048, "musa")


@pytest.mark.parametrize("changed", [None, "operation", "request", "missing", "failed", "steps", "stdout", "scope", "checks", "protocol"])
def test_archived_musa_bf16_stdout_binds_the_reviewed_operation_without_rewriting_it(tmp_path, changed):
    from pilot_infra.build_service import BuildService

    service = BuildService(tmp_path)
    task_id, operation = "e" * 32, "d" * 32
    image = "sha256:" + "a" * 64
    task = candidate([64, 2048], MUSA_BF16_RMS)
    task.update(id=task_id, execution_scope={"gpu_ids": [1], "platform": "musa", "image_digest": image})
    run = task["results"][0]
    run.update(operation_id=operation, benchmark_environment={"platform": "musa", "gpu_id": 1, "image_digest": image,
                                                               "device": "fixture-device", "driver": "fixture-driver"})
    proof = run.pop("business_evidence")
    if changed == "protocol":
        proof["protocol"] = "pilot-rmsnorm-cuda-bf16-v1"
    step = run["steps"][0]
    step["stdout"] = json.dumps(proof)
    if changed == "failed":
        step["exit_code"] = 1
    if changed == "steps":
        run["steps"].append(dict(step))
    if changed == "stdout":
        step["stdout"] = step["stdout"][:-10]
    if changed == "scope":
        task["execution_scope"]["gpu_ids"] = [3]
    if changed == "checks":
        run["checks_manifest"] = {**run["checks_manifest"], "verify.py": "f" * 64}
    payload = {"task_id": task_id, "candidate_id": "c2" if changed == "request" else "c1", "request_id": "readback-original"}
    raw = json.dumps(task)
    original = json.dumps({**run, "passed": False} if changed == "operation" else run)
    with service.store.db() as db:
        db.execute("INSERT INTO build_tasks VALUES(?,?,?,?)", (task_id, "fixture-build", None, raw))
        if changed != "missing":
            db.execute("INSERT INTO build_operations VALUES(?,?,?,?,?)", (operation, task_id, payload["request_id"], json.dumps(payload), original))
    result = service.task(task_id)
    assert (result["validation"]["gpu_numerical"] == "passed") == (changed is None)
    assert result["validation"]["inference_service"] == "not_validated"
    with service.store.db() as db:
        assert db.execute("SELECT data FROM build_tasks WHERE id=?", (task_id,)).fetchone()[0] == raw
        if changed != "missing":
            assert db.execute("SELECT result FROM build_operations WHERE id=?", (operation,)).fetchone()[0] == original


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
