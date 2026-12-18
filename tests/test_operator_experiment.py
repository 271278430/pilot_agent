import hashlib
import importlib.util
import json
import uuid
import zipfile
from copy import deepcopy
from email import message_from_bytes
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
from types import SimpleNamespace

import pytest
from packaging.version import Version

from agent_checks.test_operator_validation import candidate as operator_benchmark
from pilot_infra.build_service import BuildService
from pilot_infra.engine_source import artifact_path, file_manifest
from pilot_infra.inference_optimization import OptimizationService
from pilot_infra.operator_experiment import LOCAL_CHECKS
from pilot_infra.service_profile import collect_traces
from pilot_infra.software_templates import MUSA_BF16_RMS, SWIGLU, SWIGLU_MODULE, swiglu_module
from pilot_infra.store import digest
from tests.test_engine_source import approve, artifact, candidate, fixture
from tests.test_inference_metrics import record_tp_test
from tests.test_pilot_infra import create, plan, start

MODULE = "sglang/srt/layers/sampler.py"
DEV_VERSION = "0.0.0.dev1729+g123abc.d20260101"
ACTIVATION = "from sgl_kernel import silu_and_mul\n\nclass SiluAndMul:\n    def forward_cuda(self, x):\n        return silu_and_mul(x)\n"


def test_registered_module_wheel_round_trips_in_a_deep_owner_workspace(tmp_path):
    from pilot_infra.engine_source import artifact_path
    from pilot_infra.remote_operator import build_module

    base = tmp_path / ("deployment-" * 8) / ("candidate-" * 8)
    destination = base / "artifacts" / ("c" * 32)
    source = artifact_path(base / "engine-source" / SWIGLU_MODULE)
    source.parent.mkdir(parents=True)
    source.write_bytes(ACTIVATION.encode())
    artifact_path(destination).mkdir(parents=True)
    files = {SWIGLU_MODULE: hashlib.sha256(ACTIVATION.encode()).hexdigest()}
    candidate = {"digest": "1" * 64, "engine_source": {"files": files}}
    recipe = {"module": SWIGLU_MODULE, "version": "0.5.17", "image_digest": "sha256:" + "a" * 64}
    saved = build_module(candidate, "c" * 32, recipe, destination, lambda: False)["artifact"]
    wheel = base / saved["wheel"]
    assert len(str(wheel)) > 260 and hashlib.sha256(artifact_path(wheel).read_bytes()).hexdigest() == saved["wheel_sha256"]
    assert file_manifest(base / saved["runtime"]) == files and not saved["wheel"].startswith(("/", "\\"))


def fixture_service(root, bf16_shape=None, template=None):
    service, source, _ = fixture(root, create_task=False)
    module = SWIGLU_MODULE if template == SWIGLU else MODULE
    if bf16_shape is not None:
        assets = service.assets.read()
        assets["images"][0]["platform"] = "cuda"
        if template == SWIGLU:
            assets["images"][0]["environment"] = {"packages": {"sglang": "0.5.17"}}
            path = root / ".local/engine-source-profiles.json"
            registry = json.loads(path.read_bytes())
            registration = registry["profiles"][0]
            original = root / ".local/engine-source-inputs/fixture-engine"
            (original / module).write_bytes(ACTIVATION.encode())
            registration.update(version="0.5.17", source_digest=digest(file_manifest(original)))
            path.write_text(json.dumps(registry))
        service.assets.path.write_text(json.dumps(assets))
    seed = record_tp_test(service, [1, 2])
    seed_task = service.store.get(service.store.operation(seed)["task_id"])
    raw = json.loads(service.store.path(seed_task["id"], f"jobs/{seed}/result.json").read_bytes())
    workload = {**seed_task["plan"]["workload"], "operator_profile": True}
    task = start(service, create(service, plan=plan(engine_source_profile="fixture-engine", workload=workload, ttft_slo_ms=100)))
    source.prepare(task)
    first = candidate(service, task)
    def build(frozen):
        compiled = artifact(service, task, frozen)
        base = service.store.path(task["id"], "candidates/" + frozen["id"])
        target = base / "runtime" / module
        target.parent.mkdir(parents=True)
        target.write_bytes((base / "engine-source" / module).read_bytes())
        compiled["version"] = frozen["engine_source"]["profile"]["version"]
        compiled["runtime_files"] = file_manifest(base / "runtime")
        (base / "engine-artifact.json").write_text(json.dumps(compiled))
        approve(service, source, task, frozen)
    build(first)
    old = source.read(task, {"path": module})
    patch = {"swiglu_benchmark_shape": bf16_shape} if template == SWIGLU else {"old_text": "def sample():", "new_text": "def run(x, eps=1e-6):"}
    source.patch(task, {"path": module, "expected_sha256": old["sha256"], **patch})
    second = candidate(service, task, first["id"])
    build(second)
    build_id = uuid.uuid4().hex
    workbench = operator_benchmark(bf16_shape, template)
    workbench["files"]["kernel.py"] = second["engine_source"]["files"][module]
    if template == SWIGLU:
        assert workbench["files"]["kernel.py"] == hashlib.sha256(swiglu_module(ACTIVATION, bf16_shape).encode()).hexdigest()
    scope = {"image_digest": second["image_digest"], "platform": "cuda", "gpu_ids": [7], "server_id": task["plan"]["machine_id"]}
    workbench["execution_scope"] = scope
    run = workbench["results"][0]
    run.update(operation_id=uuid.uuid4().hex, benchmark_environment={"image_digest": scope["image_digest"], "platform": "cuda",
               "gpu_id": 7, "device": "GPU-test", "driver": "1.0"})
    workbench["results"].append({**deepcopy(run), "operation_id": uuid.uuid4().hex})
    BuildService(root)
    with service.store.db() as db:
        db.execute("INSERT INTO build_tasks VALUES(?,?,?,?)", (build_id, uuid.uuid4().hex, None, json.dumps(workbench)))
        for op in workbench["results"]:
            db.execute("INSERT INTO build_operations VALUES(?,?,?,?,?)",
                       (op["operation_id"], build_id, uuid.uuid4().hex, json.dumps({"candidate_id": "c1"}), json.dumps(op)))
    return service, task, (first, second), raw, build_id


def materialize(service, tid, candidate, op, launch, raw, epoch, ttft, defect=None, trace_inputs=None, swiglu=False):
    from pilot_infra import benchmark

    store = service.store
    task = store.get(tid)
    cid = candidate["id"]
    base = artifact_path(store.path(tid, f"candidates/{cid}"))
    wheel = json.loads((base / "engine-artifact.json").read_bytes())
    identity = {"config_digest": candidate["digest"], "started_at": launch, "container_id": launch, "passed": True,
                "image": candidate["image_digest"], "model_manifest": candidate["model_manifest_digest"], "runtime": "docker",
                "engine": "sglang", "checks": {**dict.fromkeys(LOCAL_CHECKS, True), "engine_artifact": True},
                "engine_loaded": {"candidate_digest": candidate["digest"], "wheel_sha256": wheel["wheel_sha256"],
                    "source_digest": wheel["source_digest"], "launch_nonce": launch, "gpu_ids": "7", "cuda_visible_devices": "GPU-test"}}
    output = {"identity": identity}
    if op != launch:
        output = {**deepcopy(raw), "candidate_digest": candidate["digest"], "candidate_id": cid, "job_id": op, "identity": identity,
                  "observed_at": epoch + 10, "protocol_digest": benchmark.identity(task["plan"]["workload"])}
        for case in output["cases"]:
            for row in [*case["warmup"], *case["rows"]]:
                row["ttft_ms"] = ttft
        for row in [*output["quality"], *(r for case in output["cases"] for r in [*case["warmup"], *case["rows"]])]:
            row["started_at"] += epoch
            row["finished_at"] += epoch
            row["client_request_id"] = uuid.uuid4().hex
            for event in row["events"]:
                (event["meta_info"] if "meta_info" in event else event)["id"] = uuid.uuid4().hex
        folder = base / "container-state" / ("profile-" + op)
        folder.mkdir(parents=True)
        shapes, types = trace_inputs or ([[2048, 4096]], ["Half"])
        module = SWIGLU_MODULE if swiglu else MODULE
        operator = "sgl_kernel::silu_and_mul" if swiglu else "aten::rms_norm"
        gpu_kernel = "silu_and_mul_cuda" if swiglu else "rms_norm_forward_kernel"
        cpu_args = {"External id": 123, "Input Dims": shapes, "Input type": types}
        if not swiglu and len(shapes) == 4:
            cpu_args["Concrete Inputs"] = ["", f"[{shapes[0][-1]}]", "", "1e-06"]
        if defect == "candidate_weight":
            cpu_args.update({"Input Dims": [shapes[0], [], [shapes[0][-1]], []], "Input type": [types[0], "ScalarList", types[0], "Scalar"]})
        events = [{"cat": "cpu_op", "ph": "X", "name": operator, "ts": 105, "dur": 2, "pid": 1, "tid": 2, "args": cpu_args},
                  {"cat": "kernel", "ph": "X", "ts": 107, "dur": 44, "name": gpu_kernel, "args": {"External id": 123}}]
        if defect == "unrelated_call":
            events[0]["tid"] = 3
        elif defect == "outside_run":
            events[0]["ts"] = 45
        elif defect == "ambiguous_cpu":
            events.append({**events[0], "name": "aten::different_call"})
        elif defect == "vendor_fused":
            events[0]["name"] = "sglang::musa_csrc_fused_add_rmsnorm"
        elif defect == "missing_epsilon":
            cpu_args.pop("Concrete Inputs", None)
        elif defect == "mixed_contract":
            weighted = {**cpu_args, "External id": 124, "Input Dims": [shapes[0], [], [shapes[0][-1]], []],
                        "Input type": [types[0], "ScalarList", types[0], "Scalar"]}
            events.extend([{**events[0], "args": weighted}, {**events[1], "args": {"External id": 124}}])
        if defect != "unseen_function":
            events.append({"cat": "python_function", "ph": "X", "dur": 20, "name": "/engine/" + module + "(1): run",
                           "ts": 100, "pid": 1, "tid": 2})
        if swiglu and candidate.get("parent_id"):
            events.extend([{"cat": "cuda_driver", "ph": "X", "name": "cuLaunchKernel", "ts": 105, "dur": 2, "pid": 1, "tid": 2,
                            "args": {"correlation": 19}}, {"cat": "kernel", "ph": "X", "ts": 12 if defect == "early_kernel" else 106,
                            "dur": 0 if defect == "zero_kernel" else 1, "name": "_pilot_swiglu",
                            "args": {"correlation": 20 if defect == "unlinked_kernel" else 19}}])
            if defect == "ambiguous_kernel":
                events.append({**events[-1], "name": "unrelated_kernel"})
        (folder / "rank.json").write_text(json.dumps({"traceEvents": events}))
        descriptor = {"task_id": tid, "job_id": op, "candidate_id": cid, "candidate_digest": candidate["digest"],
                      "container_id": launch, "started_at": launch, "directory": folder.name}
        (base / (folder.name + ".json")).write_text(json.dumps({**descriptor, "status": "stopped"}))
        sample = deepcopy(output["cases"][0]["rows"][0])
        if defect != "reused_request":
            sample["client_request_id"] = uuid.uuid4().hex
        for event in sample["events"]:
            event["meta_info"]["id"] = uuid.uuid4().hex
        workload = task["plan"]["workload"]
        length, tokens = workload["input_lengths"][0], workload["max_new_tokens"]
        payload = benchmark.payload({"sampling_params": {"max_new_tokens": tokens, "temperature": 0, "ignore_eos": True}}, length, workload, "service-profile")
        output["operator_profile"] = {**descriptor, "status": "captured", "sample": sample, "input_length": length, "scope": "service_window",
                                      "input_payload_sha256": digest(payload), "output_tokens": tokens,
                                      "traces": collect_traces(folder, candidate["engine_source"]["changed_files"])}
    target = store.path(tid, "jobs/" + op)
    target.mkdir(exist_ok=True, parents=True)
    (target / "probe.json").write_text(json.dumps({"gpu": {"exit_code": 0, "stdout": "7, GPU-test, Test device, 1.0, 100, 65, 10"}}))
    blob = json.dumps(output).encode()
    (target / "result.json").write_bytes(blob)
    saved = {"evidence_sha256": hashlib.sha256(blob).hexdigest()}
    store.operation(op, "completed", result=saved, started_epoch=epoch, ended_epoch=epoch + (1 if op == launch else 11))
    store.update(tid, active_job=None, service_candidate=cid, experiments=task["state"]["experiments"] + ([saved] if op != launch else []))


@pytest.mark.parametrize("name", ["aten::rms_norm", "aten::_fused_rms_norm"])
@pytest.mark.parametrize("weighted", [False, True])
def test_torch29_cpu_profiler_arguments_with_a_synthetic_device_link(name, weighted):
    from pilot_infra.service_profile import rmsnorm_calls

    dtype = "struct c10::BFloat16"
    args = {"External id": 2, "Input Dims": [[5, 16], [], [16] if weighted else [], []],
            "Input type": [dtype, "ScalarList", dtype if weighted else "", "Scalar"],
            "Concrete Inputs": ["", "[16]", "", "9.9999999999999995e-07"]}
    events = [{"cat": "cpu_op", "ph": "X", "name": name, "ts": 5, "dur": 2, "pid": 1, "tid": 2, "args": args},
              {"cat": "python_function", "ph": "X", "name": "/engine/" + MODULE + "(1): run", "ts": 4, "dur": 6, "pid": 1, "tid": 2},
              {"cat": "kernel", "ph": "X", "name": "synthetic_device", "ts": 8, "dur": 5, "args": {"External id": 2}}]
    hits, incomplete = rmsnorm_calls(events, "/engine/", [MODULE])
    if weighted:
        assert not hits and incomplete == {"synthetic_device": "unweighted_bf16_rmsnorm_arguments"}
    else:
        assert not incomplete and len(hits) == 1
        assert hits[0]["input_shapes"][0] == [5, 16] and hits[0]["run_modules"] == [MODULE]


@pytest.mark.parametrize("field,index,value", [
    ("Input type", 0, "Half"), ("Input type", 2, "BFloat16"), ("Input Dims", 2, [896]),
    ("Concrete Inputs", 1, "[5, 896]"), ("Concrete Inputs", 1, "[2048]"),
    ("Concrete Inputs", 2, "unknown"), ("Concrete Inputs", 3, "0.125"), ("Concrete Inputs", 3, ""),
])
def test_bf16_rmsnorm_rejects_other_service_semantics(field, index, value):
    from pilot_infra.service_profile import unweighted_bf16_input

    args = {"Input Dims": [[5, 896], [], [], []], "Input type": ["c10::BFloat16", "ScalarList", "", "Scalar"],
            "Concrete Inputs": ["", "[896]", "", "1e-06"]}
    assert unweighted_bf16_input(args) == [5, 896]
    args[field][index] = value
    assert unweighted_bf16_input(args) is None


@pytest.mark.parametrize("name", ["musa_csrc_rmsnorm", "musa_csrc_fused_add_rmsnorm"])
def test_musa_weighted_and_mutating_custom_ops_require_an_independent_service_recipe(name):
    from pilot_infra.service_profile import rmsnorm_calls

    args = {"External id": 2, "Input Dims": [[5, 896], [896], [5, 896], [], []],
            "Input type": ["c10::BFloat16"] * 3 + ["Scalar", "Scalar"]}
    events = [{"cat": "cpu_op", "ph": "X", "name": "sglang::" + name, "ts": 1, "dur": 5, "pid": 2, "tid": 3, "args": args},
              {"cat": "kernel", "ph": "X", "name": "device_kernel", "ts": 4, "dur": 2, "args": {"External id": 2}}]
    assert rmsnorm_calls(events, "/engine/", []) == ([], {"device_kernel": "musa_weighted_rmsnorm"})


@pytest.mark.parametrize("bf16_shape,defect", [
    (None, None), (None, "unseen_function"), (None, "reused_request"),
    pytest.param([64, 2048], None, marks=pytest.mark.pilot_scenario("online_optimization")),
    ([64, 2048], "regression"), ([64, 2048], "secondary_argument"), ([64, 2048], "wrong_dtype"),
    ([64, 2048], "wrong_width"), ([64, 2048], "weighted_baseline"), ([64, 2048], "missing_epsilon"),
    ([64, 2048], "vendor_fused"), ([64, 2048], "mixed_contract"), ([64, 2048], "candidate_weight"), ([64, 2048], "outside_run"),
    ([64, 2048], "unrelated_call"), ([64, 2048], "ambiguous_cpu"), ([64, 2048], "confirm_unrelated_call")])
def test_service_hotspot_workbench_artifact_and_rollback(tmp_path, bf16_shape, defect):
    service, task, candidates, seed, build = fixture_service(tmp_path, bf16_shape)
    first, changed = candidates
    tid = task["id"]
    inputs = ([bf16_shape, [], [], []], ["c10::BFloat16", "ScalarList", "", "Scalar"]) if bf16_shape else ([[2048, 4096]], ["Half"])
    if defect == "secondary_argument":
        inputs = ([[1, 32], bf16_shape], ["Half", "BFloat16"])
    if defect == "wrong_dtype":
        inputs = ([bf16_shape], ["Half"])
    if defect == "wrong_width":
        inputs = ([[64, 1024], [], [], []], ["BFloat16", "ScalarList", "", "Scalar"])
    if defect == "weighted_baseline":
        inputs = ([bf16_shape, [], [bf16_shape[-1]], []], ["BFloat16", "ScalarList", "BFloat16", "Scalar"])
    def run(candidate, op, launch, epoch, ttft, fault=None):
        materialize(service, tid, candidate, op, launch, seed, epoch, ttft, fault, inputs)
    launch = service.submit(task, "launch", first["id"])["job_id"]
    run(first, launch, launch, 10, 50)
    baseline = service.submit(task, "test", first["id"])["job_id"]
    run(first, baseline, launch, 20, 50, defect if defect in {"missing_epsilon", "vendor_fused", "mixed_contract"} else None)
    domain = OptimizationService(service)
    request = {"task_id": tid, "baseline_job_id": baseline, "request_id": "operator-test",
               "factor": "operator_build", "value": build, "objective": "ttft_p95_ms", "minimum_gain_pct": 10.0}
    if defect in ("secondary_argument", "wrong_dtype", "wrong_width", "weighted_baseline", "missing_epsilon", "vendor_fused", "mixed_contract"):
        review = domain.dispatch("inspect", {"task_id": tid, "profile_job_id": baseline}, owner=True)
        if defect == "wrong_width":
            assert review.get("suggested_operator_recipes") == [{"template": "rmsnorm_bf16_cuda", "benchmark_shape": [64, 1024]}]
        else:
            assert "suggested_operator_recipes" not in review
        if defect in ("weighted_baseline", "missing_epsilon", "mixed_contract"):
            assert "operator_recipe_requirement" in review
        with pytest.raises(ValueError, match="matching_service_hotspot_shape_missing"):
            domain.dispatch("prepare", request, owner=True)
        return
    report = domain.dispatch("prepare", request, owner=True)
    assert report["hotspot"]["input_shapes"] == inputs[0]
    if bf16_shape:
        reviewed = domain.dispatch("inspect", {"task_id": tid, "profile_job_id": baseline}, owner=True)
        assert reviewed["suggested_operator_recipes"] == [{"template": "rmsnorm_bf16_cuda", "benchmark_shape": bf16_shape}]
    ref = {"task_id": tid, "experiment_id": report["experiment_id"]}
    def stage(name):
        return domain.dispatch("advance", ref, owner=True)["jobs"][name]
    launch = stage("launch")
    run(changed, launch, launch, 40, 20)
    measured = stage("test")
    run(changed, measured, launch, 50, 70 if defect == "regression" else 20, defect)
    if defect is None:
        confirm = stage("confirm")
        run(changed, confirm, launch, 70, 20)
        report = domain.dispatch("advance", ref, owner=True)
        assert report["status"] == "accepted" and report["assessment"]["cases"][0]["gain_pct"] == 60
        assert report["assessment"]["operator_execution"]["module"] == MODULE
        assert report["assessment"]["operator_execution"]["benchmark_dtype"] == ("torch.bfloat16" if bf16_shape else "torch.float16")
        if bf16_shape:
            assert report["assessment"]["operator_execution"]["bf16_accuracy"] == {"reference_dtype": "torch.float64",
                "compute_capability": [8, 0], "max_scaled_error": .003, "tolerance": 1 / 128}
        assert domain.dispatch("inspect", ref, owner=True)["assessment"] == report["assessment"]
    else:
        if defect == "confirm_unrelated_call":
            assert domain.dispatch("inspect", ref, owner=True)["status"] == "confirm_required"
            run(changed, stage("confirm"), launch, 65, 20, "unrelated_call")
        report = domain.dispatch("inspect", ref, owner=True)
        if defect == "regression":
            assert report["status"] == "rollback_required" and not report["initial_assessment"]["accepted"]
        else:
            expected = {"unseen_function": "operator_function_execution_unverified", "reused_request": "profile_request_reused"}
            assert report["reason"] == expected.get(defect, "operator_device_call_unverified")
        restored = stage("rollback")
        run(first, restored, restored, 70, 50)
        check = stage("rollback_test")
        run(first, check, restored, 80, 50)
        assert domain.dispatch("advance", ref, owner=True)["status"] == "restored"


@pytest.mark.parametrize("defect", [None, "wrong_abi", pytest.param("unlinked_kernel", marks=pytest.mark.pilot_scenario(
    "online_optimization", workflow="operator_fallback")), "early_kernel", "zero_kernel", "ambiguous_kernel", "regression"])
@pytest.mark.pilot_scenario("online_optimization")
def test_swiglu_service_opt_in_from_profile_to_confirmed_candidate_or_original(tmp_path, defect):
    shape = [64, 2048]
    service, task, (original, changed), raw, build = fixture_service(tmp_path, shape, SWIGLU)
    tid = task["id"]
    dims = [[64, 1024], shape] if defect != "wrong_abi" else [shape, [64, 1024]]
    inputs = (dims, ["c10::BFloat16", "c10::BFloat16"])
    domain = OptimizationService(service)

    def serve(candidate, operation, launch, epoch, latency, fault=None):
        materialize(service, tid, candidate, operation, launch, raw, epoch, latency, fault, inputs, swiglu=True)

    start_job = service.submit(task, "launch", original["id"])["job_id"]
    serve(original, start_job, start_job, 10, 50)
    base = service.submit(task, "test", original["id"])["job_id"]
    serve(original, base, start_job, 20, 50)
    review = domain.dispatch("inspect", {"task_id": tid, "profile_job_id": base}, owner=True)
    assert review["suggested_operator_recipes"] == [{"template": SWIGLU, "benchmark_shape": shape}]
    request = {"task_id": tid, "baseline_job_id": base, "request_id": "swiglu-service", "factor": "operator_build",
               "value": build, "objective": "ttft_p95_ms", "minimum_gain_pct": 10.0}
    if defect == "wrong_abi":
        with pytest.raises(ValueError, match="matching_service_hotspot_shape_missing"):
            domain.dispatch("prepare", request, owner=True)
        return
    prepared = domain.dispatch("prepare", request, owner=True)
    ref = {"task_id": tid, "experiment_id": prepared["experiment_id"]}

    def advance(name):
        return domain.dispatch("advance", ref, owner=True)["jobs"][name]

    launch = advance("launch")
    serve(changed, launch, launch, 40, 20)
    serve(changed, advance("test"), launch, 50, 80 if defect == "regression" else 20, defect)
    if defect is None:
        serve(changed, advance("confirm"), launch, 70, 20)
        report = domain.dispatch("advance", ref, owner=True)
        assert report["status"] == "accepted" and report["assessment"]["cases"][0]["gain_pct"] == 60
        op = report["assessment"]["operator_execution"]
        assert (op["template"], op["module"], op["device_kernel"], op["native_operator"]) == (
            SWIGLU, SWIGLU_MODULE, "_pilot_swiglu", "sgl_kernel::silu_and_mul")
        return
    report = domain.dispatch("inspect", ref, owner=True)
    assert report["status"] == "rollback_required"
    if defect in {"unlinked_kernel", "early_kernel", "zero_kernel", "ambiguous_kernel"}:
        assert report["reason"] == "operator_device_call_unverified"
    restored = advance("rollback")
    serve(original, restored, restored, 70, 50)
    serve(original, advance("rollback_test"), restored, 80, 50)
    assert domain.dispatch("advance", ref, owner=True)["status"] == "restored"


def profiler_log_window(job, *, root="/pilot-profile/"):
    stamp = "[2026-01-01 12:03:04]"
    return "\n".join([f"{stamp} Profiling starts. Traces will be saved to: {root}{job} (with profile id: 12.34)",
                      "Aborting MUPTI: MT-Perf not able to establish km connection!",
                      "Aborting MUPTI: MT-Perf not able to establish hw connection!",
                      f"{stamp} Stop profiling...", f"{stamp} Profiling done. Traces are saved to: {root}{job}", ""])


def test_mt_perf_messages_belong_to_a_single_completed_job_window(tmp_path):
    from pilot_infra.service_profile import profiler_connection_errors

    job, other = "a" * 32, "b" * 32
    path = tmp_path / "engine.log"
    original, adjacent = profiler_log_window(job), profiler_log_window(other)
    for text in (adjacent, original + original, original.replace("Stop profiling...", "Stopped"),
                 original.replace("are saved to: /pilot-profile/" + job, "are saved to: /pilot-profile/" + other),
                 original.replace("Aborting MUPTI:", "text Aborting MUPTI:"),
                 original.replace("Aborting MUPTI:", adjacent + "Aborting MUPTI:", 1)):
        path.write_bytes(text.encode())
        assert profiler_connection_errors(path, job, "remote-docker") is None
    path.write_bytes((adjacent + original + adjacent).replace("\n", "\r\n").encode())
    result = profiler_connection_errors(path, job, "remote-docker")
    assert result == {"code": "musa_mt_perf_connection_failed", "km_errors": 1, "hw_errors": 1,
                      "log_sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    assert profiler_connection_errors(path, job, "docker") is None
    path.write_bytes(profiler_log_window(job, root="/state/profile-").encode())
    assert profiler_connection_errors(path, job, "docker")["hw_errors"] == 1
    path.unlink()
    assert profiler_connection_errors(path, job, "docker") is None


@pytest.mark.parametrize(("large", "compute", "historical"), [(False, True, False), (True, True, False), (True, False, False), (False, False, True)])
def test_registered_sglang_profile_rechecks_approval_launch_and_private_chunks(tmp_path, monkeypatch, large, compute, historical):
    import base64
    import gzip

    from pilot_infra import service_profile, stream_trace, worker
    from pilot_infra.engine_source import artifact_path
    from tests.test_deployment_advice import (
        activate_review_template,
        calibration_fleet,
        run_calibrated_trial_fixture,
    )

    sample_path = tmp_path / "runs/pilot-infra" / ("a" * 32) / "candidates/c1/container-state" / ("profile-" + "b" * 32) / "rank-00.json.gz"
    if len(str(sample_path)) <= 260:
        tmp_path = tmp_path / ("p" * (261 - len(str(sample_path))))
        tmp_path.mkdir()
    domain, _, _, _, _, resources = calibration_fleet(tmp_path, monkeypatch, [0], free_mib=29500)
    with domain.registry.db() as db:
        asset = json.loads(db.execute("SELECT data FROM fleet_assets WHERE id='model-0'").fetchone()[0])
        config = asset["prepared"]["manifest"]["config"]
        config.update(config.pop("text_config"), layer_types=["full_attention"] * 40)
        db.execute("UPDATE fleet_assets SET data=? WHERE id='model-0'", (json.dumps(asset),))
    query = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": 1}
    advice = domain.readiness(query, owner=True)["deployment_advice"]
    assert advice["preferred"], advice["blocking_checks"]
    template = advice["preferred"]["proposal_template"]
    template["plan"]["workload"]["operator_profile"] = True
    with pytest.raises(ValueError, match="SGLang"):
        resources.propose({**template, "request_id": "missing-collector"}, "missing-collector", owner=True)
    with domain.registry.db() as db:
        executor = json.loads(db.execute("SELECT data FROM fleet_executors WHERE server_id='node-0'").fetchone()[0])
        executor["probe"]["sglang_service_profile"] = 1
        db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(executor),))
    assert next(m for m in domain.infra.assets.read()["machines"] if m["id"] == "node-0")["service_profile_supported"] is True
    task = activate_review_template(domain, "profile-approval", template)
    events = [{"cat": "kernel" if compute else "gpu_memcpy", "ph": "X", "name": "norm" if compute else "copy", "dur": 5}]
    document = {"private_source": "/internal/weights", "traceEvents": events}
    if large:
        monkeypatch.setattr(service_profile, "MAX_TRACE_BYTES", 1024)
        document["padding"] = "x" * 4096
    contents = gzip.compress(json.dumps(document).encode())
    files = [{"file": "rank-00.json.gz", "bytes": len(contents), "sha256": hashlib.sha256(contents).hexdigest()}]
    calls = []
    def node(payload):
        op, scope = payload["op"], payload["scope"]
        assert scope["grant_id"] == task["plan"]["authorization_id"] and scope["task_id"] == task["id"]
        calls.append((op, scope))
        value = files if op == "manifest" else base64.b64encode(contents).decode() if op == "read" else True
        return {"op": op, "scope": scope, "value": value}
    def incomplete(active):
        infra = domain.infra
        cid = infra.candidate(active, {"request_id": "compute-gate", "serving": active["plan"]["serving"], "reason": "Verify the service kernel evidence"})["id"]
        worker.run(infra.root, infra.submit(active, "launch", cid)["job_id"])
        job = infra.submit(infra.store.get(active["id"]), "test", cid)["job_id"]
        with monkeypatch.context() as patch:
            from pilot_infra.remote_engine import RemoteEngine

            patch.setattr(RemoteEngine, "logs", lambda self: profiler_log_window(job))
            if historical:
                original = service_profile.profile_service
                def historical_profile(*args):
                    profile = original(*args)
                    profile.pop("compute_coverage")
                    for trace in profile["traces"]:
                        trace.pop("activity")
                    return profile
                patch.setattr(service_profile, "profile_service", historical_profile)
                patch.setattr(service_profile, "profile_gate", lambda *args: True)
            result = worker.run(infra.root, job)
        assert result["passed"] is historical and result["gates"]["operator_profile"] is historical
        saved = infra.store.path(active["id"], f"jobs/{job}/result.json").read_bytes()
        with pytest.raises(ValueError, match="compute_kernels_missing|has not passed"):
            infra.finish(active)
        assert infra.store.path(active["id"], f"jobs/{job}/result.json").read_bytes() == saved
        view = infra.view(infra.store.get(active["id"]), verify_service=False)
        assert view["current_acceptance"]["operator_gate_qualified"] is False
        assert view["recorded_profile_coverage"]["status"] == "compute_kernels_missing"
        assert ("profiler_diagnostic" in view["recorded_profile_coverage"]) is not historical
        assert infra.current_acceptance(infra.store.get(active["id"]), infra.owner(infra.store.get(active["id"])))["current"] is False
        if historical:
            prior = {"passed": True, "results": infra.store.get(active["id"])["state"]["experiments"]}
            infra.store.update(active["id"], outcome=prior)
            exported = infra.dispatch("report", "profile-approval", "owner", {})
            assert exported["passed"] is True and exported["service_profile_review"]["recorded_operator_gate"] is True
            assert exported["service_profile_review"]["operator_gate_qualified"] is False
            assert infra.store.get(active["id"])["state"]["outcome"] == prior
        return job
    job = run_calibrated_trial_fixture(domain, task, monkeypatch, node, operator_scenario=None if compute else incomplete)
    assert [op for op, _ in calls] == ["prepare", "manifest", "read", "manifest", "cleanup"]
    assert all(scope == calls[0][1] and scope["job_id"] == job for _, scope in calls)
    inspection = {"task_id": task["id"], "profile_job_id": job}
    def inspect():
        return domain.infra.dispatch("optimization-inspect", "", "owner", inspection)
    report = inspect()
    with monkeypatch.context() as patch:
        patch.setattr(domain.infra.assets, "read", lambda: {})
        assert inspect() == report
    assert report["status"] == "verified_service_profile" and report["traces"][0]["summary"]["top"][0]["name"] == ("norm" if compute else "copy")
    assert report["recorded_operator_gate"] is (compute or historical) and report["operator_gate_qualified"] is compute
    assert report["compute_coverage"]["status"] == ("compute_kernels_observed" if compute else "compute_kernels_missing")
    if not compute and not historical:
        log = domain.store.path(task["id"], f"jobs/{job}/engine.log")
        original_log = log.read_bytes()
        assert report["compute_coverage"]["profiler_diagnostic"] == {
            "code": "musa_mt_perf_connection_failed", "km_errors": 1, "hw_errors": 1, "log_sha256": hashlib.sha256(original_log).hexdigest()}
        log.write_bytes(original_log + b"changed")
        assert "profiler_diagnostic" not in inspect()["compute_coverage"]
        assert "profiler_diagnostic" not in domain.infra.recorded_profile_coverage(domain.store.get(task["id"]))
        log.write_bytes(original_log)
    else:
        assert "profiler_diagnostic" not in report["compute_coverage"]
    assert report.get("analysis_scope") == (stream_trace.PROTOCOL if large else None)
    if large:
        trace = report["traces"][0]
        assert trace["analysis_scope"] == report["analysis_scope"] and trace["event_count"] == 1
        assert trace["expanded_bytes"] == len(json.dumps(document).encode())
        assert trace["observed_run_modules"] == [] and "operator_shapes" not in trace["summary"]
        assert "suggested_operator_recipes" not in report and "operator_recipe_requirement" not in report
    assert report["requested_capture"] == {"record_shapes": True, "with_stack": False}
    assert report["service_gain"] == "requires_paired_inference_runs" and "/internal" not in json.dumps(report)
    with pytest.raises(ValueError, match="remote_operator_artifact_unavailable"):
        domain.infra.dispatch("optimization-inspect", "", "owner", {**inspection, "operator_build_task_id": "c" * 32})
    base = artifact_path(domain.store.path(task["id"], f"candidates/{report['candidate_id']}"))
    receipt = base / ("profile-" + job + ".json")
    original = receipt.read_bytes()
    value = json.loads(original)
    assert value["workspace_cleaned"] is True and value["files"] == files
    if large:
        result = artifact_path(domain.store.path(task["id"], f"jobs/{job}/result.json"))
        saved = result.read_bytes()
        invalid = json.loads(saved)
        assert invalid["operator_profile"].pop("analysis_scope") == stream_trace.PROTOCOL
        result.write_text(json.dumps(invalid))
        with pytest.raises(ValueError):
            inspect()
        result.write_bytes(saved)
    receipt.write_text(json.dumps({**value, "requested_capture": {"record_shapes": True, "with_stack": True}}))
    with pytest.raises(ValueError, match="profile_cleanup_unverified"):
        inspect()
    receipt.write_text(json.dumps({**value, "workspace_cleaned": False}))
    with pytest.raises(ValueError, match="profile_cleanup_unverified"):
        inspect()
    receipt.write_bytes(original)
    archived = base / "container-state" / ("profile-" + job) / "rank-00.json.gz"
    assert len(str(archived)) > 260 and archived.read_bytes() == contents
    archived.write_bytes(contents + b"x")
    with pytest.raises(ValueError):
        inspect()


@pytest.mark.parametrize(("observed_function", "bf16", "version", "rank_only"), [
    (True, False, "0.5.17", False), (True, False, DEV_VERSION, False), (False, False, "1.4.dev2+vendor_5.GIT-a17", False),
    (True, True, DEV_VERSION, False), (False, True, "0.5.17", False), (True, True, "0.5.17", True),
])
@pytest.mark.pilot_scenario("online_optimization")
def test_registered_operator_review_launch_and_rollback_on_missing_execution(tmp_path, monkeypatch, observed_function, bf16, version, rank_only):
    import base64
    import gzip

    from pilot_infra import fleet_worker, remote_operator, service_profile, stream_trace, worker
    from pilot_infra.engine_source import EngineSource, artifact_path
    from pilot_infra.fleet_transport import FleetTransport
    from tests.test_deployment_advice import (
        activate_review_template,
        calibration_fleet,
        run_calibrated_trial_fixture,
    )

    domain, server, observation, _, image, _ = calibration_fleet(tmp_path, monkeypatch, [0], free_mib=29500)
    infra = domain.infra
    node_root = tmp_path / "fixture-node"
    temporary = node_root / "stage"
    original = b"def run(x, eps=1e-6):\n    return x\n"
    (temporary / MODULE).parent.mkdir(parents=True)
    (temporary / MODULE).write_bytes(original)
    signature = fleet_worker.package_manifest(temporary)[0]
    (node_root / "runtime-packages").mkdir()
    temporary.rename(node_root / "runtime-packages" / signature)
    with domain.registry.db() as db:
        server["policy"]["allow_source_edit"] = True
        db.execute("UPDATE servers SET data=? WHERE id='node-0'", (json.dumps(server),))
        executor = json.loads(db.execute("SELECT data FROM fleet_executors WHERE server_id='node-0'").fetchone()[0])
        executor["probe"].update(sglang_service_profile=1, sglang_operator_module=1, fixed_runtime_packages=1)
        db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (json.dumps(executor),))
        for asset_id in ("model-0", image["id"]):
            asset = json.loads(db.execute("SELECT data FROM fleet_assets WHERE id=?", (asset_id,)).fetchone()[0])
            asset["source"] = {"kind": "existing", "location": asset["prepared"].get("digest") or asset["prepared"]["path"]}
            if asset_id == "model-0":
                config = asset["prepared"]["manifest"]["config"]
                config.update(config.pop("text_config"), layer_types=["full_attention"] * 40)
            else:
                asset["prepared"]["environment"]["runtime_packages_sha256"] = signature
                asset["prepared"]["environment"]["packages"]["sglang"] = version
                asset["runtime_packages"] = {"manifest_sha256": signature}
            db.execute("UPDATE fleet_assets SET data=? WHERE id=?", (json.dumps(asset), asset_id))
    def registration(self, server, executor, action, args):
        if action == "probe":
            return executor["probe"]
        assert action == "read_operator_module"
        return fleet_worker.dispatch(node_root, action, args)
    payload = {"id": "fixture-norm", "label": "Fixture operator", "server_id": "node-0", "image_id": image["id"], "module": MODULE}
    with monkeypatch.context() as patch:
        patch.setattr(FleetTransport, "call", registration)
        saved = remote_operator.register(infra, payload)
        assert saved["version"] == version
        assert remote_operator.register(infra, payload) == saved and saved["baseline_sha256"] == hashlib.sha256(original).hexdigest()
        asset_catalog = infra.dispatch("infra-asset-catalog", "", "owner", {})
        pins = next(a["operator_registration"] for a in asset_catalog["assets"] if a["asset_id"] == image["id"])
        assert pins == {"expected_image_digest": image["digest"], "expected_runtime_packages_sha256": signature}
        pinned = {**payload, **pins}
        assert infra.dispatch("infra-asset-register-operator", "", "owner", pinned) == saved and saved["image_digest"] == image["digest"]
        with pytest.raises(ValueError, match="digest changed"):
            remote_operator.register(infra, {**pinned, "expected_image_digest": "sha256:" + "e" * 64})
        with pytest.raises(ValueError, match="Supply"):
            remote_operator.register(infra, {**payload, "expected_image_digest": image["digest"]})
    assets = infra.assets.read()
    selected = next(p for p in assets["engine_source_profiles"] if p["id"] == saved["id"])
    assert selected["image_digest"] == image["digest"] and selected["runtime_packages_sha256"] == signature and "source_root" not in selected
    from pilot_infra.engine_source import catalog

    drifted = [{**a, "digest": "sha256:" + "e" * 64} for a in assets["images"]]
    assert not catalog(tmp_path, assets["machines"], drifted)
    other = deepcopy(next(i for i in assets["images"] if i["id"] == image["id"]))
    other["environment"]["packages"]["sglang"] = version + ".1"
    assert not catalog(tmp_path, assets["machines"], [other])
    query = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": 1}
    template = domain.readiness(query, owner=True)["deployment_advice"]["preferred"]["proposal_template"]
    template["plan"]["engine_source_profile"] = payload["id"]
    template["plan"]["workload"]["operator_profile"] = True
    task = activate_review_template(domain, "operator-rollout", template)
    shape = [64, 2048] if bf16 else [2048, 4096]
    cpu_args = {"External id": 3, "Input Dims": [shape, [], [], []], "Input type": ["BFloat16" if bf16 else "Half", "ScalarList", "", "Scalar"],
                "Concrete Inputs": ["", f"[{shape[-1]}]", "", "1e-06"]}
    events = [{"cat": "cpu_op", "ph": "X", "name": "aten::rms_norm", "pid": 3, "tid": 4, "ts": 3, "dur": 2, "args": cpu_args},
              {"cat": "kernel", "ph": "X", "ts": 4, "dur": 500, "name": "fixture_norm", "args": {"External id": 3}}]
    baseline_digest = None
    if rank_only:
        monkeypatch.setattr(service_profile, "MAX_TRACE_BYTES", 1024)
    def trace(args):
        nonlocal baseline_digest
        baseline_digest = baseline_digest or args["scope"]["candidate_digest"]
        observed = list(events)
        if observed_function or args["scope"]["candidate_digest"] == baseline_digest:
            observed.append({"cat": "python_function", "ph": "X", "name": "/pilot-packages/" + MODULE + "(1): run", "ts": 1, "pid": 3, "tid": 4, "dur": 5})
        document = {"traceEvents": observed}
        if rank_only and args["scope"]["candidate_digest"] != baseline_digest:
            document["padding"] = "x" * 4096
        blob = gzip.compress(json.dumps(document).encode(), mtime=0)
        value = [{"file": "rank-00.json.gz", "bytes": len(blob), "sha256": hashlib.sha256(blob).hexdigest()}]
        if args["op"] != "manifest":
            value = base64.b64encode(blob).decode() if args["op"] == "read" else True
        return {"op": args["op"], "scope": args["scope"], "value": value}
    def scenario(task):
        source = EngineSource(infra)
        source.prepare(task)
        def run(job):
            result = worker.run(infra.root, job)
            assert infra.store.operation(job)["status"] == "completed", result
            return result
        def build(parent=None):
            frozen = candidate(infra, task, parent)
            run(infra.submit(task, "engine_build", frozen["id"])["job_id"])
            with pytest.raises(ValueError, match="Owner approval"):
                infra.submit(task, "launch", frozen["id"])
            approve(infra, source, task, frozen)
            return frozen
        first = build()
        run(infra.submit(task, "launch", first["id"])["job_id"])
        baseline = infra.submit(task, "test", first["id"])["job_id"]
        run(baseline)
        source.patch(task, {"path": MODULE, "expected_sha256": saved["baseline_sha256"], "old_text": "return x", "new_text": "return x.contiguous()"})
        changed = build(first["id"])
        built = source.admitted(task, changed)
        base = artifact_path(infra.store.path(task["id"], "candidates/" + changed["id"]))
        wheel = base / built["wheel"]
        assert built["version"] == version and wheel.name == f"pilot_sglang_operator-{Version(version)}-py3-none-any.whl"
        with zipfile.ZipFile(wheel) as archive:
            metadata = archive.read(f"pilot_sglang_operator-{Version(version)}.dist-info/METADATA")
            assert message_from_bytes(metadata)["Version"] == version
        spec = importlib.util.spec_from_file_location("operator_fixture", base / built["runtime"] / MODULE)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        assert module.run(SimpleNamespace(contiguous=lambda: "changed")) == "changed"
        saved_artifact = base / "engine-artifact.json"
        original_receipt = saved_artifact.read_bytes()
        for wrong in ({"version": version + ".1"}, {"wheel": "other-py3-none-any.whl"}):
            saved_artifact.write_text(json.dumps({**built, **wrong}))
            with pytest.raises(ValueError, match="artifact version"):
                source.admitted(task, changed)
        saved_artifact.write_bytes(original_receipt)
        build_id = uuid.uuid4().hex
        workbench = operator_benchmark(shape, MUSA_BF16_RMS) if bf16 else operator_benchmark(template="rmsnorm_musa")
        workbench["files"]["kernel.py"] = changed["engine_source"]["files"][MODULE]
        scope = {"image_digest": changed["image_digest"], "platform": "musa", "gpu_ids": [0], "server_id": "node-0"}
        workbench.update(id=build_id, execution_scope=scope)
        result = workbench["results"][0]
        result.update(operation_id=uuid.uuid4().hex, benchmark_environment={"image_digest": scope["image_digest"], "platform": "musa",
                      "gpu_id": 0, "device": observation["gpus"][0]["uuid"], "driver": observation["gpus"][0]["driver"]})
        if bf16:
            result["steps"][0]["stdout"] = json.dumps(result.pop("business_evidence"))
        workbench["results"].append({**deepcopy(result), "operation_id": uuid.uuid4().hex})
        BuildService(tmp_path)
        with infra.store.db() as db:
            db.execute("INSERT INTO build_tasks VALUES(?,?,?,?)", (build_id, uuid.uuid4().hex, None, json.dumps(workbench)))
            for result in workbench["results"]:
                request = {"task_id": build_id, "candidate_id": "c1", "request_id": uuid.uuid4().hex}
                db.execute("INSERT INTO build_operations VALUES(?,?,?,?,?)",
                           (result["operation_id"], build_id, request["request_id"], json.dumps(request), json.dumps(result)))
        domain = OptimizationService(infra)
        if bf16:
            profile = domain.dispatch("inspect", {"task_id": task["id"], "profile_job_id": baseline}, owner=True)
            assert profile["suggested_operator_recipes"] == [{"template": MUSA_BF16_RMS, "benchmark_shape": shape}]
        report = domain.dispatch("prepare", {"task_id": task["id"], "baseline_job_id": baseline, "request_id": "remote-operator",
                                 "factor": "operator_build", "value": build_id, "objective": "ttft_p95_ms", "minimum_gain_pct": 1.0,
                                 "maximum_rollback_regression_pct": 20.0}, owner=True)
        ref = {"task_id": task["id"], "experiment_id": report["experiment_id"]}
        for name in ("launch", "test"):
            run(domain.dispatch("advance", ref, owner=True)["jobs"][name])
        review = domain.dispatch("inspect", ref, owner=True)
        if observed_function and not rank_only:
            assert review["status"] == "confirm_required", review
            run(domain.dispatch("advance", ref, owner=True)["jobs"]["confirm"])
            accepted = domain.dispatch("inspect", ref, owner=True)
            assert accepted["status"] == "accepted" and accepted["assessment"]["operator_execution"]["module"] == MODULE, accepted
            if bf16:
                entry = accepted["assessment"]["operator_execution"]
                assert entry["template"] == MUSA_BF16_RMS and entry["benchmark_shape"] == shape and entry["benchmark_dtype"] == "torch.bfloat16"
        else:
            if rank_only:
                test_job = review["jobs"]["test"]
                raw = json.loads(infra.store.path(task["id"], f"jobs/{test_job}/result.json").read_bytes())
                assert raw["gates"]["operator_profile"] is False and raw["passed"] is False
                profile = domain.dispatch("inspect", {"task_id": task["id"], "profile_job_id": test_job}, owner=True)
                assert profile["analysis_scope"] == stream_trace.PROTOCOL and not profile.get("suggested_operator_recipes")
                assert profile["traces"][0]["observed_run_modules"] == []
            assert review["reason"] == "operator_function_execution_unverified"
            for name in ("rollback", "rollback_test"):
                run(domain.dispatch("advance", ref, owner=True)["jobs"][name])
            restored = domain.dispatch("inspect", ref, owner=True)
            assert restored["status"] == "restored", restored
        assert infra.finish(task)["passed"]
        current = infra.store.get(task["id"])
        job = infra.control(task["id"], "stop_service", {"request_id": "stop-operator", "expected_revision": current["revision"]})["task"]["state"]["active_job"]
        assert run(job)["passed"]
    run_calibrated_trial_fixture(domain, task, monkeypatch, trace, operator_scenario=scenario, node_root=node_root)
    assert fleet_worker.read_operator_module(node_root, signature, MODULE) == original


@pytest.mark.parametrize("version", [None, "", "nightly", "0.5.dev1+", "1+abc..def", "1+abc+def",
                                     "1+app/alt", "1+app\\alt", "1+local:other", "1+fullwidth＋", "1+local\n", "1+" + "a" * 47])
def test_operator_version_rejects_invalid_wheel_identity(version):
    from pilot_infra.fleet_worker import operator_wheel

    with pytest.raises(ValueError, match="distribution"):
        operator_wheel(MODULE, version, b"pass")


@pytest.mark.parametrize("field", ["source", "baseline_sha256", "wheel_sha256", "module", "grant", "version"])
def test_node_checks_operator_blob_pins_before_launch_and_redacts_settlement(tmp_path, field):
    import base64
    from copy import deepcopy

    from pilot_infra.fleet_worker import operator_material, operator_wheel, settle_operator_material
    from pilot_infra.remote_engine import same_node_request

    signature = "d" * 64
    baseline = tmp_path / "runtime-packages" / signature / MODULE
    baseline.parent.mkdir(parents=True)
    baseline.write_bytes(b"def run(x): return x\n")
    operation = "a" * 32
    edited = b"def run(x): return x.contiguous()\n"
    version = DEV_VERSION
    wheel = operator_wheel(MODULE, version, edited)
    request = {"action": "launch", "profile_grant_id": "a" * 32, "recipe": {"engine": "sglang"},
               "image": {"environment": {"packages": {"sglang": version}, "runtime_packages_sha256": signature}},
               "candidate": {"id": "c2", "digest": "e" * 64, "runtime_packages_sha256": signature,
                             "engine_source": {"source_digest": digest({MODULE: hashlib.sha256(edited).hexdigest()}), "profile_digest": "1" * 64}},
               "operator_artifact": {"module": MODULE, "version": version, "source": base64.b64encode(edited).decode(),
                                     "wheel_sha256": hashlib.sha256(wheel).hexdigest(), "baseline_sha256": hashlib.sha256(baseline.read_bytes()).hexdigest(),
                                     "review_sha256": "2" * 64}}
    binding, actual = operator_material(tmp_path, request, operation)
    assert actual == edited and binding["module"] == MODULE and binding["launch_operation"] == operation
    row = {"request": deepcopy(request), "request_digest": digest(request)}
    settle_operator_material(row)
    assert "source" not in row["request"]["operator_artifact"] and same_node_request(row, request)
    if field == "grant":
        request.pop("profile_grant_id")
    else:
        request["operator_artifact"][field] = {"source": "", "baseline_sha256": "3" * 64, "wheel_sha256": "4" * 64,
                                              "module": "sglang/srt/../layers/op.py", "version": version.upper()}[field]
    assert not same_node_request(row, request)
    with pytest.raises(ValueError):
        operator_material(tmp_path, request, operation)


def test_operator_mount_recovery_keeps_other_generations_and_cleans_original(tmp_path, monkeypatch):
    import os

    from pilot_infra import fleet_worker as node

    if os.name != "posix":
        pytest.skip("Node workspace removal checks POSIX file owner and read-only mode")
    operation = "a" * 32
    task = "b" * 32
    scope = {"launch_operation": operation, "module": MODULE, "source_sha256": hashlib.sha256(b"operator").hexdigest()}
    path = node.operator_path(tmp_path, scope)
    path.parent.mkdir()
    path.write_bytes(b"operator")
    path.chmod(0o444)
    receipt = {"name": "owned-container", "labels": {"pilot.infra.launch": operation}, "resources": [], "operator_mount": scope,
               "operator_path": str(path), "operator_inode": [path.stat().st_dev, path.stat().st_ino], "operator_ready": True}
    node.atomic(node.state_path(tmp_path, task), receipt)
    monkeypatch.setattr(node, "inspect", lambda name: None)
    with pytest.raises(ValueError, match="launch changed"):
        node.stop_service(tmp_path, task, expected_launch="c" * 32)
    path.chmod(0o644)
    with pytest.raises(ValueError, match="workspace changed"):
        node.stop_service(tmp_path, task, expected_launch=operation)
    assert path.read_bytes() == b"operator"
    path.chmod(0o444)
    assert node.stop_service(tmp_path, task, expected_launch=operation)["passed"] and not path.exists()
    assert node.stop_service(tmp_path, task, expected_launch=operation)["passed"]


def test_operator_container_rechecks_network_and_mounts_before_editable_import(monkeypatch):
    from pilot_infra import fleet_worker as node

    record = {"container_id": "1" * 64, "network": "private"}
    obj = {"Id": record["container_id"], "State": {"Status": "created"}, "Mounts": [{"Type": "bind"}],
           "HostConfig": {"NetworkMode": "private", "PortBindings": {"30000/tcp": [{"HostIp": "127.0.0.1"}]},
                          "Tmpfs": {"/tmp": "rw", "/jit": "rw", "/pilot-profile": node.PROFILE_MOUNT}}}
    monkeypatch.setattr(node, "container_contract", lambda *args: {"weights": True, "devices": True, "isolation": True})
    node.check_operator_container(obj, record)
    for field, value in (("NetworkMode", "host"), ("PublishAllPorts", True), ("PortBindings", {"30000/tcp": [{"HostIp": "0.0.0.0"}]})):
        with pytest.raises(ValueError):
            node.check_operator_container({**obj, "HostConfig": {**obj["HostConfig"], field: value}}, record)
    monkeypatch.setattr(node, "container_contract", lambda *args: {"weights": False})
    with pytest.raises(ValueError):
        node.check_operator_container(obj, record)


@pytest.mark.parametrize("change", ["foreign", "missing_value", "oversized", "short_chunk", "changed_manifest", "changed_hash", "cleanup_disconnected", "unknown_start"])
def test_remote_profile_discards_unverified_bytes_and_preserves_uncertain_control(tmp_path, change):
    import base64

    from pilot_infra.service_profile import (
        ProfileRecoveryRequired,
        download_profile,
        profile_workspace,
    )

    data = b"bounded"
    files = [{"file": "rank-00.json", "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}]
    scope = {"job_id": "original"}
    calls = []
    def node(action, payload):
        assert action == "service_profile" and payload["scope"] == scope
        op = payload["op"]
        calls.append(op)
        if op == "cleanup" and change == "cleanup_disconnected":
            raise OSError("connection lost")
        result = {"op": op, "scope": scope, "value": True}
        if op == "manifest":
            result["value"] = [dict(files[0])]
            if change == "oversized":
                result["value"][0]["bytes"] = 16 * 1024 * 1024 + 1
            if change == "changed_manifest" and calls.count(op) > 1 or change == "changed_hash":
                result["value"][0]["sha256"] = "d" * 64
        if op == "read":
            result.update(scope={} if change == "foreign" else scope, value=base64.b64encode(data[1:] if change == "short_chunk" else data).decode())
            if change == "missing_value":
                del result["value"]
        return result
    engine = SimpleNamespace(call=node)
    receipt = tmp_path / "receipt.json"
    receipt.write_text('{"status":"stopped"}')
    folder = tmp_path / "raw"
    folder.mkdir()
    with pytest.raises((ValueError, ProfileRecoveryRequired)) as failure:
        with profile_workspace(engine, scope, receipt, {}):
            if change == "unknown_start":
                raise ProfileRecoveryRequired("original start requires inspection")
            download_profile(engine, scope, folder, SimpleNamespace(check=lambda: None))
    if change == "oversized":
        assert failure.value.diagnostic == {"code": "download_byte_limit", "limit": 16 << 20}
    if change == "unknown_start":
        assert calls == ["prepare"]
    else:
        assert calls[0] == "prepare" and calls[-1] == "cleanup"
    if change not in {"cleanup_disconnected", "unknown_start"}:
        assert not list(folder.iterdir()) and json.loads(receipt.read_bytes())["workspace_cleaned"] is True
    else:
        assert "workspace_cleaned" not in json.loads(receipt.read_bytes())


@pytest.mark.parametrize(("diagnostic", "changed", "retained"), [
    ("event_limit", False, True), ("parser_unavailable", False, True), ("invalid_gpu_event", False, True),
    ("invalid_json", False, False), ("group_limit", True, False),
])
def test_remote_profile_preserves_only_digest_matched_compressed_files_for_reinspection(tmp_path, monkeypatch, diagnostic, changed, retained):
    import base64
    import gzip

    import httpx

    from pilot_infra import service_profile
    from pilot_infra.service import result_summary

    data = gzip.compress(b'{"traceEvents":[]}')
    manifest = [{"file": "rank-00.json.gz", "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}]
    operations = []

    def node(_, request):
        op = request["op"]
        operations.append(op)
        value = {"manifest": manifest, "read": base64.b64encode(data).decode()}.get(op, True)
        return {"scope": request["scope"], "op": op, "value": value}

    def parse(directory, *args, **kwargs):
        if changed:
            (directory / manifest[0]["file"]).write_bytes(b"x" * len(data))
        raise service_profile.TraceEvidenceError(diagnostic, "fixture")

    original, async_original = httpx.Client, httpx.AsyncClient
    transport = httpx.MockTransport(lambda request: httpx.Response(200))
    monkeypatch.setattr(httpx, "Client", lambda **opts: original(transport=transport, **opts))
    monkeypatch.setattr(httpx, "AsyncClient", lambda **opts: async_original(transport=transport, **opts))
    monkeypatch.setattr(service_profile, "collect_traces", parse)
    identity = {"passed": True, "engine": "sglang", "runtime": "remote-docker", "container_id": "a" * 64,
                "started_at": "initial", "machine_identity": "node", "boot_id": "boot", "launch_operation": "b" * 32}
    job = uuid.uuid4().hex
    engine = SimpleNamespace(task={"id": "c" * 32, "_operation_id": job, "plan": {"authorization_id": "grant"}},
                             candidate={"id": "c1", "digest": "d" * 64}, executor={"probe": {"worker_sha256": "sha", "executor_epoch": "epoch"}},
                             call=node, paths=lambda: (tmp_path, tmp_path, None), endpoint=lambda: "http://service.invalid",
                             verify_identity=lambda: identity, performance_payload=lambda *args: {},
                             request=lambda *args, **kwargs: {"ok": True, "input_tokens": 16, "output_tokens": 8, "output": "private"})
    result = service_profile.profile_service(engine, identity, SimpleNamespace(check=lambda: None),
                                             {"input_lengths": [16], "max_new_tokens": 8, "timeout_seconds": 15}, 80)
    assert operations == ["prepare", "manifest", "read", "manifest", "cleanup"]
    assert result["status"] == "trace_unverified" and result["diagnostic"]["code"] == diagnostic
    path = tmp_path / ("profile-" + job) / manifest[0]["file"]
    assert path.exists() is retained
    if retained:
        assert path.read_bytes() == data and result["retained_files"] == manifest
        assert result["sample"]["output"] == "private" and "traces" not in result
        assert "sample" not in result_summary({"operator_profile": result})["operator_profile"]
    else:
        assert "retained_files" not in result


@pytest.mark.parametrize(("start_code", "stop_code", "export_delay", "module"), [
    (200, 200, 0, False), (200, 200, 0, True), (200, 200, 5.25, False), (200, 503, 0, False),
    (503, 200, 0, False), (409, 200, 0, False),
])
def test_profile_control_request_trace_and_unknown_cleanup(tmp_path, start_code, stop_code, export_delay, module):
    import time

    from pilot_infra.service_profile import ProfileRecoveryRequired, profile_service

    calls = []
    trace = {"traceEvents": [{"cat": "kernel", "ph": "X", "name": "actual-kernel", "dur": 2}]}
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            calls.append(self.path)
            if self.path == "/start_profile":
                args = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                assert args["record_shapes"] is True
                assert args["with_stack"] is module and args["activities"] == ["CPU", "GPU"]
                (tmp_path / args["output_dir"].split("/")[-1] / "rank.json").write_text(json.dumps(trace))
            elif self.path == "/stop_profile":
                time.sleep(export_delay)
            self.send_response(stop_code if self.path == "/stop_profile" else start_code)
            self.end_headers()
        def log_message(self, *args):
            pass
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        identity = {"passed": True, "runtime": "docker", "engine": "sglang", "container_id": "one", "started_at": "instant"}
        job = uuid.uuid4().hex
        engine = SimpleNamespace(task={"id": "a" * 32, "_operation_id": job}, candidate={"id": "c1", "digest": "b" * 64},
                paths=lambda: (tmp_path, tmp_path, None), verify_identity=lambda: identity,
                performance_payload=lambda *args: {}, endpoint=lambda: f"http://127.0.0.1:{server.server_port}",
                request=lambda *args, **kwargs: {"ok": True, "client_request_id": uuid.uuid4().hex, "input_tokens": 16, "output_tokens": 8})
        if module:
            engine.candidate["engine_source"] = {"profile": {"backend": "sglang-node-module", "module": "operators/norm.py"}}
        try:
            workload = {"input_lengths": [16], "max_new_tokens": 8, "timeout_seconds": 10}
            if start_code == 409:
                result = profile_service(engine, identity, SimpleNamespace(check=lambda: None), workload, 80)
                assert result["status"] == "busy_or_rejected"
                assert result["diagnostic"] == {"stage": "start", "code": "http_rejected", "http_status": 409}
            elif start_code == stop_code == 200:
                result = profile_service(engine, identity, SimpleNamespace(check=lambda: None), workload, 80)
                assert result["status"] == "captured" and result["traces"][0]["summary"]["top"][0]["name"] == "actual-kernel"
                assert result["requested_capture"] == {"record_shapes": True, "with_stack": module}
            else:
                with pytest.raises(ProfileRecoveryRequired) as failure:
                    profile_service(engine, identity, SimpleNamespace(check=lambda: None), workload, 80)
                assert failure.value.diagnostic == {"stage": "stop" if start_code == 200 else "start",
                                                    "code": "control_unconfirmed", "http_status": 503}
            assert calls == (["/start_profile", "/stop_profile"] if start_code == 200 else ["/start_profile"])
        finally:
            server.shutdown()
            worker.join()


@pytest.mark.parametrize("cancel", [False, True])
def test_slow_export_respects_task_deadline_and_cancellation_without_replaying(monkeypatch, cancel):
    import asyncio
    import time

    import httpx

    from pilot_infra.service_profile import ProfileRecoveryRequired, stop_profile

    calls = []
    async def wait_for_export(request):
        calls.append(request.url.path)
        await asyncio.sleep(60)
        pytest.fail("Export wait outlived its task")

    client = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: client(transport=httpx.MockTransport(wait_for_export), **kw))
    guard = SimpleNamespace(interrupted=lambda: cancel and bool(calls), deadline=time.time() + (5 if cancel else 0.5))
    expected = ProfileRecoveryRequired if cancel else httpx.ReadTimeout
    with pytest.raises(expected):
        asyncio.run(stop_profile("http://profile.invalid", guard, 30))
    assert calls == ["/stop_profile"]


@pytest.mark.parametrize(("data", "code", "limit"), [
    (b" " * 65, "uncompressed_byte_limit", 64),
    (b"not-json", "invalid_json", None),
    (b"{}", "missing_events", None),
    (b'{"traceEvents":[{},{}]}', "event_limit", 1),
    (b'{"traceEvents":[]}', "no_gpu_events", None),
])
def test_service_trace_parse_diagnostic_identifies_only_the_observed_failure(tmp_path, monkeypatch, data, code, limit):
    import gzip

    from pilot_infra import operator_trace, service_profile

    monkeypatch.setattr(service_profile, "MAX_TRACE_BYTES", 64)
    monkeypatch.setattr(operator_trace, "MAX_EVENTS", 1)
    path = tmp_path / "rank-00.json.gz"
    path.write_bytes(gzip.compress(data))
    with pytest.raises(operator_trace.TraceEvidenceError) as failure:
        service_profile.trace_contents(path, remote=True)
    result = service_profile.trace_failure({}, True, "parse", failure.value)
    expected = {"stage": "parse", "code": code}
    if limit:
        expected["limit"] = limit
    assert result == {"status": "trace_unverified", "reason": "remote_trace_unverified", "diagnostic": expected}


def test_remote_manifest_rejection_does_not_guess_size_or_publish_the_node_error(tmp_path):
    from pilot_infra.service_profile import TraceEvidenceError, download_profile, trace_failure

    def rejected(*args):
        raise ValueError("private node path and request details")

    with pytest.raises(TraceEvidenceError) as failure:
        download_profile(SimpleNamespace(call=rejected), {}, tmp_path, None)
    result = trace_failure({}, True, "download", failure.value)
    assert result["diagnostic"] == {"stage": "download", "code": "node_operation_unconfirmed"}
    assert "private" not in json.dumps(result)


def test_stream_ranking_uses_one_expanded_budget_across_ranks(tmp_path, monkeypatch):
    import gzip

    from pilot_infra import service_profile, stream_trace
    from pilot_infra.operator_trace import TraceEvidenceError

    limits = [1750, 50]
    document = {"traceEvents": [{"cat": "kernel", "ph": "X", "name": "k", "dur": 2}]}
    sizes = []
    for rank, padding in enumerate(limits):
        raw = json.dumps({**document, "padding": "x" * padding}).encode()
        (tmp_path / f"rank-{rank:02}.json.gz").write_bytes(gzip.compress(raw))
        sizes.append(len(raw))
    monkeypatch.setattr(service_profile, "MAX_TRACE_BYTES", 256)
    monkeypatch.setattr(stream_trace, "MAX_EXPANDED_BYTES", sum(sizes))
    traces = collect_traces(tmp_path, allow_ranking=True)
    assert [p.get("analysis_scope") for p in traces] == [stream_trace.PROTOCOL, None]
    monkeypatch.setattr(stream_trace, "MAX_EXPANDED_BYTES", sum(sizes) - 1)
    with pytest.raises(TraceEvidenceError) as failure:
        collect_traces(tmp_path, allow_ranking=True)
    assert failure.value.diagnostic == {"code": "uncompressed_byte_limit", "limit": sum(sizes) - 1}


def test_stream_ranking_allows_parameter_trials_and_requires_source_evidence_for_operators():
    from pilot_infra import service_profile, stream_trace

    traces = [{"file": "rank.json", "summary": {"kernel_events": 1}}]
    receipt = {"status": "captured", "analysis_scope": stream_trace.PROTOCOL, "traces": traces}
    candidate = {"parent_id": "c1", "serving": {"max_running_requests": 2}}
    assert service_profile.profile_gate(receipt, candidate, 1)
    assert not service_profile.profile_gate({**receipt, "analysis_scope": "unknown"}, candidate, 1)
    for source in [{"changed_files": [MODULE]}, {"profile": {"module": MODULE, "backend": "sglang-node-module"}}]:
        changed = {**candidate, "engine_source": source}
        assert not service_profile.profile_gate(receipt, changed, 1)
        assert service_profile.profile_gate({"status": "captured", "traces": traces}, changed, 1)
    assert not service_profile.profile_gate({"status": "trace_unverified"}, candidate, 1)
    complete = {"summary": {"top": [{"name": "k", "category": "kernel"}]},
                "unweighted_bf16_rmsnorm": [{"kernel": "k", "input_shapes": [[64, 2048]]}]}
    assert list(service_profile.operator_inputs([complete], MUSA_BF16_RMS))
    assert not list(service_profile.operator_inputs([complete, receipt], MUSA_BF16_RMS))
