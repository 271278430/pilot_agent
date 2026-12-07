"""GPU profile admission, candidate binding and device event interpretation."""

import hashlib
import json

import pytest

from pilot_infra.build_validation import build_validation
from pilot_infra.build_worker import RUNNER
from pilot_infra.software_templates import material
from tests.test_build_validation import evidence
from tests.test_build_workbench import plan, service


@pytest.mark.parametrize("platform", ["cuda", "musa"])
def test_gpu_profiler_registers_device_and_fixed_checks(tmp_path, platform):
    workbench = service(tmp_path)
    recipe = "gpu_profile_" + platform
    profile = workbench.save_profile({"recipe": {"id": recipe, "label": "Torch profiler",
        "server_id": "fixture-server", "image_digest": "sha256:" + "d" * 64, "template": recipe}})
    assert (profile["kind"], profile["platform"]) == ("profile", platform)
    request = {**plan(), "profile_id": recipe, "gpu_ids": [0, 1]}
    with pytest.raises(ValueError, match="选择一张卡"):
        workbench.create(request)
    task = workbench.create({**request, "gpu_ids": [0]})
    assert task["execution_scope"]["memory_gib"] == 4 and task["gpu_execution"]
    assert task["validation"]["gpu_profile"] is None


def profiled_task(operator=False):
    template = "gpu_profile_musa"
    spec = material(template, "/usr/bin/python3")
    m = {**spec["checks"], "runner.py": RUNNER,
         "steps.json": json.dumps(spec["steps"], ensure_ascii=False),
         "policy.json": json.dumps({"timeout": 60, "gpu_execution": True}, ensure_ascii=False)}
    task = evidence()
    task.update(kind="profile", validation_template=template, validation_python="/usr/bin/python3",
                validation_timeout=60, gpu_execution=True, pipeline_stages=["profile_validation"],
                checks_manifest={k: hashlib.sha256(v.encode()).hexdigest() for k, v in m.items()})
    report = {"distinct_groups": 1, "event_duration_us": 10,
              "top": [{"category": "operator" if operator else "kernel", "name": "aten.mul.Tensor" if operator else "mul",
                       "count": 4, "total_us": 10}]}
    if operator:
        report.update(protocol="pilot-gpu-operator-events-v1", operator_calls=4)
    else:
        report.update(protocol="pilot-gpu-trace-summary-v1", kernel_events=4)
    task["results"][0].update(gpu_execution=True, checks_unchanged=True, checks_manifest=task["checks_manifest"],
        steps=[{"stage": "profile_validation", "exit_code": 0}],
        business_evidence={"protocol": "pilot-gpu-profile-v1", "passed": True, "platform": "musa",
                           "shape": [256, 1024], "dtype": "torch.float32", "iterations": 4,
                           "fallback_reason": "no_kernel_events" if operator else None, "summary": report})
    return task


@pytest.mark.parametrize("operator", [True, False])
def test_gpu_profile_evidence_preserves_measurement_scope(operator):
    task = profiled_task(operator)
    result = build_validation(task)
    assert result["business_goal"] == "passed_gpu_profile"
    assert result["gpu_profile"]["method"] == ("operator_events" if operator else "kernel_trace")
    assert result["gpu_numerical"] == result["operator_performance"] == "not_validated"
    task["results"][0]["checks_manifest"] = {**task["checks_manifest"], "operator_trace.py": "a" * 64}
    assert build_validation(task)["gpu_profile"] is None


@pytest.mark.parametrize("defect", ["count", "time", "identity", "cpu_only", "digest", "wrong_measurement"])
def test_gpu_profile_rejects_inconsistent_receipts(defect):
    task = profiled_task()
    run = task["results"][0]
    summary = run["business_evidence"]["summary"]
    if defect == "count":
        summary["kernel_events"] += 1
    elif defect == "time":
        summary["top"][0]["total_us"] = float("nan")
    elif defect == "identity":
        run["business_evidence"]["platform"] = "cuda"
    elif defect == "cpu_only":
        run["gpu_execution"] = False
    elif defect == "digest":
        task["checks_manifest"].pop("operator_trace.py")
    else:
        summary["top"][0]["category"] = "operator"
    assert build_validation(task)["gpu_profile"] is None


@pytest.mark.parametrize('name,action', [
    ('aten.rms_norm.default', 'test_rmsnorm'), ('aten._fused_rms_norm.default', 'test_rmsnorm'),
    ('aten.rms_norm_backward.default', 'profile_one_change'), ('aten.rsqrt.default', 'profile_one_change'),
    ('aten.mul.Tensor', 'profile_one_change'), ('my_rms_norm_forward_kernel', 'profile_one_change'),
])
def test_operator_suggestions_bind_only_recognized_forward_events(name, action):
    task = profiled_task(operator=True)
    task['id'] = 'f' * 32
    run = task['results'][0]
    run['business_evidence']['summary']['top'][0]['name'] = name
    suggestion = build_validation(task)['gpu_profile']['next_experiment']
    assert suggestion['action'] == action and suggestion['event'] == name
    assert suggestion['task_id'] == task['id'] and suggestion['operation_id'] == run['operation_id']
    assert suggestion['candidate_id'] == 'c1'
    assert suggestion.get('template') == ('rmsnorm_musa' if action == 'test_rmsnorm' else None)
    run.pop('operation_id')
    assert 'next_experiment' not in build_validation(task)['gpu_profile']


def test_top_copy_precedes_lower_ranked_rmsnorm_event():
    task = profiled_task()
    task['id'] = 'f' * 32
    summary = task['results'][0]['business_evidence']['summary']
    summary.update(distinct_groups=2, event_duration_us=30, top=[
        {'category': 'gpu_memcpy', 'name': 'Memcpy HtoD', 'count': 4, 'total_us': 20},
        {'category': 'kernel', 'name': 'rms_norm_forward_kernel', 'count': 4, 'total_us': 10},
    ])
    verdict = build_validation(task)
    assert verdict['gpu_profile']['next_experiment']['action'] == 'profile_transfer'
    assert 'template' not in verdict['gpu_profile']['next_experiment']
    assert verdict['inference_service'] == 'not_validated'
    task['candidates'].append({'candidate_id': 'c2', 'files': task['files']})
    assert build_validation(task)['gpu_profile'] is None


def test_status_suggests_only_registered_recipes_on_the_measured_node_and_image(tmp_path):
    workbench = service(tmp_path)
    image = 'sha256:' + 'd' * 64
    common = {'server_id': 'fixture-server', 'image_digest': image, 'label': 'Experiment'}
    for identity, recipe, digest in [('profile-musa', 'gpu_profile_musa', image),
                                     ('matching', 'rmsnorm_musa', image),
                                     ('another-image', 'rmsnorm_musa', 'sha256:' + 'e' * 64),
                                     ('other-platform', 'rmsnorm_torch', image)]:
        workbench.save_profile({'recipe': {**common, 'id': identity, 'template': recipe, 'image_digest': digest}})
    registered = workbench.create({**plan(), 'profile_id': 'profile-musa', 'gpu_ids': [0]}, session_id='profile-session')
    measured = profiled_task()
    measured['results'][0]['business_evidence']['summary']['top'][0]['name'] = 'rms_norm_forward_kernel'
    workbench.update(registered['id'], **measured)
    status = workbench.tool('workbench_status', 'profile-session', 'infra-lead', {'task_id': registered['id']})
    found = status['validation']['gpu_profile']['next_experiment']
    assert found['registered_profile_ids'] == ['matching']
    assert found == workbench.catalog()['tasks'][0]['validation']['gpu_profile']['next_experiment']
    assert len(workbench.catalog()['tasks']) == 1
    scope = {**registered['execution_scope'], 'server_id': 'different-node'}
    assert workbench.update(registered['id'], execution_scope=scope)['validation']['gpu_profile']['next_experiment']['registered_profile_ids'] == []
