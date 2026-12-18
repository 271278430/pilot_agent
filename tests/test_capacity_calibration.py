"""Exercise approved fixed calibration Jobs from planning through cleanup and scoped reuse."""

import base64
import hashlib
import json
import os
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from pilot_infra import worker
from pilot_infra.fleet_transport import FleetTransport
from pilot_infra.store import digest
from tests import test_deployment_advice

reviewable_calibration = test_deployment_advice.reviewable_calibration


@pytest.fixture
def calibration(reviewable_calibration):
    domain, _, observation, _, _, _ = reviewable_calibration
    service = domain.infra
    session = "capacity-review"
    template = test_deployment_advice.calibration_template(domain, context_length=512, concurrency=1)
    proposal = service.call_tool("resource_propose", session, "infra-lead", {"request_id": "proposal-1", **template})
    target = {"proposal_id": proposal["id"], "expected_digest": proposal["digest"]}
    service.dispatch("resource-native-decision", session, "native-approval", {**target, "decision": "allowed-once"})
    task = service.call_tool("resource_execute", session, "infra-lead", target)["task"]
    return domain, session, task, observation


def install_calibration_node(monkeypatch, measurements=None):
    jobs, calls = {}, []
    def call(self, server, executor, action, payload):
        calls.append(action)
        if action == "probe":
            return {**executor["probe"], **{k: executor[k] for k in ("machine_identity", "node_identity", "root")}}
        operation = payload["operation_id"]
        if action == "lookup":
            return jobs.get(operation)
        if action == "submit":
            assert operation not in jobs
            req = payload["request"]
            assert req["action"] == "calibrate"
            candidate = req["candidate"]
            samples = {k: [4096] * len(req["gpu_ids"]) for k in ("before_start", "loaded", "warmed", "generated")}
            result = {"passed": True, "cleanup_confirmed": True, "capacity_verified": False,
                      "node_operation_id": operation, "node_request_sha256": digest(req),
                      "task_id": req["task_id"], "candidate_digest": candidate["digest"], "boot_id": req["boot_id"],
                      "model_manifest_sha256": candidate["model_manifest_digest"], "image_digest": candidate["image_digest"],
                      "machine_identity": req["machine_identity"], "gpu_ids": req["gpu_ids"], "container_id": "c" * 64,
                      "workload": req["workload"], "observations": {"device_free_mib": samples,
                          "output_token_sha256": [digest(index) for index in range(req["workload"]["concurrency"])]}}
            result.update(measurements(req, result) if measurements else {"rank_evidence": None, "memory_trace": None, "pool_evidence": None})
            jobs[operation] = {"operation_id": operation, "request": req, "request_digest": digest(req), "result": result,
                               "status": "completed", "boot_id": req["boot_id"]}
        if action in {"submit", "status", "recover_calibration"}:
            return jobs[operation]
        pytest.fail(f"Unexpected node action {action}")
    monkeypatch.setattr(FleetTransport, "call", call)
    return calls


@pytest.fixture
def calibration_node(monkeypatch):
    return install_calibration_node(monkeypatch)


def measured_traces(req, result):
    from tests.test_remote_fleet_lifecycle import calibration_rank_evidence

    ids, uuids = req["gpu_ids"], req["gpu_uuids"]
    operation, container = result["node_operation_id"], result["container_id"]
    samples = [[100, 110, [1900 + i for i in range(len(ids))]], [850, 860, [2300 + i for i in range(len(ids))]],
               [2500, 2510, None], [3900, 3910, [2400 + i for i in range(len(ids))]]]
    memory = {"source": "mthreads-gmi", "operation_id": operation, "container_id": container,
              "gpu_ids": ids, "gpu_uuids": uuids, "time_namespace": "time:[18]", "interval_ms": 500,
              "elapsed_ns": 5_000_000_000, "windows_ns": {"loaded": [0, 1_400_000_000], "warmed": [2_000_000_000, 3_000_000_000],
                                                          "generated": [3_500_000_000, 4_500_000_000]},
              "samples": [[start * 1_000_000, end * 1_000_000, used] for start, end, used in samples]}
    return {"rank_evidence": calibration_rank_evidence(ids, uuids, container_id=container, operation_id=operation),
            "memory_trace": memory, "pool_evidence": None}


def eligible_calibration_traces(req, result):
    from tests.test_remote_fleet_lifecycle import calibration_pool_evidence

    traces = measured_traces(req, result)
    ranks, memory = traces["rank_evidence"], traces["memory_trace"]
    memory["source"] = "mthreads-gmi" if ranks["platform"] == "musa" else "nvidia-smi"
    totals = list(map(int, req["gpu_total_mib"]))
    count = len(totals)
    resident = 7168 // count
    initial = [min(total, 8400 if count > 1 else 29500) for total in totals]
    available = {phase: [free - resident - overhead for free in initial]
                 for phase, overhead in (("loaded", 0), ("warmed", 64), ("generated", 128))}
    memory["samples"] = [[start * 1_000_000, (start + 10) * 1_000_000,
                          [total - free for total, free in zip(totals, available[phase], strict=True)]]
                         for start, phase in ((100, "loaded"), (850, "loaded"), (2500, "warmed"), (3900, "generated"))]
    for snapshot in ranks["samples"].values():
        for pid in snapshot["processes"]:
            pid["memory_mib"] = {uid: resident for uid in pid["memory_mib"]}
    return {**traces, "pool_evidence": calibration_pool_evidence(ranks),
            "observations": {**result["observations"], "device_free_mib": {"before_start": initial, **available}}}


@pytest.fixture
def measured_calibration_node(monkeypatch):
    return install_calibration_node(monkeypatch, measured_traces)


def allocator_checkpoints(req, result, tmp_path, reserve_peaks=None):
    from pilot_infra import fleet_worker

    profile = req.get("allocator_profile")
    assert req["calibration_schema"] == (5 if profile else 6)
    assert json.loads(fleet_worker.node_engine_command({**req, "action": "calibrate"}, result["node_operation_id"], None)[-1])[-1] == (profile or "cuda_native_allocator")
    traces = eligible_calibration_traces(req, result)
    ranks, trace = traces["rank_evidence"], traces["memory_trace"]
    origin = 7_000_000_000
    checkpoints = {phase: [] for phase in fleet_worker.CALIBRATION_PHASES}

    def capture_rank(marker):
        seq = iter(checkpoints)
        phase_file = tmp_path / ("phase-" + str(marker["rank"]))
        def select_phase(timeout):
            phase_file.write_text(next(seq))
            return False
        def snapshot(device):
            assert device == marker["local_gpu"]
            return {"allocated_bytes.all.current": 90, "allocated_bytes.all.peak": 100,
                    "reserved_bytes.all.current": 180, "reserved_bytes.all.peak": reserve_peaks[device] if reserve_peaks else 400 + device}
        def capture(name, reading):
            phase = reading["phase"]
            assert name == "pilot-allocator-" + result["node_operation_id"] + "-" + phase
            data = json.dumps(reading, sort_keys=True, separators=(",", ":")).encode()
            files = checkpoints[phase]
            files.append({"reading": reading, "file": {"host_pid": 3600 + marker["rank"], "dev": 1, "seals": 15,
                          "ino": 1000 + marker["rank"] * 3 + list(checkpoints).index(phase),
                          "size": len(data), "sha256": hashlib.sha256(data).hexdigest()}})
            return 7
        program = {"__name__": "calibration"}
        exec(fleet_worker.CALIBRATION_RUNNER, program)
        program.update(Path=lambda _: phase_file, sealed_reading=capture,
                       os=SimpleNamespace(readlink=lambda _: trace["time_namespace"]),
                       time=SimpleNamespace(monotonic_ns=lambda: origin + trace["windows_ns"][phase_file.read_text()][1] + 10000))
        program["allocator_checkpoints"](marker, SimpleNamespace(memory_stats=snapshot), SimpleNamespace(wait=select_phase), [], profile)
    for marker in reversed(ranks["markers"]):
        capture_rank(marker)
    return {**traces, "allocator_evidence": {"clock_origin_ns": origin, "generated_residency": ranks["samples"]["warmed"],
                                              "checkpoints": checkpoints}, **({} if profile else {"accounting_evidence": None})}

@pytest.mark.parametrize("sglang,torch_release,musa_release", [
    ("0.5.17", "2.13.0", "2.13.0.post1"), ("0.0.0.dev15644+gba75c5389.d20261021", "2.9.0.post1", "2.9.0.post1")])
@pytest.mark.parametrize("defect", [None, "cuda_alias", "tensor_device", "torch_version", "musa_runtime", "torch_runtime", "sglang_version",
                                    "backend", "source", "uninitialized"])
def test_musa_allocator_requires_the_pinned_native_module_and_a_local_model_parameter(tmp_path, monkeypatch, defect, sglang, torch_release, musa_release):
    import importlib.metadata
    import sys

    from pilot_infra import fleet_worker

    versions = {"sglang": sglang, "torch_musa": musa_release, "torch": torch_release}
    profile = fleet_worker.musa_allocator_profile(versions)
    assert profile and not fleet_worker.musa_allocator_profile({**versions, "sglang": sglang + ".1"})
    assert not fleet_worker.musa_allocator_profile({**versions, "torch_musa": "2.9.0"})
    library = tmp_path / "memory.py"
    library.write_bytes(b"x" * (25020 if torch_release == "2.9.0.post1" else 43427))
    fixture_hash = hashlib.sha256(library.read_bytes()).hexdigest()
    memory = SimpleNamespace(__file__=str(library), get_allocator_backend=lambda:"async" if defect=="backend" else "native")
    musa = SimpleNamespace(current_device=lambda:0, is_initialized=lambda:defect!="uninitialized",
                           __version__="other" if defect=="musa_runtime" else profile.get("torch_musa_runtime", musa_release))
    torch = SimpleNamespace(musa=musa, __version__="other" if defect=="torch_runtime" else torch_release,
                            _C=SimpleNamespace(_get_privateuse1_backend_name=lambda:"musa"),
                            get_device_module=lambda name:object() if defect=="cuda_alias" else musa)
    model = SimpleNamespace(parameters=lambda:iter([SimpleNamespace(device=SimpleNamespace(type="musa", index=int(defect=="tensor_device")))]))
    scheduler = SimpleNamespace(tp_worker=SimpleNamespace(model_runner=SimpleNamespace(model=model)))
    monkeypatch.setitem(sys.modules, "torch_musa", musa)
    monkeypatch.setitem(sys.modules, "torch_musa.core", SimpleNamespace(memory=memory))
    monkeypatch.setattr(importlib.metadata, "version", lambda name:"other" if defect==name+"_version" else versions[name])
    monkeypatch.setattr(importlib.metadata, "distribution", lambda _:SimpleNamespace(locate_file=lambda _:library))
    program = {"__name__":"calibration"}
    exec(fleet_worker.CALIBRATION_RUNNER, program)
    option = {**profile, "memory_sha256":fixture_hash if defect!="source" else profile["memory_sha256"]}
    assert program["allocator_module"](option, torch, "musa", scheduler, 0) == ((memory, option) if defect is None else None)
    assert program["allocator_module"](option, torch, "cuda", scheduler, 0) is None


@pytest.mark.skipif(not os.environ.get("PILOT_TEST_MUSA29_SOURCE"), reason="The frozen MUSA 2.9 image sources are unavailable")
def test_musa29_release_forwards_each_native_allocator_counter_to_the_selected_device():
    import ast
    import collections
    from pathlib import Path

    from pilot_infra.fleet_worker import musa_allocator_profile

    profile = musa_allocator_profile({"sglang": "0.0.0.dev15644+gba75c5389.d20261021", "torch": "2.9.0.post1", "torch_musa": "2.9.0.post1"})
    data = (Path(os.environ["PILOT_TEST_MUSA29_SOURCE"]) / "torch_musa/core/memory.py").read_bytes()
    assert hashlib.sha256(data).hexdigest() == profile["memory_sha256"] and len(data) == 25020
    api = {"memory_stats", "memory_stats_as_nested_dict", "get_allocator_backend", "max_memory_allocated", "max_memory_reserved"}
    tree = ast.parse("from __future__ import annotations")
    tree.body.extend(n for n in ast.parse(data).body if isinstance(n, ast.FunctionDef) and n.name in api)
    stats = {"allocated_bytes": {"all": {"current": 10, "peak": 22}}, "reserved_bytes": {"all": {"current": 27, "peak": 31}}}
    calls = []
    def native_stats(device):
        calls.append(device)
        return stats
    native = SimpleNamespace(_musa_memoryStats=native_stats, _musa_getAllocatorBackend=lambda: "native")
    scope = {"collections": collections, "is_initialized": lambda: True, "torch_musa": SimpleNamespace(_MUSAC=native),
             "_get_musa_device_index": lambda device, optional: device}
    exec(compile(tree, "torch_musa/core/memory.py", "exec"), scope)
    assert scope["get_allocator_backend"]() == "native"
    assert scope["memory_stats"](1) == {f"{metric}.all.{key}": value for metric, groups in stats.items() for key, value in groups["all"].items()}
    assert scope["max_memory_allocated"](1) == 22 and scope["max_memory_reserved"](1) == 31 and calls == [1, 1, 1]



@pytest.mark.parametrize("platform,versions", [
    ("cuda", None), ("musa", ("2.13.0", "2.13.0.post1", "0.5.17")),
    ("musa", ("2.9.0.post1", "2.9.0.post1", "0.0.0.dev15644+gba75c5389.d20261021"))])
def test_allocator_readings_from_scoped_scheduler_reach_host_and_history(tmp_path, monkeypatch, platform, versions):
    from copy import deepcopy

    from pilot_infra.calibration_evidence import trace_observations

    domain, _, _, _, image, _ = test_deployment_advice.calibration_fleet(tmp_path, monkeypatch, [1, 3], platform=platform)
    if platform == "musa":
        with domain.registry.db() as db:
            db.execute("UPDATE fleet_assets SET data=json_set(data,'$.prepared.environment.packages.torch',?,"
                       "'$.prepared.environment.packages.torch_musa',?,'$.prepared.environment.packages.sglang',?) WHERE id=?", (*versions, image["id"]))
    query = {"model_asset": "model-0", "server_ids": ["node-0"], "context_length": 512, "concurrency": 1}
    template = test_deployment_advice.calibration_template(domain, **query)
    task = test_deployment_advice.activate_review_template(domain, "cuda-calibration", template)
    install_calibration_node(monkeypatch, lambda req, result: allocator_checkpoints(req, result, tmp_path))
    job = start(domain.infra, task)["task"]["state"]["active_job"]
    result = worker.run(domain.root, job)
    assert result.get("passed") and result["cleanup_confirmed"], result
    public = result["observations"]["rank_allocator_high_water"]
    assert public["source"] == f"torch_{platform}_native_allocator" and public["scope"] == "process_since_init_or_last_reset"
    profile = public.get("allocator")
    if platform == "musa":
        assert [profile[k] for k in ("torch", "torch_musa", "sglang")] == list(versions)
    assert [r["gpu_id"] for r in public["ranks"]] == [1, 3]
    assert [r["checkpoints"]["generated"]["reserved_peak_bytes"] for r in public["ranks"]] == [400, 401]
    assert "phase_memory_peaks" in result["missing_measurements"] and not result["capacity_verified"]
    measured = domain.readiness(query, owner=True)["deployment_advice"]["calibration"]["targets"][0]["calibration_observation"]
    assert measured["observations"]["rank_allocator_high_water"] == public
    assert "host_pid" not in json.dumps(measured) and "time_namespace" not in json.dumps(measured)
    assert "calibration_observation" not in domain.readiness(query, session_id="another-session")["deployment_advice"]["calibration"]["targets"][0]
    if versions and versions[0] == "2.9.0.post1":
        with domain.registry.db() as db:
            previous = db.execute("SELECT data FROM fleet_executors WHERE server_id='node-0'").fetchone()[0]
            db.execute("UPDATE fleet_executors SET data=json_set(data,'$.enabled',json('false')) WHERE server_id='node-0'")
        outcome = domain.infra.calibration_status(task["id"])["outcome"]
        archived_summary = domain.infra.evidence(domain.store.get(task["id"]), {"path": outcome["evidence"]}, summary=True)
        assert archived_summary["sha256"] == outcome["evidence_sha256"]
        assert archived_summary["result"]["observations"]["rank_allocator_high_water"] == public
        with domain.registry.db() as db:
            db.execute("UPDATE fleet_executors SET data=? WHERE server_id='node-0'", (previous,))
    path = domain.store.path(task["id"], f"jobs/{job}/result.json")
    archived = json.loads(path.read_text())
    raw = archived["measurement_evidence"]
    def verify(material):
        return trace_observations(material, result, raw["memory_trace"]["gpu_uuids"], platform, [32768, 32768], profile)
    assert verify({**raw, "allocator_evidence": None})["rank_allocator_high_water"] is None
    assert "rank_allocator_high_water" not in verify({k: v for k, v in raw.items() if k not in {"allocator_evidence", "accounting_evidence"}})
    for defect in ("wrong_pid", "missing_rank", "wrong_host_pid", "clock", "modified_stats", "seals", "duplicate_inode", "out_of_memory"):
        material = deepcopy(raw)
        source = material["allocator_evidence"]
        ranks = source["checkpoints"]["generated"]
        one, two = ranks
        reading, file = one["reading"], one["file"]
        if defect == "wrong_pid":
            source["generated_residency"]["processes"][0]["start_ticks"] += 1
        elif defect == "missing_rank":
            ranks.pop()
        elif defect == "wrong_host_pid":
            file["host_pid"] = two["file"]["host_pid"]
        elif defect == "clock":
            source["clock_origin_ns"] += 5_000_000_000
        elif defect == "modified_stats":
            reading["stats"]["allocated_bytes.all.peak"] += 1
        elif defect == "seals":
            file["seals"] = 0
        elif defect == "duplicate_inode":
            file["ino"] = two["file"]["ino"]
        else:
            reading["stats"]["reserved_bytes.all.peak"] = 32769 * 2**20
            data = json.dumps(reading, sort_keys=True, separators=(",", ":")).encode()
            file.update(size=len(data), sha256=hashlib.sha256(data).hexdigest())
        with pytest.raises(ValueError):
            verify(material)
    archived["observations"]["rank_allocator_high_water"]["ranks"][0]["checkpoints"]["loaded"]["allocated_peak_bytes"] += 1
    path.write_text(json.dumps(archived), encoding="utf-8")
    with domain.store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.result.evidence_sha256',?) WHERE id=?",
                   (hashlib.sha256(path.read_bytes()).hexdigest(), job))
    assert "calibration_observation" not in domain.readiness(query, owner=True)["deployment_advice"]["calibration"]["targets"][0]


@pytest.mark.parametrize('sensor', ['driver', 'allocator'])
@pytest.mark.pilot_scenario("resource_selection", workflow="process_memory_budget")
def test_calibrated_trial_budgets_the_verified_process_peak_on_each_physical_card(tmp_path, monkeypatch, sensor):
    from copy import deepcopy

    from pilot_infra.calibration_evidence import trace_observations
    from tests.test_remote_fleet_lifecycle import accounting_checkpoint

    domain, _, observation, _, _, resources = test_deployment_advice.calibration_fleet(tmp_path, monkeypatch, [1, 3], platform='cuda')
    query = {'model_asset': 'model-0', 'server_ids': ['node-0'], 'context_length': 512, 'concurrency': 1}
    template = test_deployment_advice.calibration_template(domain, **query)
    task = test_deployment_advice.activate_review_template(domain, 'calibration-owner', template)
    peaks = [5800, 6123]
    def capture(request, result):
        reserve_peaks = [mib * 2**20 - 1 for mib in peaks] if sensor == 'allocator' else None
        traces = allocator_checkpoints(request, result, tmp_path, reserve_peaks)
        if sensor == 'driver':
            ranks, windows = traces['rank_evidence'], traces['memory_trace']['windows_ns']
            windows['loaded'][0] = 100
            traces['accounting_evidence'] = {'source': 'nvidia_smi_accounting', 'container_id': result['container_id'],
                'before_start': {'elapsed_ns': 50, 'devices': [[uid, 'Enabled'] for uid in request['gpu_uuids']]},
                'operation_id': result['node_operation_id'], 'checkpoints': {
                    phase: accounting_checkpoint(monkeypatch, ranks['samples']['warmed' if phase == 'generated' else phase], request['gpu_uuids'],
                                                 6_000_000_000, window[1], [value + index - 2 for value in peaks])
                    for index, (phase, window) in enumerate(windows.items())}}
        return traces
    calls = install_calibration_node(monkeypatch, capture)
    job = start(domain.infra, task)['task']['state']['active_job']
    settled = worker.run(domain.root, job)
    assert settled['passed'] and settled['cleanup_confirmed'] and not settled['capacity_verified'], settled
    assert 'phase_memory_peaks' in settled['missing_measurements']
    assert ('rank_driver_high_water' in settled['missing_measurements']) == (sensor == 'allocator')
    advice = domain.readiness(query, owner=True)['deployment_advice']
    target = advice['calibration']['targets'][0]
    result = target['calibration_observation']
    floors = [value + 2048 for value in peaks]
    assert result['observations']['rank_driver_high_water'] == settled['observations']['rank_driver_high_water']
    assert advice['preferred']['required_free_mib'] == floors
    trial = test_deployment_advice.activate_review_template(domain, 'trial-owner', advice['preferred']['proposal_template'])
    trial = start(domain.infra, trial)['task']
    grant = resources.check_task(trial, 'launch', None)
    executor = domain.assets.executor('node-0')
    assert resources.trial_launch_devices(trial, grant, observation, executor)['min_free_mib'] == floors
    live = deepcopy(observation)
    next(gpu for gpu in live['gpus'] if gpu['index'] == 3)['free_mib'] = floors[1] - 1
    with pytest.raises(ValueError):
        resources.trial_launch_devices(trial, grant, live, executor)
    assert calls.count('submit') == 1
    if sensor != 'driver':
        return
    observed = result['observations']['rank_driver_high_water']
    assert [r['gpu_id'] for r in observed['ranks']] == [1, 3]
    assert [r['checkpoints']['generated']['max_used_mib'] for r in observed['ranks']] == peaks
    assert 'host_pid' not in json.dumps(result)
    path = domain.store.path(task['id'], f'jobs/{job}/result.json')
    archive = json.loads(path.read_bytes())
    raw = archive['measurement_evidence']
    assert '9999' not in json.dumps(raw['accounting_evidence'])
    for defect in ('schema', 'late_baseline', 'incomplete_baseline', 'window', 'pid', 'generation', 'disabled', 'partition', 'virtual', 'architecture', 'exited', 'duplicate', 'reset', 'capacity', 'unit'):
        changed = deepcopy(raw)
        evidence = changed['accounting_evidence']
        checkpoint = evidence['checkpoints']['generated']
        row = checkpoint['devices'][0]
        if defect == 'schema':
            evidence['container_id'] = 'd' * 64
        elif defect == 'late_baseline':
            evidence['before_start']['elapsed_ns'] = 101
        elif defect == 'incomplete_baseline':
            evidence['before_start']['devices'].pop()
        elif defect == 'window':
            checkpoint['start_ns'] = 0
        elif defect == 'generation':
            row['after']['start_ticks'] += 1
        elif defect == 'duplicate':
            checkpoint['devices'][1] = row
        else:
            key, value = {'pid': ('accounted_pid', '9999'), 'disabled': ('accounting_mode', 'Disabled'), 'partition': ('mig', 'Enabled'),
                          'virtual': ('virtualization', 'VGPU'), 'architecture': ('architecture', 'Kepler'), 'exited': ('is_running', '0'),
                          'reset': ('max_memory_usage', '4096 MiB'), 'capacity': ('max_memory_usage', '65536 MiB'), 'unit': ('max_memory_usage', 'NaN')}[defect]
            row[key] = value
        with pytest.raises(ValueError):
            trace_observations(changed, archive, raw['memory_trace']['gpu_uuids'], 'cuda', [32768, 32768])
    archive['measurement_evidence'].pop('accounting_evidence')
    archive['observations'].pop('rank_driver_high_water')
    path.write_text(json.dumps(archive), encoding='utf-8')
    with domain.store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.result.evidence_sha256',?) WHERE id=?", (hashlib.sha256(path.read_bytes()).hexdigest(), job))
    with pytest.raises(ValueError, match='校准'):
        resources.trial_launch_devices(trial, grant, observation, executor)


def start(service, task):
    return service.control(task["id"], "start", {"expected_revision": task["revision"], "request_id": "start-calibration"})


WEIGHT_LOADER_STDERR = """[TP0] Scheduler hit an exception: Traceback (most recent call last):
  File "/opt/sglang/srt/models/qwen3_5.py", line 99, in load_weights
    for name, weight in weights:
  File "/opt/sglang/srt/model_loader/weight_utils.py", line 700, in buffered_multi_thread_safetensors_weights_iterator
    future = executor.submit(_load_file, st_file)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/lib/python3.11/concurrent/futures/thread.py", line 176, in submit
    self._adjust_thread_count()
  File "/usr/lib/python3.11/concurrent/futures/thread.py", line 199, in _adjust_thread_count
    t.start()
  File "/usr/lib/python3.11/threading.py", line 950, in start
    _start_new_thread(self._bootstrap, ())
RuntimeError: can't start new thread
"""


TP_STREAM_STDERR = """[TP2] Scheduler hit an exception: Traceback (most recent call last):
  File "/app/sglang/srt/distributed/parallel_state.py", line 15, in initialize_model_parallel
    _TP = init_model_parallel_group(
  File "/app/sglang/srt/distributed/parallel_state.py", line 11, in init_model_parallel_group
    return GroupCoordinator(
  File "/app/sglang/srt/distributed/parallel_state.py", line 8, in __init__
    self.pynccl_comm = PyNcclCommunicator(
  File "/app/sglang/srt/distributed/device_communicators/pynccl.py", line 5, in __init__
    warmup_stream = torch.cuda.Stream()
  File "/runtime/torch_musa/core/stream.py", line 4, in __new__
    return super(Stream, cls).__new__(cls, priority=priority, **kwargs)
RuntimeError: Resource temporarily unavailable
"""


LINKER_OUTPUT = """FAILED: [code=254] /build/scratch.musa.o
/tools/bin/mcc -O3 -c /src/scratch.mu -o /build/scratch.musa.o
terminate called after throwing an instance of 'std::system_error'
  what():  Resource temporarily unavailable
Stack dump without symbol names (use the matching toolchain):
/tools/bin/lld(+0x1234)[0xaabb]
/lib/libstdc++.so.6(+0xda40)[0xccdd]
clang-14: error: unable to execute command: Aborted (core dumped)
clang-14: error: mtgpu-link command failed due to signal (use -v to see invocation)
ninja: build stopped: subcommand failed.
"""


def log_tail(text):
    data = text.encode()
    return {"tail_bytes": len(data), "tail_b64": base64.b64encode(data).decode(), "limited": False}


@pytest.mark.parametrize(("before", "after"), [
    ("_TP = ", "_DP = "), ("init_model_parallel_group", "init_tensor_model_parallel"),
    ("/app/sglang/srt/distributed/device_communicators", "/other/sglang/srt/distributed/device_communicators"),
    ("self.pynccl_comm = PyNcclCommunicator(", "self.other = OtherCommunicator("),
    ("torch.cuda.Stream()", "torch.cuda.synchronize()"), ("torch_musa/core/stream.py", "torch/cuda/streams.py"),
    ("  File \"/runtime/", "[rank3]:   File \"/runtime/"), ("  File \"/runtime/", "Traceback (most recent call last):\n  File \"/runtime/"),
    ("Resource temporarily unavailable", "CUDA out of memory"), ("Traceback (most recent call last):", "partial stack"),
])
def test_tp_stream_failure_requires_the_same_group_communicator_and_device_traceback(before, after):
    from pilot_infra.calibration_evidence import musa_tp_stream_trace

    assert musa_tp_stream_trace(TP_STREAM_STDERR)
    assert not musa_tp_stream_trace(TP_STREAM_STDERR.replace(before, after))


def calibration_failure_archive(binding):
    message = "ModuleNotFoundError: private_module_name\n令牌 secret diagnostic marker".encode()
    return {"task_id": binding["task_id"], "node_operation_id": binding["operation_id"], "node_request_sha256": binding["request_sha256"],
            "candidate_digest": binding["candidate_digest"], "machine_identity": binding["scope"]["machine_identity"],
            "boot_id": binding["scope"]["boot_id"], "container_id": "c" * 64, "started_at": "2026-01-01T00:00:00Z",
            "container_state": "exited", "exit_code": 1, "oom_killed": False,
            "stdout": {"tail_bytes": 0, "tail_b64": "", "limited": False},
            "stderr": {"tail_bytes": len(message), "tail_b64": base64.b64encode(message).decode(), "limited": False}}


@pytest.mark.parametrize(("mode", "reviewable_calibration"), [
    pytest.param(mode, [0], id=mode) for mode in ("captured", "missing", "offline", "changed_digest", "wrong_machine",
                                                  "unknown_recovery", "transport_timeout", "weight_loader", "musa_linker", "tp_stream")
] + [pytest.param("tp_stream", [3, 1], id="tp_stream_tp2")], indirect=["reviewable_calibration"])
def test_calibration_failure_archive_is_private_bound_and_independent_of_cleanup(calibration, calibration_node, monkeypatch, mode):
    domain, session, task, _ = calibration
    service, tid = domain.infra, task["id"]
    job = start(service, task)["task"]["state"]["active_job"]
    original, pulls = FleetTransport.call, []
    reconnecting = mode in {"unknown_recovery", "transport_timeout"}
    probe_disconnected = False

    def fail(transport, server, executor, action, payload):
        if probe_disconnected and action == "probe":
            raise ConnectionResetError("private route detail")
        row = original(transport, server, executor, action, payload)
        if action not in {"status", "recover_calibration"}:
            return row
        if action == "recover_calibration" and reconnecting:
            if mode == "transport_timeout":
                raise TimeoutError("private route detail")
            raise OSError("fixture node unavailable")
        binding = service.store.operation(job)["data"]["calibration_binding"]
        archive = calibration_failure_archive(binding)
        if mode == "wrong_machine":
            archive["machine_identity"] = "different-machine"
        if mode == "weight_loader":
            archive.update(exit_code=247, stderr=log_tail(WEIGHT_LOADER_STDERR))
        if mode == "musa_linker":
            archive.update(exit_code=247, stdout=log_tail(LINKER_OUTPUT))
        if mode == "tp_stream":
            archive.update(exit_code=247, stderr=log_tail(TP_STREAM_STDERR))
        if mode in {"musa_linker", "weight_loader", "tp_stream"}:
            container = archive["container_id"]
            pid_source = "pids.events.local" if mode == "musa_linker" else "pids.events"
            archive["cgroup_window"] = {
                "binding": {"container_id": container, "started_at": archive["started_at"], "path": "/docker/" + container,
                            "init_pid": 2, "init_start_ticks": 3, "device": 4, "inode": 5},
                "labels": {"pilot.node.root": digest(binding["scope"]["root"]), "pilot.infra.task": tid,
                           "pilot.infra.launch": binding["operation_id"], "pilot.infra.candidate": binding["candidate_digest"]},
                "boot_id": binding["scope"]["boot_id"], "sample_count": 3,
                "first": {"observed_at": 10, "counters": {pid_source: {"max": 2}, "memory.events.local": {"oom_kill": 0}}},
                "latest": {"observed_at": 15, "counters": {pid_source: {"max": 4}, "memory.events.local": {"oom_kill": 0}}},
            }
        if mode == "unknown_recovery":
            archive.update(container_state="dead", exit_code=137, oom_killed=True)
            tail = ("测" * 5462).encode()[-16384:]
            archive["stdout"] = {"tail_bytes": 16384, "tail_b64": base64.b64encode(tail).decode(), "limited": True}
        reply = {**row, "status": "failed", "cleanup_confirmed": True, "error": "secret diagnostic marker"}
        if mode != "missing":
            reply["failure_log"] = {"status": "captured", "sha256": digest(archive)}
        if payload.get("include_failure_log"):
            pulls.append(payload)
            if mode == "offline":
                raise OSError("secret diagnostic marker")
            if mode == "changed_digest":
                archive["exit_code"] = 99
                reply["failure_log"]["sha256"] = digest(archive)
            reply["failure_archive"] = archive
        return reply

    monkeypatch.setattr(FleetTransport, "call", fail)
    result = worker.run(domain.root, job)
    if reconnecting:
        assert result["cleanup_confirmed"] is False and service.store.operation(job)["status"] == "unknown"
        assert "secret diagnostic marker" not in json.dumps(result)
        if mode == "transport_timeout":
            first = service.calibration_status(tid)["recovery_check"]
            assert first["reason"] == "timeout" and first["action"] == "recover_calibration" and first["job_id"] == job
            probe_disconnected = True
            review = service.dispatch("view", session, "owner", {})
            with pytest.raises(worker.CalibrationConnectionError, match="原校准节点连接中断"):
                service.control(tid, "recover", {"expected_revision": review["task"]["revision"], "request_id": "recheck-original-node"})
            second = service.calibration_status(tid)["recovery_check"]
            assert second["action"] == "probe" and second["reason"] == "connection_lost" and second["checked_at"] >= first["checked_at"]
            assert "private route detail" not in json.dumps(second)
            with service.store.db() as db:
                assert db.execute("SELECT 1 FROM locks WHERE task_id=?", (tid,)).fetchone()
            probe_disconnected = False
        reconnecting = False
        review = service.dispatch("view", session, "owner", {})
        service.control(tid, "recover", {"expected_revision": review["task"]["revision"], "request_id": "retry-original-log"})
    assert service.store.operation(job)["status"] == "failed" and calibration_node.count("submit") == 1
    assert len(pulls) == (0 if mode == "missing" else 1)
    status = service.calibration_status(tid)
    assert "recovery_check" not in status
    outcome = status["outcome"]
    assert outcome["cleanup_confirmed"] is True and not outcome["capacity_verified"]
    summary = outcome["failure_log"]
    assert ("stream_comparison" in summary) == (mode == "tp_stream" and len(task["plan"]["gpu_ids"]) > 1)
    path = service.store.path(tid, f"jobs/{job}/calibration-failure.json")
    with service.store.db() as db:
        assert not db.execute("SELECT 1 FROM locks WHERE task_id=?", (tid,)).fetchone()
    for endpoint in ("evidence", "evidence-download"):
        with pytest.raises(ValueError, match="registered evidence"):
            service.dispatch(endpoint, session, "owner", {"path": f"jobs/{job}/calibration-failure.json"})
    if mode in {"captured", "unknown_recovery", "transport_timeout", "weight_loader", "musa_linker", "tp_stream"}:
        archive = json.loads(path.read_bytes())
        assert summary["sha256"] == digest(archive) and summary["status"] == "captured"
        if mode in {"captured", "transport_timeout"}:
            assert summary["failure_layer"] == "dependency_import" and summary["container_state"] == "exited"
            assert summary["exit_code"] == 1 and summary["oom_killed"] is False
        elif mode == "unknown_recovery":
            assert summary["failure_layer"] == "container_oom" and summary["container_state"] == "dead"
            assert summary["exit_code"] == 137 and summary["oom_killed"] is True and summary["stdout"]["limited"] is True
        else:
            from pilot_infra.calibration_evidence import verified_weight_loader_failure

            def proof():
                with service.store.db() as db:
                    return verified_weight_loader_failure(service.store, db, tid, service.store.get(tid)["state"])

            old_layer = "compilation" if mode == "musa_linker" else "unclassified"
            finding = {"weight_loader": "weight_loader_thread_creation", "musa_linker": "musa_linker_resource_unavailable",
                       "tp_stream": "musa_tp_stream_resource_unavailable"}[mode]
            assert summary["failure_layer"] == finding and summary["exit_code"] == 247
            if mode == "tp_stream":
                assert summary["next_check"] == "inspect_device_stream_and_pid_events"
            if "stream_comparison" in summary:
                from pilot_infra.calibration_evidence import verify_calibration_outcome
                from pilot_infra.localization import english_catalog

                comparison = summary["stream_comparison"]
                assert comparison["tp_ranks"] == len(task["plan"]["gpu_ids"]) == 2
                assert all(term in comparison["procedure"] for term in ("Gloo", "直接创建 MUSA 流", "原 TP 通信器", "无需加载权重"))
                assert all(term in comparison["interpretation"] for term in ("宿主线程", "cgroup", "证据不足或未复现", "未知"))
                assert "warmup stream" in english_catalog()[comparison["procedure"]]
                assert "root cause unknown" in english_catalog()[comparison["interpretation"]]

                with service.store.db() as db:
                    changed = {**task["plan"], "gpu_ids": [0, 1, 2, 3]}
                    diagnostic = verify_calibration_outcome(service.store, db, tid, service.store.get(tid)["state"], plan=changed)
                    assert diagnostic["failure_layer"] == finding and "stream_comparison" not in diagnostic
            expected = {"task_id": tid, "job_id": job, "evidence_sha256": outcome["evidence_sha256"], "failure_log_sha256": summary["sha256"]}
            assert proof() == (expected if mode == "weight_loader" else None)
            original = service.store.path(tid, f"jobs/{job}/result.json")
            material = json.loads(original.read_bytes())
            assert "stream_comparison" not in material["failure_log"]
            material["failure_log"]["failure_layer"] = old_layer
            material["failure_log"].pop("next_check", None)
            material["failure_log"].pop("pid_limit_window", None)
            original.write_text(json.dumps(material), encoding="utf-8")
            expected["evidence_sha256"] = hashlib.sha256(original.read_bytes()).hexdigest()
            archived = json.dumps(material["failure_log"])
            with service.store.db() as db:
                db.execute("UPDATE operations SET data=json_set(data,'$.result.failure_log',json(?),'$.result.evidence_sha256',?) WHERE id=?",
                           (archived, expected["evidence_sha256"], job))
                db.execute("UPDATE tasks SET state=json_set(state,'$.outcome.failure_log',json(?),'$.outcome.evidence_sha256',?) WHERE id=?",
                           (archived, expected["evidence_sha256"], tid))
            assert service.calibration_status(tid)["outcome"]["failure_log"] == summary
            view = service.dispatch("view", session, "owner", {})
            assert view["task"]["state"]["outcome"]["failure_log"] == summary
            if mode == "musa_linker":
                assert summary["next_check"] == "inspect_linker_threads_and_cgroup_events"
                assert summary["cgroup_events"] == {"sample_count": 3, "pids.events.local.max": 2, "memory.events.local.oom_kill": 0}
                assert not {"start", "resume", "recover"}.intersection(view["actions"])
                assert "pid_limit_window" not in summary
            else:
                assert summary["pid_limit_window"] == {"counter": "pids.events.max", "first": 2, "last": 4,
                                                       "first_at": 10, "last_at": 15, "sample_count": 3}
                assert "pids.events.local.max" not in summary["cgroup_events"]
                event = next(e for e in view["events"] if e["kind"] == "job_settled")
                assert event["data"]["result"]["failure_log"]["pid_limit_window"] == summary["pid_limit_window"]
            assert service.store.get(tid)["state"]["outcome"]["failure_log"] == material["failure_log"]
            assert hashlib.sha256(original.read_bytes()).hexdigest() == expected["evidence_sha256"]
            assert proof() == (expected if mode == "weight_loader" else None)
        if os.name == "posix":
            assert not path.stat().st_mode & 0o077
        view = service.dispatch("view", session, "owner", {})
        agent = service.call_tool("status", session, "infra-lead", {})
        assert agent["task"]["state"]["outcome"]["failure_log"] == summary
        public = json.dumps([result, outcome, view, agent, json.loads(service.store.path(tid, f"jobs/{job}/result.json").read_bytes())])
        assert "secret diagnostic marker" not in public and archive["stderr"]["tail_b64"] not in public and "tail_b64" not in public
        archive["exit_code"] = 99
        path.write_text(json.dumps(archive), encoding="utf-8")
        if mode == "weight_loader":
            assert proof() is None
        assert service.calibration_status(tid)["outcome"]["failure_log"] == {"status": "unavailable"}
        assert service.dispatch("view", session, "owner", {})["task"]["state"]["outcome"]["failure_log"] == {"status": "unavailable"}
        path.unlink()
        assert service.calibration_status(tid)["outcome"]["cleanup_confirmed"] is True
    else:
        assert summary == {"status": "unavailable"} and not path.exists()


@pytest.mark.parametrize("case", ["exact", "optional_import", "ranked", "stdout_only", "split_streams", "other_trace", "other_rank",
                                  "other_loader", "other_function", "other_pool", "other_threading", "no_submit", "quoted_submit", "no_header",
                                  "different_error", "running", "exit_zero", "oom", "device_oom"])
def test_weight_loader_failure_classifies_only_bound_stderr_traceback(case):
    from pilot_infra.calibration_evidence import failure_log_summary

    binding = {"task_id": "a" * 32, "operation_id": "b" * 32, "request_sha256": "c" * 64, "candidate_digest": "d" * 64,
               "scope": {"machine_identity": "host", "boot_id": "boot"}}
    archive = calibration_failure_archive(binding)
    source = WEIGHT_LOADER_STDERR
    thread = '  File "/usr/lib/python3.11/concurrent/futures/thread.py"'
    if case == "optional_import":
        source = "Warning: optional import skipped. ImportError: optional model plugin\n" + source
    elif case == "ranked":
        source = "\n".join("[rank0]: " + line for line in source.splitlines())
    elif case == "stdout_only":
        archive["stdout"], source = log_tail(source), "RuntimeError: can't start new thread"
    elif case == "split_streams":
        first, _, last = source.partition(thread)
        archive["stdout"], source = log_tail(first), thread + last
    elif case == "other_trace":
        source = source.replace(thread, "Traceback (most recent call last):\n" + thread, 1)
    elif case == "other_rank":
        source = source.replace(thread, "[rank1]: " + thread, 1)
    elif case == "running":
        archive.update(container_state="running", exit_code=None)
    elif case == "exit_zero":
        archive["exit_code"] = 0
    elif case == "oom":
        archive["oom_killed"] = True
    elif case == "device_oom":
        source += "torch.cuda.OutOfMemoryError: CUDA out of memory\n"
    else:
        substitutions = {"other_loader": ("/sglang/srt/", "/other/srt/"), "other_function": ("buffered_multi_thread_", "other_"),
                         "other_pool": ("/concurrent/futures/thread.py", "/thirdparty/concurrent/futures/thread.py"),
                         "other_threading": ("/usr/lib/python3.11/threading.py", "/src/threading.py"),
                         "no_submit": ("executor.submit(", "loader.submit("), "quoted_submit": ("executor.submit(_load_file, st_file)", '"executor.submit(...)"'),
                         "no_header": ("Traceback (most recent call last):", ""), "different_error": ("can't start new thread", "cannot schedule futures after shutdown")}
        if case in substitutions:
            source = source.replace(*substitutions[case])
    archive["stderr"] = log_tail(source)
    result = failure_log_summary(archive, binding, digest(archive))
    assert (result["failure_layer"] == "weight_loader_thread_creation") is (case in {"exact", "optional_import", "ranked"})


@pytest.mark.parametrize("case", ["stdout", "stderr", "other_compiler", "other_object", "other_language", "other_exception", "other_resource",
                                  "unrelated_process", "different_build", "interleaved_rank", "different_linker", "partial", "split_streams",
                                  "running", "clean_exit", "container_oom", "device_oom"])
def test_musa_linker_failure_requires_same_build_and_terminated_generation(case):
    from pilot_infra.calibration_evidence import failure_log_summary

    binding = {"task_id": "a" * 32, "operation_id": "b" * 32, "request_sha256": "c" * 64, "candidate_digest": "d" * 64,
               "scope": {"machine_identity": "host", "boot_id": "boot"}}
    archive = calibration_failure_archive(binding)
    changes = {"other_compiler": ("bin/mcc", "bin/c++"), "other_object": ("-o /build/scratch", "-o /build/other"),
               "other_language": (".mu -o", ".cpp -o"), "other_exception": ("std::system_error", "std::runtime_error"),
               "other_resource": ("Resource temporarily unavailable", "Permission denied"), "unrelated_process": ("/bin/lld(", "/bin/python("),
               "different_build": ("clang-14: error: unable", "ninja: Entering directory other\nclang-14: error: unable"),
               "interleaved_rank": ("clang-14: error: mtgpu", "[rank1]: clang-14: error: mtgpu"),
               "different_linker": ("mtgpu-link command", "ld command"), "partial": ("ninja: build stopped:", "warning: truncated:")}
    source = LINKER_OUTPUT.replace(*changes[case]) if case in changes else LINKER_OUTPUT
    if case == "split_streams":
        source, delimiter, other = source.partition("clang-14:")
        archive["stderr"] = log_tail(delimiter + other)
    if case == "running":
        archive.update(container_state="running", exit_code=None)
    if case == "clean_exit":
        archive["exit_code"] = 0
    if case == "container_oom":
        archive["oom_killed"] = True
    if case == "device_oom":
        archive["stderr"] = log_tail("torch.OutOfMemoryError: device out of memory")
    archive["stderr" if case == "stderr" else "stdout"] = log_tail(source)
    summary = failure_log_summary(archive, binding, digest(archive))
    if case in {"stdout", "stderr"}:
        assert summary["failure_layer"] == "musa_linker_resource_unavailable"
        assert summary["next_check"] == "inspect_linker_threads_and_cgroup_events"
    else:
        assert summary["failure_layer"] != "musa_linker_resource_unavailable" and "next_check" not in summary
    if case in {"device_oom", "container_oom"}:
        assert summary["failure_layer"] == ("capacity" if case == "device_oom" else "container_oom")


@pytest.mark.parametrize("defect", ["extra", "boot", "task", "candidate", "operation", "digest", "short_id", "blank_start", "large_code",
                                    "running_code", "bool_code", "oom_type", "invalid_base64", "bytes_mismatch", "excess_bytes", "false_limit", "invalid_utf8"])
def test_calibration_failure_log_rejects_malformed_scope_and_streams(defect):
    from pilot_infra.calibration_evidence import failure_log_summary

    binding = {"task_id": "a" * 32, "operation_id": "b" * 32, "request_sha256": "c" * 64, "candidate_digest": "d" * 64,
               "scope": {"machine_identity": "host", "boot_id": "boot"}}
    archive = calibration_failure_archive(binding)
    changes = {"extra": {"other": 1}, "boot": {"boot_id": "old"}, "task": {"task_id": "other"}, "candidate": {"candidate_digest": "other"},
               "operation": {"node_operation_id": "other"}, "digest": {"node_request_sha256": "other"}, "short_id": {"container_id": "id"},
               "blank_start": {"started_at": ""}, "large_code": {"exit_code": 256}, "running_code": {"container_state": "running"},
               "bool_code": {"exit_code": True}, "oom_type": {"oom_killed": 1}}
    if defect in changes:
        archive.update(changes[defect])
    else:
        archive["stderr"].update({"invalid_base64": {"tail_b64": "?" * len(archive["stderr"]["tail_b64"])}, "bytes_mismatch": {"tail_bytes": 0},
                                  "excess_bytes": {"tail_bytes": 16385}, "false_limit": {"limited": True},
                                  "invalid_utf8": {"tail_bytes": 1, "tail_b64": "/w=="}}[defect])
    with pytest.raises(ValueError):
        failure_log_summary(archive, binding, digest(archive))


@pytest.mark.parametrize("ending", ["completed", "failed", "not_started", "cancelled_before_start"])
def test_calibration_registration_retirement_rechecks_original_cleanup(calibration, calibration_node, ending):
    from pilot_infra.asset_service import AssetService
    from tests.test_fleet_assets import model_request, register_test_experiment

    domain, _, task, observation = calibration
    service, tid = domain.infra, task["id"]
    if ending == "cancelled_before_start":
        service.control(tid, "cancel", {"expected_revision": task["revision"], "request_id": "cancel-before-calibration"})
    else:
        job = start(service, task)["task"]["state"]["active_job"]
        if ending == "not_started":
            service.store.fail_worker_start(job, "spawn")
        else:
            if ending == "failed":
                observation["gpu_processes"] = [{"gpu_uuid": observation["gpus"][0]["uuid"], "pid": 4000}]
            assert worker.run(domain.root, job)["cleanup_confirmed"] is True
    fleet = AssetService(domain.root)
    model = task["plan"]["model_asset"]
    with fleet.registry.db() as db:
        db.execute("DELETE FROM fleet_assets WHERE id=?", (model,))
    original = register_test_experiment(fleet, "asset", {**model_request(task["plan"]["machine_id"]), "asset_id": model, "label": model})
    with pytest.raises(ValueError, match="授权仍然有效"):
        fleet.review_retirement(original)
    service.resources.revoke({"grant_id": task["plan"]["authorization_id"]})
    review = fleet.review_retirement(original)
    summary, = review["tasks"]
    assert summary["task_id"] == tid and summary["lease_status"] == "revoked"
    assert summary["job_count"] == (0 if ending == "cancelled_before_start" else 1)
    assert summary["kind"] == "capacity_calibration"
    assert summary["calibration_settlement"] == ("cleanup_confirmed" if ending in {"completed", "failed"} else "not_dispatched")
    confirmation = {**original, "consumer_review": review["consumer_review"]}
    if ending in {"completed", "failed"}:
        path = service.store.path(tid, f"jobs/{job}/result.json")
        contents = path.read_bytes()
        path.write_bytes(contents + b" ")
        with pytest.raises(ValueError, match="evidence_changed"):
            fleet.retire_registration(confirmation)
        path.write_bytes(contents)
        with service.store.db() as db:
            db.execute("UPDATE operations SET data=json_set(data,'$.result.cleanup_confirmed',json('false')) WHERE id=?", (job,))
        with pytest.raises(ValueError, match="evidence differs"):
            fleet.retire_registration(confirmation)
        with service.store.db() as db:
            db.execute("UPDATE operations SET data=json_set(data,'$.result.cleanup_confirmed',json('true')) WHERE id=?", (job,))
        with service.store.db() as db:
            db.execute("INSERT INTO operations VALUES('extra',?,'test','completed','{}')", (tid,))
        with pytest.raises(ValueError, match="一个原始校准"):
            fleet.retire_registration(confirmation)
        with service.store.db() as db:
            db.execute("DELETE FROM operations WHERE id='extra'")
    elif ending == "not_started":
        with service.store.db() as db:
            db.execute("UPDATE operations SET data=json_set(data,'$.pid',100) WHERE id=?", (job,))
        with pytest.raises(ValueError, match="dispatch differs"):
            fleet.retire_registration(confirmation)
        with service.store.db() as db:
            db.execute("UPDATE operations SET data=json_remove(data,'$.pid') WHERE id=?", (job,))
    else:
        with service.store.db() as db:
            db.execute("UPDATE tasks SET state=json_set(state,'$.cancel_requested',json('false')) WHERE id=?", (tid,))
        with pytest.raises(ValueError, match="提交前取消"):
            fleet.retire_registration(confirmation)
        with service.store.db() as db:
            db.execute("UPDATE tasks SET state=json_set(state,'$.cancel_requested',json('true')) WHERE id=?", (tid,))
    assert fleet.retire_registration(confirmation)["retired"]


@pytest.mark.parametrize("reviewable_calibration", [[3, 1]], indirect=True)
def test_calibration_recomputes_tp2_measurements_for_task_and_planner(calibration, measured_calibration_node):
    domain, session, task, _ = calibration
    assert task["plan"]["gpu_ids"] == [1, 3]
    job = start(domain.infra, task)["task"]["state"]["active_job"]
    result = worker.run(domain.root, job)
    assert result.get("passed"), result
    observed = result["observations"]
    assert observed["rank_device_mapping"] == [{"rank": 0, "gpu_id": 1}, {"rank": 1, "gpu_id": 3}]
    assert observed["phase_memory_samples"]["loaded"] == {
        "sample_count": 2, "failed_samples": 0, "max_gap_ms": 760, "sampled_max_used_mib": [2300, 2301], "window_ms": 1400}
    assert observed["phase_memory_samples"]["warmed"]["sampled_max_used_mib"] is None
    assert {"phase_memory_samples", "phase_memory_peaks"} <= set(result["missing_measurements"])
    assert result["capacity_verified"] is False
    view = domain.infra.dispatch("view", session, "owner", {})
    settled = next(e["data"] for e in view["events"] if e["kind"] == "job_settled")
    summary = domain.infra.call_tool("evidence", session, "infra-lead", {"path": settled["evidence"]})["result"]
    for data in (settled["result"], summary, domain.store.operation(job)["data"]["result"]):
        assert data["observations"] == observed and "measurement_evidence" not in data
    query = {"server_ids": ["node-0"], "model_asset": "model-0", "context_length": 512, "concurrency": 1}
    def recall():
        advice = domain.readiness(query, session_id=session)["deployment_advice"]
        assert advice["preferred"] is None
        return advice["calibration"]["targets"][0].get("calibration_observation")
    history = recall()
    assert history["observations"]["rank_device_mapping"] == observed["rank_device_mapping"]
    assert history["observations"]["phase_memory_samples"] == observed["phase_memory_samples"]
    assert "measurement_evidence" not in history
    path = domain.store.path(task["id"], settled["evidence"])
    original = json.loads(path.read_bytes())
    assert original["measurement_evidence"]["rank_evidence"] and original["measurement_evidence"]["memory_trace"]
    original["observations"]["phase_memory_samples"]["loaded"]["sampled_max_used_mib"][0] += 1
    path.write_text(json.dumps(original), encoding="utf-8")
    with domain.store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.result.evidence_sha256',?) WHERE id=?",
                   (hashlib.sha256(path.read_bytes()).hexdigest(), job))
    assert recall() is None and measured_calibration_node.count("submit") == 1


@pytest.mark.parametrize("defect", ["process_memory", "phase_sample", "outside_window", "platform"])
def test_calibration_refuses_measurements_outside_reviewed_hardware(calibration, monkeypatch, defect):
    domain, _, task, _ = calibration
    def invalid(req, result):
        traces = measured_traces(req, result)
        limit = int(req["gpu_total_mib"][0])
        if defect == "process_memory":
            traces["rank_evidence"]["samples"]["loaded"]["processes"][0]["memory_mib"][req["gpu_uuids"][0]] = limit + 1
        elif defect == "platform":
            traces["memory_trace"]["source"] = "nvidia-smi"
        else:
            sample = traces["memory_trace"]["samples"][-1]
            sample[2][0] = limit + 1
            if defect == "outside_window":
                sample[:2] = [4_800_000_000, 4_810_000_000]
        return traces
    calls = install_calibration_node(monkeypatch, invalid)
    job = start(domain.infra, task)["task"]["state"]["active_job"]
    result = worker.run(domain.root, job)
    assert not result["passed"] and result.get("capacity_verified") is not True
    assert "observations" not in result and calls.count("submit") == 1


@pytest.mark.parametrize("changed", ["derived", "file"])
def test_planning_rechecks_original_rank_pool_before_reusing_capacity(calibration, monkeypatch, changed):
    domain, session, task, _ = calibration
    def traces_with_helper(req, result):
        traces = eligible_calibration_traces(req, result)
        ranks = traces["rank_evidence"]
        ranks["method"] = "sglang_tp_residency_v2"
        for snapshot in ranks["samples"].values():
            helper = {**snapshot["init"], "pid": 4, "host_pid": 9000, "start_ticks": 238,
                      "memory_mib": dict.fromkeys(req["gpu_uuids"], 48)}
            snapshot.update(container_id=ranks["container_id"], markers_sha256=digest(ranks["markers"]), auxiliary_processes=[helper])
        return traces
    install_calibration_node(monkeypatch, traces_with_helper)
    job = start(domain.infra, task)["task"]["state"]["active_job"]
    result = worker.run(domain.root, job)
    assert result.get("passed"), result
    query = {"server_ids": ["node-0"], "model_asset": "model-0", "context_length": 512, "concurrency": 1}
    def recalled():
        target = domain.readiness(query, session_id=session)["deployment_advice"]["calibration"]["targets"][0]
        return target.get("calibration_observation")
    prior = recalled()
    pool = prior["observations"]["rank_state_pool"]
    assert pool == result["observations"]["rank_state_pool"] and len(pool) == 1
    assert pool[0]["slots"] == 127 and pool[0]["storage_bytes"] == 127795200
    assert prior["missing_measurements"] == ["phase_memory_peaks"] and prior["capacity_verified"] is False
    path = domain.store.path(task["id"], f"jobs/{job}/result.json")
    original = json.loads(path.read_bytes())
    if changed == "derived":
        original["observations"]["rank_state_pool"][0]["slots"] += 1
    else:
        original["measurement_evidence"]["pool_evidence"][0]["fd_samples"]["warmed"]["ino"] += 1
    path.write_text(json.dumps(original), encoding="utf-8")
    with domain.store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.result.evidence_sha256',?) WHERE id=?",
                   (hashlib.sha256(path.read_bytes()).hexdigest(), job))
    assert recalled() is None


@pytest.mark.parametrize("reason", ["inspection_denied", "visibility_absent", "visibility_duplicate", "visibility_limit", "visibility_invalid", "visibility_denied"])
def test_missing_rank_diagnostics_survive_review_and_original_receipt_checks(calibration, monkeypatch, reason):
    domain, session, task, _ = calibration
    diagnostic = {"expected_ranks": 1, "marker_count": 0, "markers_match": False, "checkpoints": {
        "loaded": {"reason": "scheduler_markers", "marker_count": 0, "residents": 3},
        "warmed": {"reason": reason, "residents": 3}}}
    calls = install_calibration_node(monkeypatch, lambda *_: {"rank_evidence": None, "pool_evidence": None,
                                                              "memory_trace": None, "rank_diagnostic": diagnostic})
    job = start(domain.infra, task)["task"]["state"]["active_job"]
    result = worker.run(domain.root, job)
    assert result.get("rank_diagnostic") == diagnostic and result["cleanup_confirmed"] and calls.count("submit") == 1
    query = {"server_ids": ["node-0"], "model_asset": "model-0", "context_length": 512, "concurrency": 1}
    def recalled():
        advice = domain.readiness(query, session_id=session)["deployment_advice"]
        assert advice["preferred"] is None
        return advice["calibration"]["targets"][0].get("calibration_observation")
    prior = recalled()
    assert prior["rank_diagnostic"] == diagnostic and prior["observations"]["rank_device_mapping"] is None
    path = domain.store.path(task["id"], f"jobs/{job}/result.json")
    original = json.loads(path.read_bytes())
    del original["rank_diagnostic"]
    path.write_text(json.dumps(original), encoding="utf-8")
    with domain.store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.result.evidence_sha256',?) WHERE id=?",
                   (hashlib.sha256(path.read_bytes()).hexdigest(), job))
    assert recalled() is None


def test_owner_start_runs_once_and_only_matching_readiness_recalls_evidence(calibration, calibration_node, capsys):
    import base64
    import gzip

    from pilot_host.business_cli import main

    domain, session, task, _ = calibration
    service = domain.infra
    with ThreadPoolExecutor(max_workers=2) as pool:
        starts = list(pool.map(lambda _: start(service, task)["task"], range(2)))
    job = starts[0]["state"]["active_job"]
    assert job and starts[1]["state"]["active_job"] == job
    assert len(service.store.operations(task["id"])) == 1
    with pytest.raises(ValueError, match="fixed Job"):
        service.call_tool("launch", session, "infra-lead", {"candidate_id": "c1"})
    result = worker.run(domain.root, job)
    assert result.get("passed") is True, result
    assert calibration_node.count("submit") == 1
    completed = service.dispatch("view", session, "owner", {})
    assert completed["task"]["state"]["status"] == "completed" and "resume" not in completed["actions"]
    assert completed["current_acceptance"]["current"] is False and completed["service_candidate"] is None
    report = service.dispatch("report", session, "owner", {})
    main(["--root", str(domain.root), "deployment", "calibration-status", "--task-id", task["id"]])
    assert json.loads(capsys.readouterr().out)["outcome"] == report
    evidence = service.call_tool("evidence", session, "infra-lead", {"path": report["evidence"]})
    assert report["job_id"] == job and report["cleanup_confirmed"] and report["capacity_verified"] is False
    assert evidence["sha256"] == report["evidence_sha256"]
    with service.store.db() as db:
        assert not db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone()
    query = {"server_ids": ["node-0"], "model_asset": "model-0", "context_length": 512, "concurrency": 1}
    def advice(session_id=None, owner=False):
        view = domain.readiness(query, owner=owner, session_id=session_id)["deployment_advice"]
        assert view["preferred"] is None
        return view["calibration"]["targets"][0].get("calibration_observation")
    summary = advice(owner=True)
    assert summary and summary["job_id"] == job and summary["observations"]["completed_sequences"] == 1
    assert {"phase_memory_peaks", "rank_device_mapping"} <= set(summary["missing_measurements"])
    assert advice(session) == summary and advice("other-root") is None
    assert not start(service, task)["task"]["state"]["active_job"]
    query["context_length"] = 1024
    assert advice(owner=True) is None
    query["context_length"] = 512
    path = service.store.path(task["id"], report["evidence"])
    reference = {"path": report["evidence"]}
    raw = service.dispatch("evidence", session, "owner", reference)
    export = service.dispatch("evidence-download", session, "owner", reference)
    data = gzip.decompress(base64.b64decode(export["data"]))
    assert data == path.read_bytes() and json.loads(data)["observations"] == evidence["result"]["observations"]
    assert hashlib.sha256(data).hexdigest() == raw["sha256"] == export["sha256"] == report["evidence_sha256"]
    path.write_text(json.dumps({**result, "capacity_verified": True}), encoding="utf-8")
    assert advice(owner=True) is None
    with pytest.raises(ValueError, match="evidence_changed"):
        service.dispatch("report", session, "owner", {})
    with pytest.raises(ValueError, match="evidence_changed"):
        service.call_tool("evidence", session, "infra-lead", reference)
    for endpoint in ("evidence", "evidence-download"):
        with pytest.raises(ValueError, match="evidence_changed"):
            service.dispatch(endpoint, session, "owner", reference)


def test_fresh_gpu_occupancy_after_start_prevents_node_submission(calibration, calibration_node):
    domain, _, task, observation = calibration
    job = start(domain.infra, task)["task"]["state"]["active_job"]
    observation["gpu_processes"] = [{"gpu_uuid": observation["gpus"][0]["uuid"], "pid": 4000}]
    result = worker.run(domain.root, job)
    assert not result["passed"] and result["cleanup_confirmed"] and "submit" not in calibration_node
    assert domain.infra.store.get(task["id"])["state"]["status"] == "failed"


def test_new_observation_invalidates_the_start_button(calibration):
    domain, session, _, _ = calibration
    domain.infra.resources.observe({"server_id": "node-0"})
    view = domain.infra.dispatch("view", session, "owner", {})
    assert "start" not in view["actions"] and not view["authority"]["valid"] and view["authority"]["reason"]


def test_host_dispatch_failure_retains_reviewable_original_job(calibration, monkeypatch):
    domain, session, task, _ = calibration
    service = domain.infra
    service.spawn_jobs = True
    def unavailable(*args, **kwargs):
        raise OSError("fixture unavailable")
    monkeypatch.setattr("pilot_infra.service.subprocess.Popen", unavailable)
    with pytest.raises(OSError, match="fixture unavailable"):
        start(service, task)
    report = service.dispatch("report", session, "owner", {})
    assert report["job_id"] and not report["passed"] and report["dispatch_state"] == "not_started"
    assert report["dispatch_stage"] == "spawn" and report["error"] and "evidence" not in report
    assert start(service, task)["task"]["state"]["outcome"] == report


def test_recovery_after_revocation_only_accepts_cleanup(calibration, calibration_node, monkeypatch):
    domain, session, task, _ = calibration
    service = domain.infra
    job = start(service, task)["task"]["state"]["active_job"]
    online = FleetTransport.call
    def disconnected(transport, server, executor, action, payload):
        if action in {"status", "recover_calibration"}:
            raise OSError("fixture disconnected")
        return online(transport, server, executor, action, payload)
    monkeypatch.setattr(FleetTransport, "call", disconnected)
    worker.run(domain.root, job)
    assert service.store.operation(job)["status"] == "unknown"
    service.resources.revoke({"grant_id": task["plan"]["authorization_id"]})
    monkeypatch.setattr(FleetTransport, "call", online)
    review = service.dispatch("view", session, "owner", {})
    recovered = service.control(task["id"], "recover", {"expected_revision": review["task"]["revision"],
                                                        "request_id": "recover-after-revoke"})
    report = recovered["task"]["state"]["outcome"]
    assert report["cleanup_confirmed"] and report["job_id"] == job and not report["passed"]
    assert service.store.operation(job)["status"] == "cancelled" and calibration_node.count("submit") == 1


def test_lost_host_worker_reconciles_original_job_without_replay(calibration, monkeypatch):
    domain, session, task, _ = calibration
    service = domain.infra
    job = start(service, task)["task"]["state"]["active_job"]
    service.store.reconcile_worker(job, missing=True)
    view = service.dispatch("view", session, "owner", {})
    assert "recover" in view["actions"] and "resume" not in view["actions"]
    with service.store.db() as db:
        assert db.execute("SELECT 1 FROM locks WHERE task_id=?", (task["id"],)).fetchone()
    original = worker.recover_calibration
    def unavailable(*args):
        raise ValueError("node unavailable")
    monkeypatch.setattr(worker, "recover_calibration", unavailable)
    control = {"expected_revision": view["task"]["revision"], "request_id": "recover-original"}
    with pytest.raises(ValueError, match="unavailable"):
        service.control(task["id"], "recover", control)
    assert service.store.operation(job)["status"] == "unknown"
    monkeypatch.setattr(worker, "recover_calibration", original)
    recovered = service.control(task["id"], "recover", control)["task"]["state"]
    assert recovered["status"] == "failed" and recovered["active_job"] is None
    assert recovered["outcome"]["job_id"] == job and recovered["outcome"]["cleanup_confirmed"]
    assert service.control(task["id"], "recover", control)["task"]["state"]["outcome"] == recovered["outcome"]
    assert len(service.store.operations(task["id"])) == 1


def test_process_start_id_tracks_the_lifetime_of_a_real_child():
    import os
    import subprocess
    import sys

    from repopilot.environment import process_running, process_start_id

    if os.name != "nt" and not sys.platform.startswith("linux"):
        pytest.skip("Native process creation identity is available on Windows and Linux")
    child = subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()"], stdin=subprocess.PIPE,
                             creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0)
    try:
        identity = process_start_id(child.pid)
        assert identity and process_running(child.pid, identity)
        assert not process_running(child.pid, "previous-process-at-the-same-pid")
    finally:
        child.communicate(input=b"", timeout=10)
    assert not process_running(child.pid, identity)


def test_reused_calibration_worker_and_recovery_pids_do_not_hold_the_job(calibration):
    import os
    import sys

    from repopilot.environment import process_start_id

    if os.name != "nt" and not sys.platform.startswith("linux"):
        pytest.skip("Native process creation identity is available on Windows and Linux")
    domain, _, task, _ = calibration
    service, store, pid = domain.infra, domain.store, os.getpid()
    job = start(service, task)["task"]["state"]["active_job"]
    store.record_worker(job, pid)
    live = process_start_id(pid)
    assert live and store.operation(job)["data"]["worker_start_id"] == live
    store.start_operation(job, worker_pid=pid)
    store.reconcile_worker(job, missing=True, expected_worker=("submitted", None, None))
    with store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.submitted_epoch',0) WHERE id=?", (job,))
    assert service.reconcile(task["id"])["state"]["status"] == "running"
    with store.db() as db:
        db.execute("UPDATE operations SET data=json_set(data,'$.worker_start_id','previous-worker',"
                   "'$.recovery_pid',?,'$.recovery_start_id','previous-owner') WHERE id=?", (pid, job))
    assert service.reconcile(task["id"])["state"]["status"] == "paused"
    with store.calibration_recovery(task["id"], job) as original:
        assert original["status"] == "unknown" and original["data"]["recovery_start_id"] == live
        with pytest.raises(ValueError, match="still running"), store.calibration_recovery(task["id"], job):
            pytest.fail("Two live recoveries claimed the original Job")
    after = store.operation(job)
    assert after["status"] == "unknown" and "recovery_pid" not in after["data"] and "recovery_start_id" not in after["data"]


def test_worker_launch_preserves_interpreter_and_native_process_identity(calibration):
    import sys
    import time

    import pydantic

    from pilot_infra.service import InfraService
    from repopilot.environment import process_running, process_start_id

    domain, _, task, _ = calibration
    service = domain.infra
    module = service.root / "src/pilot_infra"
    module.mkdir(parents=True)
    (module / "__init__.py").touch()
    (module / "worker.py").write_text(
        "import json, os, sys, time\n"
        "from pathlib import Path\n"
        "import pydantic\n"
        "root = Path(sys.argv[1])\n"
        "data = [os.getpid(), sys.executable, sys.prefix, pydantic.__version__, sys.argv[2]]\n"
        "pending = root / 'worker-pending.json'\n"
        "pending.write_text(json.dumps(data))\n"
        "pending.replace(root / 'worker-ready.json')\n"
        "deadline = time.monotonic() + 20\n"
        "while time.monotonic() < deadline and not (root / 'release-worker').exists(): time.sleep(0.05)\n",
        encoding="utf-8",
    )
    service.spawn_jobs = True
    job = start(service, task)["task"]["state"]["active_job"]
    fresh = InfraService(service.root)
    ready = service.root / "worker-ready.json"
    try:
        deadline = time.monotonic() + 12
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        pid, executable, prefix, version, job_id = json.loads(ready.read_bytes())
        saved = fresh.store.operation(job)["data"]
        assert (job_id, executable, prefix, version) == (job, sys.executable, sys.prefix, pydantic.__version__)
        assert saved["pid"] == pid and process_running(pid, saved["worker_start_id"])
        assert saved["worker_start_id"] == process_start_id(pid)
        fresh.store.start_operation(job, worker_pid=pid)
        fresh.store.record_worker(job, pid)
        assert fresh.store.operation(job)["data"]["worker_start_id"] == saved["worker_start_id"]
    finally:
        (service.root / "release-worker").touch()


def test_linux_process_identity_checks_boot_ticks_and_zombies(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from repopilot import environment

    boot, stat = tmp_path / "boot", tmp_path / "stat"
    files = {"/proc/sys/kernel/random/boot_id": boot, "/proc/41/stat": stat}
    monkeypatch.setattr(environment, "Path", files.__getitem__)
    monkeypatch.setattr(environment, "os", SimpleNamespace(name="posix"))
    monkeypatch.setattr(environment, "sys", SimpleNamespace(platform="linux"))
    boot.write_text("first-boot")
    row = "41 (worker (name)) " + " ".join(["S", *(["0"] * 18), "563", "0"])
    stat.write_text(row)
    first = environment.process_start_id(41)
    assert first == "linux:first-boot:563" and environment.process_running(41, first)
    boot.write_text("second-boot")
    assert not environment.process_running(41, first)
    boot.write_text("first-boot")
    stat.write_text(row.replace("563", "564"))
    assert not environment.process_running(41, first)
    stat.write_text(row.replace(" S ", " Z "))
    assert not environment.process_running(41, first)
