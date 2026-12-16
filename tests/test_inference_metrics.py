import json
import time
from copy import deepcopy
from types import SimpleNamespace
from uuid import UUID

import httpx
import pytest

from pilot_infra.inference_http import request
from pilot_infra.metrics import compare_measurements, summarize, target_assessment


@pytest.mark.parametrize("name,transport,checked", [("sglang", "ssh", True), ("vllm", "local", True), ("sglang", "ssh", False)])
def test_registered_engine_emits_benchmark_origin_from_the_checked_command(tmp_path, monkeypatch, name, transport, checked):
    from pilot_infra.engine import SGLangEngine
    from pilot_infra.remote_engine import RemoteEngine, timing_origin

    engine = object.__new__(RemoteEngine)
    engine.endpoint = lambda: "fixture"
    engine.registry = SimpleNamespace(root=tmp_path)
    engine.server = {"connection": {"transport": transport}}
    engine.model = {"id": "model"}
    engine.task = {"plan": {"gpu_ids": [0]}}
    engine.image = {"stack_recipe": {"engine": name}}
    engine.candidate = {"serving": {"context_length": 512, "mem_fraction_static": .65, "disable_cuda_graph": False, "attention_backend": "triton"}}
    monkeypatch.setattr(SGLangEngine, "test", lambda *args: {"identity": {"checks": {"command": checked}}, "limits": []})
    result = engine.test("adapter")
    assert result["limits"][-1].endswith(transport)
    if checked:
        assert result["measurement_origin"] == {**timing_origin(tmp_path, transport), "dtype": "bfloat16"}
    else:
        assert "measurement_origin" not in result


@pytest.mark.parametrize(("engines", "defect", "reason", "on_one_node"), [
    pytest.param(("sglang", "sglang"), None, None, False, marks=pytest.mark.pilot_scenario("resource_selection", workflow="measured_placement_archive")),
    pytest.param(("vllm", "vllm"), None, None, False, marks=pytest.mark.pilot_scenario("resource_selection", workflow="measured_placement_archive")),
    (("sglang", "vllm"), None, "engine_protocol_mismatch", False),
    (("sglang", "sglang"), "missing", "measurement_origin_missing", False),
    (("sglang", "sglang"), "client", "measurement_origin_mismatch", False),
    (("sglang", "sglang"), "route", "measurement_origin_mismatch", False),
    (("sglang", "sglang"), "warmup", "workload_mismatch", False),
    (("sglang", "sglang"), "machine", "device_mismatch", False),
    pytest.param(("vllm", "vllm"), None, None, True, marks=pytest.mark.pilot_scenario("resource_selection")),
    (("vllm", "vllm"), "client", "measurement_origin_mismatch", True),
    pytest.param(("vllm", "vllm"), "ranked", None, True, marks=pytest.mark.pilot_scenario("resource_selection")),
    (("vllm", "vllm"), "ranked-long", None, True),
    pytest.param(("vllm", "vllm"), "ranked-four", None, True, marks=pytest.mark.pilot_scenario("resource_selection")),
    (("vllm", "vllm"), "ranked-missing", "awaiting_tests", True),
    pytest.param(("vllm", "vllm"), "ranked-sites", None, False, marks=pytest.mark.pilot_scenario("resource_selection", workflow="measured_placement_archive")),
    (("vllm", "vllm"), "ranked-sites-missing", "awaiting_tests", False),
])
def test_measured_placements_use_one_client_and_engine_and_archive_exact_scope(tmp_path, monkeypatch, capsys, engines, defect, reason, on_one_node):
    from types import SimpleNamespace

    from pilot_infra import benchmark
    from pilot_infra.deployment_decision import LAYOUT_FIELDS, sources_verified
    from pilot_infra.engine import VLLMEngine
    from pilot_infra.remote_engine import timing_origin
    from pilot_infra.store import digest
    from tests.test_parallel_layout import image as parallel_image
    from tests.test_parallel_layout import record_layout_probe
    from tests.test_pd_runtime_recipe import make_plan_catalog

    domain, servers, observations, models, images = make_plan_catalog(tmp_path, monkeypatch)
    monkeypatch.setattr("pilot_infra.distributed_service.DistributedService", lambda _: domain)
    query = {"model_asset": "model-0", "server_ids": list(servers), "context_length": 512, "concurrency": 2, "objective": "latency"}
    if on_one_node and not defect:
        query.update(input_tokens=192, output_tokens=72)
    if engines[0] == engines[1]:
        query["comparison_engine"] = engines[0]
    files = [{"path": "model.safetensors", "bytes": 1024**3, "sha256": "a"*64},
             {"path": "tokenizer.json", "bytes": 128, "sha256": "b"*64}]
    for i, (model, image, engine) in enumerate(zip(models, images, engines, strict=True)):
        key = model["server_id"]
        servers[key]["connection"]["transport"] = "ssh"
        obs = observations[key]
        machine = ("1" if i == 0 or defect == "machine" else "2") * 64
        executor = domain.assets.executor(key)
        executor.update(platform="cuda", machine_identity=machine)
        executor["probe"]["boot_id"] = "boot-"+key
        obs["identity"]["machine_fingerprint"] = machine
        obs["gpus"][0].update(platform="cuda", name="CUDA device "+str(i), uuid="GPU-"+key)
        obs.update(accelerator_platform="cuda", digest="b"*64)
        model["manifest_digest"] = digest(files)
        model["manifest"].update(files=files, digest=digest(files))
        image.update(platform="cuda", engine=engine)
        image["stack_recipe"].update(engine=engine, platform="cuda")
        image["runtime_fingerprint"] = {"schema_version": 1, "image_digest": image["digest"], "runtime_sha256": "c"*64}
        env = image["environment"]
        env.update(packages={engine: "1.0", "torch": "1.0"}, modules={engine: True, "torch": True}, cli_checks={}, probe_profile="standard")
        env.pop("probe_model", None)
    if on_one_node:
        query["server_ids"] = ["node-0"]
        servers["node-0"]["policy"]["approvable_gpu_ids"] = [0, 1]
        observations["node-0"]["gpus"].append({**observations["node-0"]["gpus"][0], "index": 1, "uuid": "GPU-second-card"})
    ranked = (defect or "").startswith("ranked")
    ranked_sites = (defect or "").startswith("ranked-sites")
    if ranked:
        for i, selected in enumerate(images if ranked_sites else images[:1]):
            env = selected["environment"]
            env.update(parallel_image()["environment"])
            env["packages"]["vllm"] = "0.10.2"
            env["cli_diagnostics"]["vllm_server_help"]["available_flags"].append("--worker-cls")
            if ranked_sites:
                key = selected["server_id"]
                ids = [2 * i, 2 * i + 1]
                card = observations[key]["gpus"][0]
                observations[key]["gpus"] = [{**card, "index": n, "uuid": "GPU-" + str(UUID(int=n + 1))} for n in ids]
                servers[key]["policy"]["approvable_gpu_ids"] = ids
                query["single_node_gpu_count"] = 2
        if defect == "ranked-four":
            cards = observations["node-0"]["gpus"]
            cards.extend({**cards[0], "index": i} for i in range(2, 8))
            servers["node-0"]["policy"]["approvable_gpu_ids"] = list(range(8))
            query.update(single_node_gpu_count=4, context_length=8192)
        for gpu in observations["node-0"]["gpus"]:
            gpu["uuid"] = "GPU-" + str(UUID(int=gpu["index"] + 1))
        if defect == "ranked-long":
            query["context_length"] = 8192
            models[0]["manifest"]["config"]["num_local_experts"] = 8
    def advice(**kwargs):
        return domain.readiness(query, **kwargs)["deployment_advice"]
    initial = advice(owner=True)
    if defect == "ranked-four":
        broad = domain.readiness({k: v for k, v in query.items() if k != "single_node_gpu_count"}, owner=True)
        assert broad["deployment_advice"]["layout_comparison"]["reason"] == "candidate_limit"
        selected = domain.readiness({**query, "server_ids": list(servers)}, owner=True)
        assert not selected["candidates"] and not selected.get("asset_proposal")
        assert initial["single_node_gpu_count"] == 4 and initial["alternatives_total"] == len(initial["alternatives"])
        assert all(len(o["nodes"]) == 1 and len(o["nodes"][0]["gpu_ids"]) == 4 for o in [initial["preferred"], *initial["alternatives"]])
    origin = timing_origin(tmp_path, "ssh")
    assert origin and origin == timing_origin(tmp_path, "ssh") and origin["client_sha256"] != timing_origin(tmp_path / "other", "ssh")["client_sha256"]

    def record_option(option):
        key = option["nodes"][0]["server_id"]
        i = list(servers).index(key)
        model, image, engine = models[i], images[i], engines[i]
        def samples(plan, result, launch):
            result["measurement_origin"] = {**origin, "dtype": "bfloat16"}
            case, = result["cases"]
            if i or on_one_node and len(plan["gpu_ids"]) > 1:
                for row in case["rows"]:
                    row["ttft_ms"] *= 0.5
                if defect == "client":
                    result["measurement_origin"]["client_sha256"] = "9"*64
                if defect == "route":
                    result["measurement_origin"]["transport"] = "local"
                if defect == "missing":
                    result.pop("measurement_origin")
            workload, length = plan["workload"], case["input_length"]
            base = {"sampling_params": {"max_new_tokens": workload["max_new_tokens"], "temperature": 0, "ignore_eos": True}}
            if engine == "vllm":
                launch["engine"] = result["identity"]["engine"] = engine
                result["protocol"] = "pilot-quality-smoke-v2+vllm-completions-matrix-v2"
                for row in [*case["warmup"], *case["rows"]]:
                    frame, = row["events"]
                    usage = frame["meta_info"]
                    row["events"] = [{"id": usage.pop("id"), "model": model["id"], "choices": [{"text": frame["text"]}], "usage": usage}]
                length, workload = case["input_length"], plan["workload"]
                base = VLLMEngine.performance_payload(SimpleNamespace(model=model), length, workload)
                case["input_payload_digests"] = [digest(benchmark.payload(base, length, workload, f"{case['concurrency']}:sample-{j}",
                                                benchmark.model_vocabulary(model))) for j in range(len(case["rows"]))]
            if not (i and defect == "warmup"):
                case["warmup_payload_digests"] = [digest(benchmark.payload(base, length, workload, f"{case['concurrency']}:warmup-{j}",
                                                  benchmark.model_vocabulary(model))) for j in range(2)]
            if ranked and not (option["topology"] == "single_node_pp" and
                               (defect == "ranked-missing" or defect == "ranked-sites-missing" and i == 1)):
                record_layout_probe(plan, option["parallel_layout"], result, launch)
                if option["topology"] == "single_node_pp":
                    for row in case["rows"]:
                        row["ttft_ms"] *= .5
        record_tp_test(domain.infra, option["nodes"][0]["gpu_ids"], placement={"template": option["proposal_template"], "model": model,
                       "image": image, "observation": observations[key], "boot_id": "boot-"+key}, transform_result=samples)
    for option in (initial["preferred"], *initial["alternatives"]):
        if option["topology"] == "single_gpu" or on_one_node and option["topology"] == "single_node_tp" or ranked and option.get("rank_capture_available"):
            record_option(option)
            if ranked and option["topology"] == "single_node_pp":
                for _ in range(4):
                    record_option(option)
    if ranked:
        with domain.store.db() as db:
            for row in db.execute("SELECT id,plan FROM tasks"):
                plan = json.loads(row["plan"])
                db.execute("UPDATE tasks SET plan=? WHERE id=?", (json.dumps(plan, sort_keys=True), row["id"]))
    final = advice(owner=True)
    report = final["layout_comparison"]
    scope = "within_server" if on_one_node else "across_servers"
    assert report["comparison_scope"] == scope and report["reason"] == reason, [
        (option["topology"], (option.get("observed_baseline") or {}).get("status"), (option.get("observed_baseline") or {}).get("reason"))
        for option in [final["preferred"], *final["alternatives"]]]
    if reason:
        if ranked:
            missing = next(o for o in (final["preferred"], *final["alternatives"]) if o["topology"] == "single_node_pp"
                           and (not ranked_sites or o["nodes"][0]["server_id"] == "node-1"))
            assert missing["observed_baseline"]["reason"] == "parallel_execution_unverified"
            assert report["tested_layouts"] == report["total_layouts"] - 1 and report["status"] == "awaiting_tests"
        else:
            assert report["status"] == "not_comparable"
        assert "evidence_sha256" not in report
        return
    if ranked:
        eligible = [o for o in (final["preferred"], *final["alternatives"]) if o.get("rank_capture_available")]
        types = {"single_gpu", "single_node_tp", "single_node_pp"}
        if defect == "ranked-long":
            types.update({"single_node_ep", "single_node_dcp"})
            assert report["unmeasured_topologies"] == ["single_node_pcp"]
        if defect == "ranked-four":
            types = {"single_node_tp", "single_node_pp", "single_node_dcp"}
            assert report["single_node_gpu_count"] == 4 and report["unmeasured_topologies"] == ["single_node_mixed", "single_node_pcp"]
            assert report["winner"]["parallel"]["pipeline_parallel_size"] == report["winner"]["parallel"]["tensor_parallel_size"] == 2
        if ranked_sites:
            types = {"single_node_tp", "single_node_pp"}
            assert {r["server_id"] for r in report["results"]} == set(servers)
            assert all({r["topology"] for r in report["results"] if r["server_id"] == server} == types for server in servers)
        assert len(eligible) == report["tested_layouts"] == len(types) * (2 if ranked_sites else 1)
        assert {o["topology"] for o in eligible} == types
        assert report["winner"]["topology"] == "single_node_pp"
        for option in eligible:
            observed = option["observed_baseline"]
            row = next(r for r in report["results"] if r["job_id"] == observed["job_id"])
            assert option["layout_sha256"] == row["layout_sha256"] and option["proposal_template"]["plan"]["serving"]["parallel"] == row["parallel"]
            assert all(row[k] == observed[k] for k in LAYOUT_FIELDS)
        altered = deepcopy(report)
        altered["results"][0]["rank_evidence_sha256"] = "0"*64
        with domain.store.db() as db:
            assert not sources_verified(domain, db, altered)
    expected_node = "node-0" if on_one_node else "node-1"
    if on_one_node:
        assert report["winner"]["gpu_ids"] == list(range(query.get("single_node_gpu_count", 2)))
        automatic = domain.readiness({k: v for k, v in query.items() if k != "comparison_engine"}, owner=True)["deployment_advice"]
        assert automatic["layout_comparison"]["winner"] == report["winner"]
    assert report["winner"]["server_id"] == expected_node and report["winner"]["peak_client_concurrency"] == 2
    assert report["cost_scope"] == "timed_gpu_seconds_only" and report["timing_scope"] == "host_client_end_to_end"
    assert origin["client_sha256"] not in json.dumps(report)
    dispatch = domain.infra.dispatch
    saved = dispatch("layout-decision-save", "", "owner", {"query": query, "expected_sha256": report["evidence_sha256"]})
    assert saved["report"] == report and saved["source_status"] == "verified"
    session = "site-decision-recipient"
    domain.store.bind(session, report["results"][0]["task_id"])
    dispatch("layout-decision-share", session, "owner", {"id": saved["id"]})
    shared = domain.infra.call_tool("distributed_readiness", session, "infra-lead", query)["deployment_advice"]["shared_layout_decision"]
    assert shared["winner"]["server_id"] == expected_node and shared["comparison_scope"] == scope
    if ranked:
        assert all(shared["winner"][k] == report["winner"][k] for k in LAYOUT_FIELDS)
    if defect == "ranked-four":
        assert shared["single_node_gpu_count"] == 4
        assert "shared_layout_decision" not in domain.readiness({**query, "single_node_gpu_count": 2}, session_id=session)["deployment_advice"]
        assert "shared_layout_decision" not in domain.readiness({k: v for k, v in query.items() if k != "single_node_gpu_count"},
                                                              session_id=session)["deployment_advice"]
        broader = {**query, "server_ids": list(servers)}
        broader_report = domain.readiness(broader, owner=True)["deployment_advice"]["layout_comparison"]
        assert broader_report["selected_server_ids"] == sorted(servers) and broader_report["evidence_sha256"] != saved["id"]
        assert "shared_layout_decision" not in domain.readiness(broader, session_id=session)["deployment_advice"]
        other = dispatch("layout-decision-save", "", "owner", {"query": broader, "expected_sha256": broader_report["evidence_sha256"]})
        dispatch("layout-decision-share", session, "owner", {"id": other["id"]})
        assert domain.readiness(broader, session_id=session)["deployment_advice"]["shared_layout_decision"]["id"] == other["id"]
        assert advice(session_id=session)["shared_layout_decision"]["id"] == saved["id"]
    assert "results" not in shared and "image_asset" not in shared["winner"]
    observed_shape = {"input_tokens": report["results"][0]["input_tokens"], "output_tokens": report["results"][0]["output_tokens"]}
    assert "shared_layout_decision" in domain.readiness({**query, **observed_shape}, session_id=session)["deployment_advice"]
    for field in observed_shape:
        different = {**query, **observed_shape, field: observed_shape[field] - 1}
        assert "shared_layout_decision" not in domain.readiness(different, session_id=session)["deployment_advice"]
    assert "shared_layout_decision" not in domain.readiness({**query, "server_ids": ["node-1"]}, session_id=session)["deployment_advice"]
    assert "shared_layout_decision" not in advice(session_id="unrelated")
    from pilot_host.business_cli import main

    main(["--root", str(tmp_path), "distributed", "recommend", *[arg for server in query["server_ids"] for arg in ("--server-id", server)],
          "--model-asset", "model-0", "--comparison-engine", engines[0], "--context-length", str(query["context_length"]), "--concurrency", "2", "--objective", "latency",
          *[arg for field in ("input_tokens", "output_tokens", "single_node_gpu_count") if field in query for arg in ("--" + field.replace("_", "-"), str(query[field]))]])
    assert json.loads(capsys.readouterr().out)["deployment_advice"]["layout_comparison"]["evidence_sha256"] == saved["id"]
    target = report["winner"]
    domain.store.path(target["task_id"], f"jobs/{target['job_id']}/result.json").write_text("{}")
    assert dispatch("layout-decision-get", "", "owner", {"id": saved["id"]})["source_status"] == "changed_or_missing"
    assert "winner" not in advice(session_id=session)["shared_layout_decision"]


def record_tp_test(service, gpu_ids, defect=None, *, placement=None, concurrency=1, requests=2, runtime_settings=None, transform_result=None,
                   ttft_slo_ms=100, burst_interval_ms=None):
    import hashlib
    import uuid

    from pilot_infra import benchmark
    from pilot_infra.container_runtime import runtime_digest
    from pilot_infra.contracts import InfraPlan
    from pilot_infra.engine import QUALITY
    from pilot_infra.service import DEFAULT_ADAPTER
    from pilot_infra.store import digest
    from tests.test_pilot_infra import plan as make_plan

    def ident():
        return uuid.uuid4().hex

    task, launch, job, auth, proposal, observation = (ident() for _ in range(6))
    plan = make_plan(gpu_ids=gpu_ids, authorization_id=auth, ttft_slo_ms=ttft_slo_ms, workload={
        "input_lengths": [32], "concurrency": [concurrency], "requests_per_case": requests, "max_new_tokens": 8,
        "burst_interval_ms": burst_interval_ms})
    if placement:
        plan = InfraPlan.model_validate({**placement["template"]["plan"], "authorization_id": auth}).model_dump()
    workload = plan["workload"]
    if defect in {"jit_different", "jit_unverified"}:
        plan["serving"]["jit_compile_jobs"] = 1
    if defect and defect.startswith("page_") and defect != "page_unrequested":
        plan["serving"]["page_size"] = 1
    files = [{"path": "model.safetensors", "bytes": 100, "sha256": "a" * 64},
             {"path": "tokenizer.json", "bytes": 100, "sha256": "b" * 64}]
    model = {"id": plan["model_asset"], "server_id": plan["machine_id"], "manifest_digest": digest(files),
             "manifest": {"digest": digest(files), "files": files, "config": {"vocab_size": 1024}}}
    packages = {k: "1.0" for k in ("sglang", "torch", "torch_musa")}
    if defect == "packages":
        packages["sglang"] = "1.1"
    image_id = "sha256:" + "f" * 64
    stack = {"id": ident(), "label": "different registration " + task, "platform": "musa", "architecture": "x86_64",
             "engine": "sglang", "device_templates": ["/dev/test.{index}"], "shared_devices": [], "python_path": ""}
    if runtime_settings:
        stack["attention_backends"] = ["triton", "torch_native"]
    image = {"id": plan["image_asset"], "server_id": plan["machine_id"], "digest": image_id, "stack_recipe": stack,
             "engine": "sglang", "platform": "musa", "backend": "docker", "environment": {
                 "probe_model": {"manifest_digest": digest(files)}, "probe_accelerator": "musa",
                 "packages": packages, "modules": dict.fromkeys(packages, True),
                 "cli_checks": {"sglang_runtime_import": True, "sglang_model_class_import": True}},
             "runtime_fingerprint": {"schema_version": 1, "image_digest": image_id, "runtime_sha256": "c" * 64}}
    observed = {"id": observation, "server_id": plan["machine_id"], "accelerator_platform": "musa",
                "identity": {"machine_fingerprint": "e" * 64}, "gpus": [
                    {"index": i, "name": "MTT fixture", "platform": "musa", "uuid": "uuid-" + str(i), "driver": "1.0", "total_mib": 100}
                    for i in gpu_ids]}
    if defect == "duplicate_gpu":
        observed["gpus"].append(observed["gpus"][0])
    limits = {"cpu_cores": 4, "memory_gib": 16, "disk_gib": 5}
    if placement:
        model, image = placement["model"], placement["image"]
        image_id = image["digest"]
        files = model["manifest"]["files"]
        observed = {**deepcopy(placement["observation"]), "id": observation}
        observed.pop("digest", None)
        limits = placement["template"]["limits"]
    assets = {"model": model, "image": image}
    if defect and defect.startswith("pid_") and defect != "pid_unrequested":
        limits["pid_limit"] = 640
    if defect and defect.startswith("cpuset_"):
        limits["cpu_ids"] = [0, 1] if defect == "cpuset_different" else [0, 32]
        observed["cpu"] = {"affinity_cores": 3, "affinity_ids": [0, 1, 32]}
        if defect == "cpuset_unobserved":
            observed["cpu"].pop("affinity_ids")
    observed["digest"] = digest(observed)
    approved = {"root_session": task, "observation_id": observation, "observation_digest": observed["digest"],
                "server_id": plan["machine_id"], "server_revision": 1, "policy_revision": 1,
                "plan": {**plan, "authorization_id": None}, "limits": limits, "assets": assets}
    if placement and (placement["template"].get("recommendation_evidence") or {}).get("calibration"):
        approved["recommendation_evidence"] = placement["template"]["recommendation_evidence"]
    approved.update(digest=digest(approved), decision="allowed-once", status="activated", grant_id=auth, task_id=task,
                    id=proposal, decided_at=1)
    grant = {"task_id": task, "id": auth, "proposal_id": proposal, "server_id": plan["machine_id"], "root_session": task,
             "server_revision": 1, "policy_revision": 1, "plan_digest": digest(approved["plan"]), "assets_digest": digest(assets),
             "limits": limits, "expires_at": 100, "revoked": True, "revoked_at": 90}
    if defect == "grant":
        grant["assets_digest"] = "0" * 64
    source = DEFAULT_ADAPTER.encode()
    frozen = {"model_asset": model["id"], "image_asset": image["id"], "model_manifest_digest": digest(files),
              "image_digest": image_id, "runtime_digest": runtime_digest(image), "source_sha256": hashlib.sha256(source).hexdigest(),
              "serving": plan["serving"]}
    if defect == "page_candidate_bool":
        frozen["serving"] = {**plan["serving"], "page_size": True}
    frozen.update(digest=digest(frozen), id="c1", created="today", request_id=ident(), reason="fixture", parent_id=None)
    directory = service.store.path(task, "candidates/c1")
    directory.mkdir(parents=True)
    (directory / "candidate.json").write_text(json.dumps(frozen))
    (directory / "adapter.py").write_bytes(source)
    identity = {"passed": True, "runtime": "remote-docker", "engine": "sglang", "image": image_id, "model_manifest": digest(files),
                "config_digest": frozen["digest"], "checks": dict.fromkeys(("devices", "command", "container", "node", "weights",
                "environment", "cpu", "memory", "isolation", "running", "lease", "labels", "image"), True), "started_at": "launch",
                "container_id": ident(), "boot_id": "other-boot" if defect == "boot" else placement["boot_id"] if placement else "same-boot",
                "machine_identity": observed["identity"]["machine_fingerprint"], "gpu_ids": gpu_ids,
                "launch_operation": uuid.uuid5(uuid.NAMESPACE_URL, "pilot:" + launch + ":launch").hex}
    if placement and image["platform"] == "cuda":
        from pilot_infra.fleet_worker import cuda_driver_binding

        cards = {g["index"]: g["uuid"] for g in observed["gpus"]}
        identity.update(cuda_visible_devices_sha256=digest([cards[i] for i in gpu_ids]), cuda_driver_binding_sha256=cuda_driver_binding("nvidia", []))
        if defect == "cuda_visible":
            identity["cuda_visible_devices_sha256"] = "0" * 64
        if defect == "cuda_driver":
            identity.pop("cuda_driver_binding_sha256")
    if defect == "jit_different":
        identity["jit_compile_jobs"] = 1
    if defect and defect.startswith("page_") and defect != "page_missing":
        identity["checks"]["page_size"] = defect != "page_unchecked"
        identity["effective_page_size"] = {"page_bool": True, "page_float": 1.0, "page_wrong": 64}.get(defect, 1)
    if defect and defect.startswith("pid_") and defect != "pid_missing":
        identity["checks"]["pid_limit"] = defect != "pid_unchecked"
        identity["effective_pid_limit"] = {"pid_float": 640.0, "pid_wrong": 512, "pid_unrequested": 512}.get(defect, 640)
    if limits.get("cpu_ids") and defect != "cpuset_unverified":
        identity["checks"]["cpu_set"] = defect != "cpuset_unchecked"
        identity["effective_cpu_ids"] = [False, 32] if defect == "cpuset_bool" else limits["cpu_ids"]
    quality = [{"prompt": prompt, "client_request_id": ident(), "ok": True, "passed": True, "output": out, "started_at": 2, "finished_at": 2.1,
                "events": [{"model": plan["model_asset"], "id": ident(), "choices": [{"delta": {"content": out}}]}]}
               for (prompt, _), out in zip(QUALITY, ["A", "4", "猫", '{"ok":true}'], strict=True)]
    if defect == "quality":
        quality[0]["events"][0]["choices"][0]["delta"]["content"] = "B"
    times = (20, 120) if len(gpu_ids) == 1 or defect == "same_timing" else (10, 50)
    length, tokens, requests = workload["input_lengths"][0], workload["max_new_tokens"], workload["requests_per_case"]
    concurrency = workload["concurrency"][0]
    def request(i):
        cached = int(defect == "cache")
        start = 3 + .25 * (i // concurrency)
        if defect == "touching_requests":
            start = 3 + .25 * i
        elif defect == "excess_overlap":
            start = 3
        return {"client_request_id": ident(), "ok": True, "output": "text", "input_tokens": length, "output_tokens": tokens, "cached_input_tokens": cached,
                "ttft_ms": times[i % 2], "latency_ms": 150, "started_at": start, "finished_at": start + .25,
                "events": [{"text": "text", "meta_info": {"id": ident(), "prompt_tokens": length, "completion_tokens": tokens, "cached_tokens": cached}}]}
    base = {"sampling_params": {"max_new_tokens": tokens, "temperature": 0, "ignore_eos": True}}
    case = {"input_length": length, "concurrency": concurrency, "expected_output_tokens": tokens, "elapsed_seconds": 2 if len(gpu_ids) == 1 else 1.5,
            "input_payload_digests": [digest(benchmark.payload(base, length, workload, f"{concurrency}:sample-{i}", benchmark.model_vocabulary(model)))
                                      for i in range(requests)],
            "warmup": [request(i) for i in range(2)], "rows": [request(i) for i in range(requests)], "output_tokens_per_second": 9999}
    if defect == "tokens":
        case["rows"][0]["events"][0]["meta_info"]["completion_tokens"] = 7
    if defect and defect.startswith("native_trailer"):
        for row in [*case["warmup"], *case["rows"]]:
            frame, = row["events"]
            meta = frame["meta_info"]
            count = meta.pop("completion_tokens")
            meta["prompt_tokens_details"] = {"cached_tokens": meta.pop("cached_tokens")}
            trailer = {"id": meta["id"], "completion_tokens": count, "finish_reason": {"type": "length"}}
            if defect == "native_trailer_wrong_id":
                trailer["id"] = ident()
            if defect == "native_trailer_wrong_count":
                trailer["completion_tokens"] -= 1
            if defect == "native_trailer_abort":
                trailer["finish_reason"] = {"type": "abort"}
            if defect == "native_trailer_stale_count":
                frame["text"] = "partial"
                meta["completion_tokens"] = trailer.pop("completion_tokens")
                row["events"].append({"text": row["output"], "meta_info": {"id": meta["id"]}})
            if defect == "native_trailer_wrong_text":
                frame["text"] = "different"
            row["events"].append({"meta_info": trailer})
    if defect == "payload":
        case["input_payload_digests"].reverse()
    if defect == "elapsed":
        case["elapsed_seconds"] = .01
    if defect == "duplicate_request":
        case["rows"][1]["client_request_id"] = case["rows"][0]["client_request_id"]
    if defect == "duplicate_stream":
        case["rows"][1]["events"] = case["rows"][0]["events"]
    if defect == "fabricated_id":
        case["rows"][0]["client_request_id"] = "a" * 32
    if defect == "missing":
        case["rows"][0]["events"] = None
    tested = {"job_id": job, "candidate_id": "c1", "candidate_digest": frozen["digest"], "identity": identity, "observed_at": 10,
              "passed": len(gpu_ids) > 1, "quality": quality, "cases": [case], "gates": {
                  "identity": True, "quality": True, "test_complete": True, "performance": len(gpu_ids)>1},
              "metrics_protocol": "pilot-client-inference-metrics-v3", "protocol": "pilot-quality-smoke-v2+sglang-native-matrix-v2",
              "protocol_digest": benchmark.identity(workload), "adapter_digest": digest({}),
              "cache_policy": {"mode": workload["cache_mode"], "seed": workload["seed"], "server_prefix_cache": "not_queried"}}
    launch_identity = identity.copy()
    if runtime_settings:
        tested["runtime_settings"] = runtime_settings
    if defect == "restarted":
        launch_identity["started_at"] = "different"
    if defect == "page_launch_bool":
        launch_identity["effective_page_size"] = True
    if transform_result:
        transform_result(plan, tested, launch_identity)
    with service.store.db() as db:
        for op, action, raw in [(launch, "launch", {"identity": launch_identity}),
                                (job, "test", tested)]:
            path = service.store.path(task, f"jobs/{op}/result.json")
            path.parent.mkdir(parents=True)
            probe = deepcopy(observed)
            if action == "test" and defect == "probe_drift":
                probe["gpus"][0]["uuid"] = "replacement-card"
            (path.parent / "probe.json").write_text(json.dumps(probe))
            blob = json.dumps(raw).encode()
            path.write_bytes(blob)
            saved = {"evidence_sha256": hashlib.sha256(blob).hexdigest()}
            db.execute("INSERT INTO operations VALUES(?,?,?,?,?)", (op, task, action, "completed", json.dumps(
                {"consumer_task_id": task, "candidate_id": "c1", "result": saved, "started_epoch": 1 if action == "launch" else 2,
                 "ended_epoch": 2 if action == "launch" else 11})))
        db.execute("INSERT INTO tasks VALUES(?,?,?,?,?,?)", (task, ident(), json.dumps(plan), json.dumps(
            {"experiments": [saved], "candidates": [frozen]}), 1, "today"))
        db.execute("INSERT INTO resource_observations VALUES(?,?,?)",(observation,plan["machine_id"],json.dumps(observed)))
        db.execute("INSERT INTO resource_grants VALUES(?,?,?,?)", (auth, proposal, task, json.dumps(grant)))
        db.execute("INSERT INTO resource_proposals VALUES(?,?,?,?)", (proposal, ident(), task, json.dumps(approved)))
    if defect == "tamper":
        path.write_bytes(blob + b" ")
    return job


@pytest.mark.parametrize("concurrency,requests,defect,eligible", [
    (8, 4, None, False), (2, 4, "touching_requests", False), (2, 4, "excess_overlap", False),
    (2, 4, None, True), (8, 8, None, True),
])
def test_layout_comparison_requires_observed_timed_request_concurrency(tmp_path, concurrency, requests, defect, eligible):
    from pilot_infra.deployment_comparison import compare_runs
    from pilot_infra.service import InfraService

    service = InfraService(tmp_path)
    baseline = record_tp_test(service, [0], concurrency=concurrency, requests=max(requests, concurrency))
    candidate = record_tp_test(service, [0, 1], defect, concurrency=concurrency, requests=requests)
    result = compare_runs(service, {"baseline_job_id": baseline, "candidate_job_id": candidate})
    if eligible:
        assert result["status"] == "paired_observation"
        assert all(result["cases"][0][side]["peak_client_concurrency"] == concurrency for side in ("baseline", "candidate"))
    else:
        assert result["status"] == "not_comparable" and result["side"] == "candidate" and result["reason"] == "concurrency_unverified"


@pytest.mark.parametrize(("defect", "reason"), [
    (None, None), ("legacy", "metrics_protocol_mismatch"), ("mixed", "incomplete_measurements"),
    ("wrong_batch", "incomplete_measurements"), ("wrong_clock", "incomplete_measurements"), ("outside", "incomplete_measurements"),
    ("touching", "concurrency_unverified"), ("early_wave", "burst_unverified"), ("partial", "incomplete_measurements"),
    ("downgrade", "incomplete_measurements"), ("no_case_clock", "incomplete_measurements"),
])
def test_precise_batch_replay_keeps_subtick_overlap_and_rejects_foreign_intervals(tmp_path, defect, reason):
    import uuid

    from pilot_infra import benchmark
    from pilot_infra.deployment_comparison import compare_runs
    from pilot_infra.metrics import compare_measurements
    from pilot_infra.service import InfraService
    from pilot_infra.store import digest

    service, records = InfraService(tmp_path), []
    def stamp(plan, result, identity):
        candidate = bool(records)
        records.append(result)
        if candidate and defect == "legacy":
            last = result["cases"][0]["rows"][-1]
            last["started_at"] += .02
            last["finished_at"] += .02
            return
        result.update(metrics_protocol=benchmark.PRECISE_METRICS, client_clock_id=uuid.uuid4().hex)
        clock = result["client_clock_id"]
        case, = result["cases"]
        batch = digest([clock, result["job_id"], case["input_length"], case["concurrency"]])
        for index, row in enumerate(result["quality"] + case["warmup"]):
            start = index * 300_000_000
            row.update(client_clock_id=clock, started_ns=start, finished_ns=start + 200_000_000, latency_ms=150)
        for row in case["warmup"]:
            row["batch_id"] = batch
        base = 2_000_000_000
        spans = [(0, 104_241_000), (101_000_000, 102_129_000), (200_000_000, 399_758_000)]
        if candidate and defect == "touching":
            spans[1] = (spans[0][1], spans[0][1] + 1_129_000)
        if candidate and defect == "early_wave":
            spans[2] = (spans[0][1] + 19_999_999, spans[2][1])
        case.update(batch_id=batch, batch_start_ns=base, batch_end_ns=base+500_000_000, elapsed_seconds=.5,
                    attempted=3, successful=3, metric_samples={"ttft": 3}, ttft_p95_ms=1)
        for row, (start, end) in zip(case["rows"], spans, strict=True):
            row.update(client_clock_id=clock, batch_id=batch, started_ns=base+start, finished_ns=base+end,
                       started_at=3, finished_at=3, latency_ms=(end-start)/1_000_000, ttft_ms=1)
        row = case["rows"][1]
        if candidate:
            if defect == "mixed":
                for key in ("client_clock_id", "batch_id", "started_ns", "finished_ns"):
                    del row[key]
            elif defect == "wrong_batch":
                row["batch_id"] = digest([clock, result["job_id"], 64, case["concurrency"]])
            elif defect == "wrong_clock":
                row["client_clock_id"] = records[0]["client_clock_id"]
            elif defect == "outside":
                row["finished_ns"] = case["batch_end_ns"] + 1
            elif defect == "partial":
                del row["started_ns"]
            elif defect == "no_case_clock":
                del case["batch_id"]
            elif defect == "downgrade":
                result["metrics_protocol"] = benchmark.LEGACY_METRICS
    jobs = [record_tp_test(service, ids, concurrency=2, requests=3, burst_interval_ms=20, transform_result=stamp)
            for ids in ([0], [0, 1])]
    comparison = compare_runs(service, dict(zip(("baseline_job_id", "candidate_job_id"), jobs, strict=True)))
    assert comparison["reason"] == reason
    basic = compare_measurements(*records, {"input_lengths": [32], "concurrency": [2], "requests_per_case": 3, "burst_interval_ms": 20})
    assert basic["reason"] == ("metrics_protocol_mismatch" if defect == "downgrade" else reason)
    if not defect:
        assert basic["concurrency_verified"] and comparison["cases"][0]["candidate"]["peak_client_concurrency"] == 2


@pytest.mark.parametrize("platform,objective,slo,defect,reason,winner", [
    ("musa", "latency", None, None, None, [0, 1]), ("cuda", "resource_efficiency", None, None, None, [0]),
    ("cuda", "latency", 30, None, "slo_unmet", None), ("musa", "latency", None, "same_timing", "tied", None),
    ("cuda", "throughput", 100, None, None, [0, 1]), ("musa", "throughput", None, None, "needs_ttft_slo", None),
    ("musa", "latency", None, "cache", "workload_mismatch", None), ("cuda", "latency", None, "cuda_visible", "awaiting_tests", None),
    ("musa", "latency", None, "native_trailer", None, [0, 1]),
    ("cuda", "latency", None, "cuda_driver", "awaiting_tests", None),
])
def test_scoped_layout_selection_recomputes_and_archives_two_real_job_records(tmp_path, monkeypatch, capsys, platform, objective, slo, defect, reason, winner):
    from pilot_infra.store import digest
    from tests.test_pd_runtime_recipe import make_plan_catalog

    domain, servers, observations, models, images = make_plan_catalog(tmp_path, monkeypatch)
    monkeypatch.setattr("pilot_infra.distributed_service.DistributedService", lambda _: domain)
    model, image = models[0], images[0]
    server = servers[model["server_id"]]
    server["connection"]["transport"] = "ssh"
    server["policy"]["approvable_gpu_ids"] = [0, 1]
    obs = observations[server["id"]]
    executor = domain.assets.executor(server["id"])
    executor.update(platform=platform)
    executor["probe"]["boot_id"] = "same-boot"
    gpu = obs["gpus"][0]
    gpu.update(name="matching fixture", uuid="GPU-0", platform=platform)
    obs["gpus"].append({**gpu, "index": 1, "uuid": "GPU-1"})
    obs.update(accelerator_platform=platform, digest="b" * 64)
    files = [{"path": "model.safetensors", "bytes": 1024**3, "sha256": "a"*64}, {"path": "tokenizer.json", "bytes": 128, "sha256": "b"*64}]
    model["manifest_digest"] = digest(files)
    model["manifest"].update(files=files, digest=digest(files))
    image["stack_recipe"]["platform"] = image["platform"] = platform
    image["runtime_fingerprint"] = {"schema_version": 1, "image_digest": image["digest"], "runtime_sha256": "c"*64}
    env = image["environment"]
    env["probe_model"]["manifest_digest"] = model["manifest_digest"]
    packages = ("sglang", "torch") if platform == "cuda" else ("sglang", "torch", "torch_musa")
    env["packages"] = dict.fromkeys(packages, "1.0")
    env["modules"].update(dict.fromkeys(packages, True))
    if platform == "musa":
        env["probe_accelerator"] = platform
    else:
        env.pop("probe_model")
        env.update(probe_profile="standard", cli_checks={})
    query = {"server_ids": [server["id"]], "model_asset": model["id"], "context_length": 512, "concurrency": 1,
             "objective": objective, "ttft_slo_ms": slo}
    def current():
        return domain.readiness(query, owner=True)["deployment_advice"]
    advice = current()
    assert advice["layout_comparison"]["tested_layouts"] == 0
    for option in (advice["preferred"], *advice["alternatives"]):
        ids = option["nodes"][0]["gpu_ids"]
        record_tp_test(domain.infra, ids, defect if len(ids) == 2 else None,
                       placement={"template": option["proposal_template"], "model": model, "image": image, "observation": obs, "boot_id": "same-boot"})
    advice = current()
    report = advice["layout_comparison"]
    assert report["reason"] == reason, report
    assert report["total_layouts"] == 2 and (report.get("winner") or {}).get("gpu_ids") == winner
    foreign = domain.readiness(query, session_id="unrelated-root")["deployment_advice"]["layout_comparison"]
    assert foreign["tested_layouts"] == 0 and "results" not in foreign
    dispatch = domain.infra.dispatch
    assert dispatch("layout-decision-list", "", "owner", {}) == {"decisions": []}
    if report["status"] != "measured":
        assert not report.get("evidence_sha256")
        return
    if winner:
        assert advice["preferred"]["nodes"][0]["gpu_ids"] == winner
    assert report["tested_layouts"] == 2 and all(r["attempted"] == r["successful"] == 4 for r in report["results"])
    assert "GPU-0" not in json.dumps(report)
    key = report["evidence_sha256"]
    save = {"query": query, "expected_sha256": key}
    with pytest.raises(ValueError):
        dispatch("layout-decision-save", "", "owner", {**save, "expected_sha256": "0"*64})
    for action, args in (("save", save), ("list", {}), ("get", {"id": key}), ("share", {"id": key}), ("unshare", {"id": key})):
        with pytest.raises(ValueError, match="Owner"):
            dispatch("layout-decision-"+action, "", "infra-lead", args)
    kept = dispatch("layout-decision-save", "", "owner", save)
    assert kept["id"] == key and kept["report"] == report and kept["source_status"] == "verified"
    assert dispatch("layout-decision-save", "", "owner", save) == kept
    assert [r["id"] for r in dispatch("layout-decision-list", "", "owner", {})["decisions"]] == [key]
    rec = report["results"][0]
    session = "shared-root"
    domain.store.bind(session, rec["task_id"])
    def shared_view(**filters):
        return domain.readiness({**query, **filters}, session_id=session).get("deployment_advice", {}).get("shared_layout_decision")
    def share(action, recipient=session):
        return dispatch("layout-decision-" + action, recipient, "owner", {"id": key})
    assert shared_view() is None and not share("get")["shared"]
    with pytest.raises(ValueError, match="owning Pilot"):
        share("share", "unbound-root")
    assert share("share") == share("share") == {"id": key, "session_id": session, "shared": True}
    assert share("get")["shared"] and shared_view()["source_status"] == "verified"
    assert shared_view()["applicability"] == "placement_matches" and (shared_view()["winner"] or {}).get("gpu_ids") == winner
    if winner and objective == "latency" and not defect:
        for target, field, changed in ((executor["probe"], "boot_id", "new-boot"), (gpu, "uuid", "GPU-replaced"),
                                       (env["packages"], "torch", "other-version"), (server["policy"], "approvable_gpu_ids", [0])):
            with monkeypatch.context() as modified:
                modified.setitem(target, field, changed)
                past = shared_view()
                assert past["source_status"] == "verified" and past["applicability"] == "recheck_placement" and "winner" not in past
                assert share("get")["report"] == report
        with monkeypatch.context() as modified:
            modified.setattr("pilot_infra.deployment_history.DEFAULT_ADAPTER", "def temperature(): return 0.5")
            assert shared_view()["applicability"] == "recheck_placement" and "winner" not in shared_view()
        with monkeypatch.context() as modified:
            modified.setitem(obs, "gpus", [*obs["gpus"], *[{**gpu, "index": i, "uuid": "GPU-" + str(i)} for i in (2, 3)]])
            modified.setitem(server["policy"], "approvable_gpu_ids", [0, 1, 2, 3])
            assert current()["layout_comparison"]["total_layouts"] == 3
            assert shared_view()["applicability"] == "recheck_placement" and "winner" not in shared_view()
        assert shared_view()["applicability"] == "placement_matches"
    assert "shared_layout_decision" not in domain.readiness(query, session_id="unrelated-root")["deployment_advice"]
    assert domain.readiness(query, session_id=session)["deployment_advice"]["layout_comparison"]["tested_layouts"] == 0
    for filters in ({"server_ids": []}, {"server_ids": [models[1]["server_id"]]}, {"model_asset": models[1]["id"]},
                    {"concurrency": 2}, {"ttft_slo_ms": 499}, {"context_length": 2048}):
        assert shared_view(**filters) is None
    assert not share("unshare")["shared"] and shared_view() is None
    assert share("share")["shared"]
    if platform == "musa" and objective == "latency" and defect is None:
        from pilot_host.business_cli import main

        base = ["--root", str(domain.store.root), "deployment"]
        query_file = tmp_path / "selection.json"
        query_file.write_text(json.dumps(query), encoding="utf-8")
        main([*base, "save-comparison", "--file", str(query_file), "--review-digest", key])
        assert json.loads(capsys.readouterr().out)["id"] == key
        main([*base, "saved-comparisons"])
        assert json.loads(capsys.readouterr().out)["decisions"][0]["id"] == key
        main([*base, "show-comparison", "--review-digest", key])
        assert json.loads(capsys.readouterr().out)["report"] == report
        alias = models[1]
        monkeypatch.setitem(alias, "manifest", model["manifest"])
        monkeypatch.setitem(alias, "manifest_digest", model["manifest_digest"])
        alias_query = {**query, "model_asset": alias["id"]}
        replica = domain.readiness(alias_query, owner=True)["deployment_advice"]["layout_comparison"]
        assert replica["model_asset"] == alias["id"] and all(r["model_asset"] == model["id"] for r in replica["results"])
        alias_key = replica["evidence_sha256"]
        dispatch("layout-decision-save", "", "owner", {"query": alias_query, "expected_sha256": alias_key})
        dispatch("layout-decision-share", session, "owner", {"id": alias_key})
        assert shared_view(model_asset=alias["id"])["id"] == alias_key and shared_view()["id"] == key
        option = next(o for o in (advice["preferred"], *advice["alternatives"]) if len(o["nodes"][0]["gpu_ids"]) == 2)
        job = record_tp_test(domain.infra, [0, 1], "same_timing", placement={"template": option["proposal_template"],
                             "model": model, "image": image, "observation": obs, "boot_id": "same-boot"})
        recipient = domain.store.operation(job)["task_id"]
        domain.store.bind(recipient, recipient)
        share("share", recipient)
        new_view = domain.readiness(query, session_id=recipient)["deployment_advice"]
        assert new_view["layout_comparison"]["tested_layouts"] == 1
        assert new_view["shared_layout_decision"]["applicability"] == "newer_observation" and "winner" not in new_view["shared_layout_decision"]
        assert shared_view()["applicability"] == "placement_matches" and share("get")["report"] == report
    artifact = "candidates/c1/adapter.py" if objective == "resource_efficiency" else "jobs/" + rec["job_id"] + "/result.json"
    path = domain.store.path(rec["task_id"], artifact)
    path.write_bytes(path.read_bytes() + b" ")
    assert current()["layout_comparison"]["status"] != "measured"
    archived = dispatch("layout-decision-get", "", "owner", {"id": key})
    assert archived["source_status"] == "changed_or_missing" and archived["report"] == report
    assert shared_view()["source_status"] == "changed_or_missing" and "winner" not in shared_view()
    with pytest.raises(ValueError, match="evidence changed"):
        share("share")
    assert not share("unshare")["shared"] and shared_view() is None


@pytest.mark.parametrize("defect,reason", [(None, None), ("grant", "approval_mismatch"), ("quality", "quality_failed"),
    ("jit_different", "configuration_mismatch"), ("jit_unverified", "configuration_mismatch"),
    ("page_same", None), ("page_different", "configuration_mismatch"), ("page_wrong", "configuration_mismatch"),
    ("page_missing", "configuration_mismatch"), ("page_unchecked", "configuration_mismatch"),
    ("page_bool", "configuration_mismatch"), ("page_float", "configuration_mismatch"),
    ("page_unrequested", "configuration_mismatch"), ("page_candidate_bool", "configuration_mismatch"), ("page_launch_bool", "launch_mismatch"),
    ("pid_same", None), ("pid_different", "configuration_mismatch"), ("pid_unrequested", "configuration_mismatch"),
    ("pid_missing", "configuration_mismatch"), ("pid_unchecked", "configuration_mismatch"),
    ("pid_float", "configuration_mismatch"), ("pid_wrong", "configuration_mismatch"),
    ("cpuset_same", None), ("cpuset_different", "configuration_mismatch"), ("cpuset_unverified", "configuration_mismatch"),
    ("cpuset_unchecked", "configuration_mismatch"), ("cpuset_bool", "configuration_mismatch"), ("cpuset_unobserved", "approval_mismatch"),
    ("restarted", "launch_mismatch"), ("tamper", "evidence_changed"), ("tokens", "incomplete_measurements"),
    ("packages", "runtime_mismatch"), ("boot", "node_mismatch"), ("duplicate_gpu", "device_mismatch"),
    ("native_trailer_wrong_id", "incomplete_measurements"), ("native_trailer_wrong_count", "incomplete_measurements"),
    ("native_trailer_abort", "incomplete_measurements"), ("native_trailer_stale_count", "incomplete_measurements"),
    ("native_trailer_wrong_text", "incomplete_measurements"),
    ("payload", "workload_mismatch"), ("elapsed", "incomplete_measurements"), ("duplicate_request", "incomplete_measurements"),
    ("missing", "evidence_missing"), ("same_gpu_count", "same_layout"), ("different_cards", "device_mismatch"),
    ("probe_drift", "device_mismatch"), ("duplicate_stream", "incomplete_measurements"), ("fabricated_id", "incomplete_measurements"),
    ("cache", "workload_mismatch")])
def test_two_ordinary_deployment_jobs_recompute_tensor_parallel_observations(tmp_path, defect, reason):
    from pilot_infra.deployment_comparison import compare_runs
    from pilot_infra.service import InfraService

    service = InfraService(tmp_path)
    baseline = None
    if defect and defect.startswith("cpuset_"):
        baseline = "cpuset_same"
    if defect and defect.startswith("page_") and defect not in {"page_different", "page_unrequested"}:
        baseline = "page_same"
    if defect and defect.startswith("pid_") and defect not in {"pid_different", "pid_unrequested"}:
        baseline = "pid_same"
    left = record_tp_test(service, [0], baseline)
    devices = [0] if defect == "same_gpu_count" else [1, 2] if defect == "different_cards" else [0, 1]
    right = record_tp_test(service, devices, defect)
    observed = compare_runs(service, {"baseline_job_id": left, "candidate_job_id": right})
    assert observed["reason"] == reason
    assert observed["baseline"]["job_id"] == left and observed["candidate"]["job_id"] == right
    if reason:
        assert observed["status"] == "not_comparable" and observed["cases"] == []
        return
    assert observed["status"] == "paired_observation" and not observed["rank_execution_verified"]
    assert len(observed["baseline"]["evidence_sha256"]) == len(observed["candidate"]["launch_evidence_sha256"]) == 64
    assert observed["baseline"]["ttft_target_met"] is False and observed["candidate"]["ttft_target_met"] is True
    assert not observed["statistical_significance_established"] and observed["allocation_scope"] == "timed_batch"
    case, = observed["cases"]
    a, b = case["baseline"], case["candidate"]
    assert [a["ttft_p95_ms"], b["ttft_p95_ms"]] == [120, 50] and a["ttft_goodput"]["met"] == 1
    assert [a["output_tokens_per_second"], b["output_tokens_per_second"]] == pytest.approx([8,16/1.5])
    assert [a["gpu_seconds_per_success"], b["gpu_seconds_per_success"]] == [1, 1.5]
    assert [a["elapsed_seconds"], b["elapsed_seconds"]] == [2, 1.5]
    assert [a["gpu_count"],b["gpu_count"]] == [1,2] and a["successful"] == b["successful"] == 2
    assert "uuid-" not in json.dumps(observed)


def test_deployment_comparison_rejects_invalid_ids_and_handles_missing_jobs_or_old_schema(tmp_path):
    from pilot_infra.deployment_comparison import compare_runs
    from pilot_infra.service import InfraService

    service = InfraService(tmp_path)
    args = {"baseline_job_id": "a" * 32, "candidate_job_id": "b" * 32}
    assert compare_runs(service, args)["reason"] == "job_not_found"
    for invalid in [None, {}, {**args, "candidate_job_id": "../job"}, {**args, "candidate_job_id": "B"*32}, {**args, "other": 1}]:
        with pytest.raises(ValueError):
            compare_runs(service, invalid)
    assert compare_runs(service, {**args, "candidate_job_id": args["baseline_job_id"]})["reason"] == "same_job"
    with service.store.db() as db:
        db.execute("DROP TABLE operations")
    assert compare_runs(service, args)["reason"] == "evidence_missing"


def test_all_truncated_generations_keep_failed_requests_and_no_measured_token_rate():
    cases = [{"ok": False, "input_tokens": 464, "output_tokens": 46} for _ in range(4)]
    summary = summarize(cases, 5, ttft_slo_ms=500)
    assert summary["attempted"] == summary["failed"] == 4
    assert summary["successful"] == summary["requests_per_second"] == 0
    assert summary["output_tokens_per_second"] is None
    assert summary["ttft_goodput"]["requests_per_second"] == 0


@pytest.mark.parametrize("defect", ["none", "select_new_target", "target_changed", "missing_raw", "tampered_rate", "missing_ttft",
                                   "dropped_summary", "failed_request", "warmup_only"])
def test_slo_comparison_recomputes_goodput_for_the_same_approved_target_and_timed_requests(defect):
    matrix = {"input_lengths": [64], "concurrency": [2], "requests_per_case": 2}
    def run(name, times, elapsed):
        raw = [{"ok": True, "ttft_ms": t, "output_tokens": 8} for t in times]
        case = {"input_length": 64, "concurrency": 2, "input_payload_digests": ["a" * 64, "b" * 64],
                "warmup": [{"ok": True, "ttft_ms": 1}], "rows": raw, **summarize(raw, elapsed, ttft_slo_ms=100)}
        return {"candidate_id": name, "job_id": name, "gates": {"quality": True}, "cases": [case]}
    a, b = run("first", [70, 110], 2), run("second", [10, 100], 2.5)
    c = b["cases"][0]
    if defect == "target_changed":
        c["ttft_goodput"]["ttft_slo_ms"] = 99
    elif defect == "tampered_rate":
        c["ttft_goodput"]["requests_per_second"] = 1
    elif defect == "missing_raw":
        del c["rows"]
    elif defect == "missing_ttft":
        c["rows"][1]["ttft_ms"] = None
    elif defect == "dropped_summary":
        del c["ttft_goodput"]
    elif defect == "failed_request":
        c["rows"][0]["ok"] = False
    elif defect == "warmup_only":
        c["warmup"], c["rows"] = c["rows"], []
    verdict = compare_measurements(a, b, matrix, ttft_slo_ms=90 if defect == "select_new_target" else 100)
    if defect == "none":
        pair = verdict["cases"][0]["ttft_goodput"]
        assert verdict["status"] == "paired_observation" and pair["met"] == {"baseline": 1, "candidate": 2}
        assert pair["ttft_slo_ms"] == 100 and pair["requests_per_second"] == pytest.approx({"baseline": .5, "candidate": .8, "delta": .3})
    else:
        assert verdict["status"] == "not_comparable" and verdict["reason"] == "ttft_goodput_unconfirmed" and not verdict["cases"]


@pytest.mark.parametrize("defect", ["none", "remote_role", "legacy", "count_only", "device_changed", "bad_ids", "duplicate_ids",
                                   "bool_id", "unverified", "restarted", "missing_duration", "different_runtime"])
def test_gpu_allocation_budget_needs_frozen_devices_and_measured_wall_time(defect):
    from pilot_infra.metrics import allocated_gpu_count, gpu_seconds_per_success

    ids = [7, 4]
    identity = {"passed": True, "runtime": "docker", "checks": {"devices": True}}
    case = {"input_length": 64, "concurrency": 2, "input_payload_digests": ["a" * 64, "b" * 64],
            "attempted": 2, "successful": 2, "metric_samples": {"ttft": 2}, "ttft_p95_ms": 10, "output_tokens_per_second": 3,
            "elapsed_seconds": 2}
    a = {"candidate_id": "a", "job_id": "job-a", "gates": {"quality": True, "identity": True}, "identity": identity, "cases": [case]}
    b = deepcopy(a)
    b.update(candidate_id="b", job_id="job-b")
    b["cases"][0]["elapsed_seconds"] = 1.5
    if defect == "remote_role":
        b["identity"].update(runtime="remote-docker", gpu_ids=ids)
    elif defect == "legacy":
        b.pop("identity")
    elif defect == "count_only":
        b["identity"].update(runtime="remote-docker", gpu_count=2)
    elif defect == "device_changed":
        b["identity"].update(runtime="remote-docker", gpu_ids=[7, 3])
    elif defect == "bad_ids":
        ids = [-1, 4]
    elif defect == "duplicate_ids":
        ids = [7, 7]
    elif defect == "bool_id":
        ids = [1, 4]
        b["identity"].update(runtime="remote-docker", gpu_ids=[True, 4])
    elif defect == "unverified":
        b["identity"]["checks"]["devices"] = False
    elif defect == "restarted":
        b["gates"]["identity"] = False
    elif defect == "missing_duration":
        b["cases"][0].pop("elapsed_seconds")
    elif defect == "different_runtime":
        b["identity"]["runtime"] = "process"
    matrix = {"input_lengths": [64], "concurrency": [2], "requests_per_case": 2}
    paired = compare_measurements(a, b, matrix, gpu_ids=ids)["cases"][0]
    if defect in ("none", "remote_role"):
        assert paired["allocated_gpu_count"] == 2
        assert paired["gpu_seconds_per_success"] == {"baseline": 2, "candidate": 1.5, "delta": -.5}
    else:
        assert "gpu_seconds_per_success" not in paired and "allocated_gpu_count" not in paired
    assert gpu_seconds_per_success({"elapsed_seconds": 2, "successful": 0}, allocated_gpu_count(identity, ids)) is None


@pytest.mark.parametrize("defect, reason", [
    (None, None), ("quality", "quality_gate_failed"), ("payload", "unmatched_input_payloads"),
    ("short", "incomplete_measurements"), ("missing", "missing_metric"), ("dropped", "workload_matrix_mismatch"),
    ("protocol", "metrics_protocol_mismatch"), ("quality_set", "quality_set_mismatch"), ("custom_baseline", "quality_set_mismatch")])
def test_comparison_aligns_cases_and_never_ranks_unpaired_or_incomplete_data(defect, reason):
    workload = {"input_lengths": [64, 256], "concurrency": [1], "requests_per_case": 2}
    cases = [{"input_length": length, "concurrency": 1, "attempted": 2, "successful": 2, "metric_samples": {"ttft": 2},
              "input_payload_digests": ["a" * 64, "b" * 64], "ttft_p95_ms": 14, "output_tokens_per_second": 50}
             for length in workload["input_lengths"]]
    a = {"candidate_id": "c1", "job_id": "first", "cases": cases, "gates": {"quality": True}}
    b = {**deepcopy(a), "candidate_id": "c2", "job_id": "second"}
    b["cases"].reverse()
    b["cases"][1].update(ttft_p95_ms=10, output_tokens_per_second=57)
    if defect == "quality":
        b["gates"]["quality"] = False
    elif defect in {"quality_set", "custom_baseline"}:
        from pilot_infra.benchmark import quality_scope

        cases = [{"prompt": "status", "expected_sha256": "a" * 64}]
        a["quality_set"] = quality_scope({"quality_cases": cases})
        if defect == "quality_set":
            workload["quality_cases"] = cases
            b["quality_set"] = quality_scope({"quality_cases": [{**cases[0], "expected_sha256": "b" * 64}]})
    elif defect == "payload":
        b["cases"][0]["input_payload_digests"].reverse()
    elif defect == "short":
        b["cases"][1]["metric_samples"]["ttft"] = 1
    elif defect == "missing":
        b["cases"][0].pop("output_tokens_per_second")
    elif defect == "dropped":
        b["cases"].pop()
    elif defect == "protocol":
        a["metrics_protocol"] = "pilot-client-inference-metrics-v1"
        b["metrics_protocol"] = "pilot-client-inference-metrics-v2"
    result = compare_measurements(a, b, workload)
    assert result["reason"] == reason
    if reason:
        assert result["status"] == "not_comparable" and not result["cases"]
    else:
        assert result["status"] == "paired_observation" and result["concurrency_verified"] is False
        assert result["cases"][0]["input_length"] == 64
        assert result["cases"][0]["ttft_p95_ms"] == {"baseline": 14, "candidate": 10, "delta": -4}
        assert result["cases"][0]["output_tokens_per_second"]["delta"] == 7


@pytest.mark.parametrize(("path", "native", "payload"), [
    ("/v1/chat/completions", False, {"messages": []}),
    ("/v1/chat/completions", False, {"user": "existing-user"}),
    ("/v1/completions", False, {"prompt": [42]}),
    ("/generate", True, {"input_ids": [42]}),
])
def test_client_request_ids_match_receipts_for_success_and_failure(monkeypatch, path, native, payload):
    calls = []
    frames = ('data: {"text":"OK","meta_info":{"completion_tokens":1}}' if native else
              'data: {"choices":[{"text":"OK"}],"usage":{"completion_tokens":1}}')
    def handler(req):
        calls.append((req.headers["x-request-id"], json.loads(req.content)))
        return httpx.Response(200 if len(calls) == 1 else 503, text=frames + "\n\ndata: [DONE]\n\n")

    original = httpx.AsyncClient
    transport = httpx.MockTransport(handler)
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient",
                        lambda **kwargs: original(transport=transport, **kwargs))
    rows = [request("http://fixture.invalid" + path, payload, sglang_native=native) for _ in range(2)]
    assert [row["ok"] for row in rows] == [True, False]
    assert rows[0]["client_request_id"] != rows[1]["client_request_id"]
    for row, (header, body) in zip(rows, calls, strict=True):
        assert UUID(header).version == 4 and UUID(header).hex == row["client_request_id"]
        assert row["started_at"] <= row["finished_at"]
        expected = {**payload, "stream": True}
        if path == "/v1/chat/completions":
            expected.setdefault("user", header)
        assert body == expected
    assert "stream" not in payload
    if path == "/v1/chat/completions" and "messages" in payload:
        assert "user" not in payload


@pytest.mark.parametrize("native, end_frame", [
    (False, {"error": {"message": "engine stopped"}}),
    (False, {"choices": [{"finish_reason": "error", "delta": {}}]}),
    (True, {"text": "partial", "meta_info": {"finish_reason": {"type": "abort"}, "completion_tokens": 2}}),
])
def test_partial_stream_with_engine_error_never_contributes_a_success(monkeypatch, native, end_frame):
    text = ({"text": "partial", "meta_info": {"completion_tokens": 2}} if native
            else {"choices": [{"text": "partial"}], "usage": {"completion_tokens": 2}})
    frames = "".join("data: " + json.dumps(frame) + "\n\n" for frame in (text, end_frame)) + "data: [DONE]\n\n"
    original = httpx.AsyncClient
    transport = httpx.MockTransport(lambda req: httpx.Response(200, text=frames))
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient", lambda **kw: original(transport=transport, **kw))
    row = request("http://fixture.invalid", {}, sglang_native=native)
    assert row["ok"] is False and row["events"][-1] == end_frame


def test_native_usage_trailer_finishes_at_done_without_waiting_for_socket_close(monkeypatch):
    import asyncio

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b'data: {"text":"A","meta_info":{"prompt_tokens":3}}\n\n'
            yield b'data: {"meta_info":{"completion_tokens":1,"finish_reason":{"type":"length"}}}\n\n'
            yield b'data: [DONE]\n\n'
            await asyncio.Event().wait()

    original = httpx.AsyncClient
    transport = httpx.MockTransport(lambda req: httpx.Response(200, stream=Stream()))
    monkeypatch.setattr("pilot_infra.inference_http.httpx.AsyncClient", lambda **kw: original(transport=transport, **kw))
    row = request("http://fixture.invalid", {}, sglang_native=True, timeout=1)
    assert row["ok"] is True and row["output"] == "A"
    assert row["input_tokens"] == 3 and row["output_tokens"] == 1


def test_failed_requests_remain_in_rate_denominator_and_missing_metrics_stay_missing():
    rows = [
        {"ok": True, "output_tokens": 8, "ttft_ms": 10, "latency_ms": 100, "tpot_estimate_ms": 8},
        {"ok": False, "output_tokens": 99, "error": "timeout", "ttft_ms": 999},
        {"ok": True, "output_tokens": 12, "ttft_ms": 30, "latency_ms": 200},
        {"ok": False, "error": "incomplete stream"},
    ]
    result = summarize(rows, 2)
    assert result["attempted"] == 4 and result["successful"] == 2
    assert result["failure_rate"] == .5 and result["requests_per_second"] == 1
    assert result["output_tokens_per_second"] == 10
    assert result["ttft_p50_ms"] == 20 and result["ttft_p95_ms"] == 30
    assert result["latency_p95_ms"] == 200
    assert result["metric_samples"] == {"ttft": 2, "latency": 2, "tpot_estimate": 1}
    assert summarize([], 0)["failure_rate"] is None
    assert summarize([{"ok": True, "ttft_ms": float('nan')}], 1)["ttft_p95_ms"] is None


def test_no_slo_never_claims_performance_target_attainment():
    cases = [summarize([{"ok": True, "ttft_ms": value}], 1) for value in (10, 50)]
    assert target_assessment(cases, True, None)["status"] == "inconclusive"
    assert target_assessment(cases, True, 50)["status"] == "passed"
    assert target_assessment(cases, True, 49)["status"] == "failed"
    assert target_assessment(cases, False, 100)["status"] == "failed"
    assert target_assessment([], True, 100)["status"] == "failed"
    assert target_assessment([{"ttft_p95_ms": None}], True, 100)["status"] == "failed"


def test_ttft_goodput_uses_each_success_and_the_whole_measured_window():
    rows = [{"ok": True, "ttft_ms": 5}, {"ok": True, "ttft_ms": 10},
            {"ok": True, "ttft_ms": 15}, {"ok": False, "ttft_ms": 3}]
    case = summarize(rows, 4, ttft_slo_ms=10)
    assert case["requests_per_second"] == .75
    assert case["ttft_goodput"] == {
        "ttft_slo_ms": 10, "met": 2, "exceeded": 1, "unmeasured": 0, "failed": 1,
        "requests_per_second": .5,
    }
    assert "ttft_goodput" not in summarize(rows, 4)
    assert summarize(rows, 0, ttft_slo_ms=10)["ttft_goodput"]["requests_per_second"] is None
    assert summarize([{"ok": False}], 2, ttft_slo_ms=10)["ttft_goodput"]["requests_per_second"] == 0
    assert summarize([], 2, ttft_slo_ms=10)["ttft_goodput"]["requests_per_second"] is None


@pytest.mark.parametrize("missing", [None, float("nan"), -1, True])
def test_missing_successful_measurements_cannot_prove_goodput_or_the_p95_target(missing):
    rows = [{"ok": True, "ttft_ms": 3, "output_tokens": 12},
            {"ok": True, "ttft_ms": missing, "output_tokens": missing}]
    case = summarize(rows, 1, ttft_slo_ms=5)
    assert case["ttft_p95_ms"] == 3 and case["metric_samples"]["ttft"] == 1
    assert case["output_tokens_per_second"] is None
    assert case["ttft_goodput"]["met"] == 1 and case["ttft_goodput"]["unmeasured"] == 1
    assert case["ttft_goodput"]["requests_per_second"] is None
    assert target_assessment([case], True, 5)["status"] == "failed"


@pytest.mark.parametrize("native", [False, True])
def test_tpot_estimate_excludes_slow_usage_and_done_trailers(monkeypatch, native):
    if native:
        events = [{"text": "A"}, {"text": "AB", "meta_info": {"completion_tokens": 4, "prompt_tokens": 8}}]
    else:
        events = [{"choices": [{"delta": {"content": "A"}}]}, {"choices": [{"delta": {"content": "B"}}]},
                  {"choices": [], "usage": {"completion_tokens": 4, "prompt_tokens": 8}}]
    data = ''.join('data: ' + json.dumps(item) + '\n\n' for item in events) + 'data: [DONE]\n\n'
    original = httpx.AsyncClient
    mocked = httpx.MockTransport(lambda req: httpx.Response(200, text=data))
    monkeypatch.setattr('pilot_infra.inference_http.httpx.AsyncClient',
                        lambda **kwargs: original(transport=mocked, **kwargs))
    stamps = iter([0, .01, .04, .2])
    monkeypatch.setattr('pilot_infra.inference_http.time', SimpleNamespace(
        time=time.time, perf_counter=lambda: next(stamps)))
    result = request('http://fixture.invalid/generate', {}, sglang_native=native)
    assert result['ok'] and result['output'] == 'AB'
    assert result['ttft_ms'] == pytest.approx(10)
    assert result['latency_ms'] == pytest.approx(200)
    assert result['tpot_estimate_ms'] == pytest.approx(10)
    assert result['content_chunks'] == 2


def test_single_batched_content_chunk_cannot_claim_token_latency(monkeypatch):
    data = 'data: {"choices":[{"text":"ABCD"}],"usage":{"completion_tokens":4,"prompt_tokens":8}}\n\ndata: [DONE]\n\n'
    original = httpx.AsyncClient
    mocked = httpx.MockTransport(lambda req: httpx.Response(200, text=data))
    monkeypatch.setattr('pilot_infra.inference_http.httpx.AsyncClient',
                        lambda **kwargs: original(transport=mocked, **kwargs))
    result = request('http://fixture.invalid/v1/completions', {})
    assert result['ok'] and result['content_chunks'] == 1
    assert result['tpot_estimate_ms'] is None
