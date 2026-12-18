import hashlib
import json
import math
import re
import sqlite3
import uuid
from types import SimpleNamespace

from . import benchmark
from .asset_service import validated_runtime_fingerprint
from .container_runtime import runtime_digest
from .engine import QUALITY, VLLMEngine
from .fleet_worker import (
    layout_observer_available,
    pcp_cuda_device,
    pid_limit_matches,
    scheduler_args,
    uses_mla_pcp,
)
from .inference_http import GenerationStream, cached_input_tokens
from .metrics import allocated_gpu_count, gpu_seconds_per_success, summarize
from .parallel_layout import layout_reference, single_layout
from .parallel_measurement import layout_protocol, pcp_capacity_for_plan, verify_layout
from .resource_contracts import PROPOSAL_SCOPE_FIELDS, check_cpu_affinity
from .store import digest


class Incomparable(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise Incomparable(reason)


def sha(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None


def read_artifact(path, max_bytes):
    if max_bytes is None:
        return path.read_bytes()
    with path.open("rb") as stream:
        data = stream.read(max_bytes + 1)
    require(len(data) <= max_bytes, "evidence_too_large")
    return data


def read_result(store, task_id, job, max_bytes=None):
    path = store.path(task_id, f"jobs/{job['id']}/result.json")
    require(path.is_file(), "evidence_missing")
    content = read_artifact(path, max_bytes)
    saved = json.loads(job["data"])["result"]
    require(hashlib.sha256(content).hexdigest() == saved.get("evidence_sha256"), "evidence_changed")
    return json.loads(content)


def approved_environment(db, task_id, plan, observed):
    row = db.execute(
        "SELECT g.data,p.data,o.data FROM resource_grants g "
        "JOIN resource_proposals p ON p.id=g.proposal_id "
        "JOIN resource_observations o ON o.id=json_extract(p.data,'$.observation_id') "
        "WHERE g.id=? AND g.task_id=?", (plan["authorization_id"], task_id),
    ).fetchone()
    require(row, "approval_mismatch")
    grant, proposal, observation = map(json.loads, row)
    assets = proposal["assets"]
    require(proposal["decision"] == "allowed-once" and proposal["status"] == "activated"
            and proposal["digest"] == digest({k: proposal[k] for k in PROPOSAL_SCOPE_FIELDS if k in proposal})
            and grant["plan_digest"] == digest(proposal["plan"]) and proposal["plan"] == {**plan, "authorization_id": None}
            and grant["assets_digest"] == digest(assets) and digest(grant["limits"]) == digest(proposal["limits"])
            and grant["task_id"] == proposal["task_id"] == task_id
            and grant["id"] == proposal["grant_id"] == plan["authorization_id"] and grant["proposal_id"] == proposal["id"]
            and grant["server_id"] == proposal["server_id"] == observation["server_id"] == plan["machine_id"]
            and all(grant[k] == proposal[k] for k in ("root_session", "server_revision", "policy_revision"))
            and proposal["observation_digest"] == observation["digest"] == digest({k: v for k, v in observation.items() if k != "digest"})
            and proposal["decided_at"] <= observed < grant["expires_at"]
            and (not grant["revoked"] or observed <= grant["revoked_at"]), "approval_mismatch")
    evidence = proposal.get("recommendation_evidence") or {}
    if evidence.get("pid_parent_sha256") or "deployment_pid_binding" in grant:
        from .fleet_worker import deployment_pid_binding

        parent = deployment_pid_binding(observation.get("pid_headroom"), grant["limits"].get("pid_limit"),
                                        observation["identity"]["machine_fingerprint"])
        require(parent and grant["deployment_pid_binding"] == parent and digest(parent) == evidence.get("pid_parent_sha256")
                and evidence["single_node_pid_limit"] == grant["limits"]["pid_limit"], "approval_mismatch")
    replay = evidence.get("calibration_replay")
    if replay or grant.get("calibration_replay_sha256"):
        require(replay and sha(evidence.get("collector_sha256")) and proposal.get("decision_source") == "owner-web"
                and grant.get("calibration_replay_sha256") == digest([replay, evidence["collector_sha256"], evidence.get("calibration_replay_after")])
                and plan["kind"] == "capacity_calibration" and evidence.get("single_node_pid_limit")
                and plan["serving"].get("weight_load_mode") == "sequential", "approval_mismatch")
    pid_source = evidence.get("pid_limit_failure")
    if pid_source or grant.get("pid_limit_failure_sha256"):
        require(pid_source and grant.get("pid_limit_failure_sha256") == digest(pid_source) and proposal.get("decision_source") == "owner-web"
                and grant.get("pid_limit_failure_task_id") == pid_source["task_id"]
                and plan["kind"] == "capacity_calibration" and grant["limits"].get("pid_limit") == 640, "approval_mismatch")
    try:
        check_cpu_affinity(grant["limits"], observation.get("cpu"))
        if uses_mla_pcp(assets["image"], plan.get("serving", {})):
            from .resource_service import VLLM_MLA_PCP_CAPACITY_RULE, observed_pcp_placement

            placement = observed_pcp_placement(observation, plan)
            capacity = pcp_capacity_for_plan(plan, assets["model"], assets["image"])
            require(proposal.get("capacity_rule") == VLLM_MLA_PCP_CAPACITY_RULE and capacity
                    and digest(proposal.get("mla_pcp_capacity")) == digest(capacity)
                    and digest(grant.get("mla_pcp_min_instance_mib")) == digest(capacity["planning_instance_mib_per_rank"])
                    and digest(grant.get("mla_pcp_placement")) == digest(proposal.get("mla_pcp_placement")) == digest(placement), "approval_mismatch")
    except ValueError as exc:
        raise Incomparable("approval_mismatch") from exc
    return assets, grant["limits"], observation


def device_identity(observation, identity, gpu_ids):
    require(gpu_ids and allocated_gpu_count(identity, gpu_ids) == len(gpu_ids)
            and observation["identity"]["machine_fingerprint"] == identity["machine_identity"]
            and sha(identity["machine_identity"]) and bool(identity["boot_id"]), "device_mismatch")
    devices, kind = physical_devices(observation, gpu_ids)
    if observation["accelerator_platform"] == "cuda":
        require(identity.get("cuda_visible_devices_sha256") == digest([devices[i] for i in gpu_ids])
                and sha(identity.get("cuda_driver_binding_sha256")), "device_mismatch")
    return devices, kind


def physical_devices(observation, gpu_ids):
    platform = observation["accelerator_platform"]
    cards = {gpu["index"]: gpu for gpu in observation["gpus"]}
    require(platform in ("musa", "cuda") and len(cards) == len(observation["gpus"])
            and all(i in cards and cards[i]["platform"] == platform and cards[i].get("uuid")
                    and (platform != "cuda" or cards[i]["uuid"].startswith("GPU-"))
                    and cards[i].get("name") and cards[i].get("driver") and type(cards[i].get("total_mib")) in (int, float)
                    and 0 < cards[i]["total_mib"] < math.inf for i in gpu_ids),
            "device_mismatch")
    types = {(cards[i]["name"], cards[i]["driver"], cards[i]["total_mib"]) for i in gpu_ids}
    devices = {i: cards[i]["uuid"] for i in gpu_ids}
    require(len(types) == 1 and len(set(devices.values())) == len(devices), "device_mismatch")
    return devices, types.pop()


def runtime_conditions(image):
    env, stack = image["environment"], image["stack_recipe"]
    fingerprint = validated_runtime_fingerprint(image.get("runtime_fingerprint"), image["digest"])
    require(fingerprint, "runtime_evidence_missing")
    return (fingerprint["runtime_sha256"], env["packages"], env["modules"], env.get("python_path"),
            env.get("cli_diagnostics", {}).get("sglang_model_class_import", {}).get("loaded_kernel"),
            image.get("driver_mounts", []), {k: stack[k] for k in
            ("architecture", "platform", "engine", "device_templates", "shared_devices")}, stack.get("python_path"))


def frozen_conditions(assets, limits, plan, candidate, result, *, placement=False):
    model, image = assets["model"], assets["image"]
    identity, manifest, stack = result["identity"], model["manifest"], image["stack_recipe"]
    environment = image["environment"]
    platform = image["platform"]
    engine = image["engine"]
    require(stack["platform"] == platform and platform in ("musa", "cuda") and stack["engine"] == identity["engine"] == engine
            and (engine == "sglang" or layout_observer_available(image, plan["serving"])
                 or placement and engine == "vllm" and platform == "cuda" and not plan["serving"].get("parallel"))
            and image["backend"] == "docker" and identity["runtime"] == "remote-docker",
            "unsupported_runtime")
    filenames = {f["path"] for f in manifest["files"]}
    require(model["id"] == plan["model_asset"] == candidate["model_asset"]
            and image["id"] == plan["image_asset"] == candidate["image_asset"]
            and model["server_id"] == image["server_id"] == plan["machine_id"]
            and model["manifest_digest"] == candidate["model_manifest_digest"] == identity["model_manifest"] == manifest["digest"]
            and any(name.endswith(".safetensors") for name in filenames)
            and ("tokenizer.json" in filenames or any(name.endswith(".model") for name in filenames))
            and digest(manifest["files"]) == manifest["digest"]
            and image["digest"] == candidate["image_digest"] == identity["image"]
            and candidate["runtime_digest"] == runtime_digest(image)
            and candidate.get("runtime_packages_sha256") == environment.get("runtime_packages_sha256")
            and (not environment.get("runtime_packages_sha256") or sha(environment["runtime_packages_sha256"])),
            "asset_mismatch")
    packages = ("torch", "torch_musa", engine) if platform == "musa" else ("torch", engine)
    target = environment.get("probe_model")
    require(all(environment["modules"].get(k) is True and environment["packages"].get(k) for k in packages)
            and (not target or target["manifest_digest"] == manifest["digest"])
            and (platform == "cuda" and sha(identity.get("cuda_driver_binding_sha256")) or
                 platform == "musa" and environment.get("probe_accelerator") == "musa" and target
                 and all(environment["cli_checks"].get(k) is True for k in ("sglang_runtime_import", "sglang_model_class_import"))),
            "runtime_evidence_missing")
    cpu_ids = limits.get("cpu_ids")
    effective = identity.get("effective_cpu_ids")
    require(effective == cpu_ids and (cpu_ids is None or
            (identity["checks"].get("cpu_set") is True and isinstance(effective, list)
             and all(type(n) is int for n in effective))), "configuration_mismatch")
    page_size = plan["serving"].get("page_size")
    observed_page = identity.get("effective_page_size")
    if page_size is not None or observed_page is not None:
        require(type(page_size) is int and type(observed_page) is int and observed_page == page_size == 1
                and identity["checks"].get("page_size") is True, "configuration_mismatch")
    pid_limit = limits.get("pid_limit")
    try:
        verified_pids = pid_limit_matches(identity, pid_limit)
    except ValueError as exc:
        raise Incomparable("approval_mismatch") from exc
    require(verified_pids, "configuration_mismatch")
    require(result["protocol"] == benchmark.quality_protocol(plan["workload"], engine)
            and result["metrics_protocol"] in {benchmark.LEGACY_METRICS, benchmark.PRECISE_METRICS}
            and result["protocol_digest"] == benchmark.identity(plan["workload"])
            and result["cache_policy"].get("mode") == plan["workload"]["cache_mode"]
            and result["cache_policy"].get("seed") == plan["workload"]["seed"]
            and sha(result["adapter_digest"]) and digest(candidate["serving"]) == digest(plan["serving"])
            and type(identity.get("jit_compile_jobs")) is type(plan["serving"].get("jit_compile_jobs"))
            and identity.get("jit_compile_jobs") == plan["serving"].get("jit_compile_jobs"), "configuration_mismatch")
    return {
        "metrics_protocol": result["metrics_protocol"],
        "node": (plan["machine_id"], identity["machine_identity"], identity["boot_id"]),
        "assets": (manifest["digest"], image["digest"], environment.get("runtime_packages_sha256")),
        "runtime": (runtime_conditions(image), identity.get("cuda_driver_binding_sha256")),
        "settings": (plan["serving"], plan["workload"], plan["ttft_slo_ms"], plan["performance_required"],
                     {k: limits[k] for k in ("cpu_cores", "memory_gib", "disk_gib")}, effective, pid_limit,
                     candidate["source_sha256"], result["adapter_digest"]),
    }


def peak_client_concurrency(rows):
    if not rows:
        return 0
    clock, batch = rows[0].get("client_clock_id"), rows[0].get("batch_id")
    return benchmark.peak_concurrency(benchmark.request_interval(row, clock, batch) for row in rows)


def verify_quality(result, plan):
    if plan["workload"].get("quality_cases"):
        try:
            benchmark.verify_quality_set(result, plan["workload"], plan["model_asset"], plan["serving"])
        except (TypeError, ValueError, KeyError) as exc:
            raise Incomparable("quality_failed") from exc
        return
    quality = result["quality"]
    require("quality_set" not in result and len(quality) == len(QUALITY), "quality_failed")
    for row, (prompt, check) in zip(quality, QUALITY, strict=True):
        replay = GenerationStream(model=plan["model_asset"])
        try:
            for event in row["events"]:
                require(event.get("model") == plan["model_asset"], "quality_failed")
                replay.accept(event)
        except ValueError as exc:
            raise Incomparable("quality_failed") from exc
        require(row["ok"] is True and row["passed"] is True and row["prompt"] == prompt
                and row["output"] == replay.output and check(replay.output), "quality_failed")


def measured_cases(result, plan, model, gpu_count, started):
    try:
        peaks = benchmark.batch_concurrency(result, plan["workload"])
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        reason = str(exc) if isinstance(exc, ValueError) else "incomplete_measurements"
        raise Incomparable(reason) from exc
    verify_quality(result, plan)
    require(result["gates"]["quality"] is True and result["gates"]["test_complete"] is True, "incomplete_measurements")
    workload = plan["workload"]
    matrix = {(length, concurrency) for length in workload["input_lengths"] for concurrency in workload["concurrency"]}
    output = {}
    samples = list(result["quality"])
    vllm = result.get("protocol") == benchmark.quality_protocol(workload, "vllm")
    for case in result["cases"]:
        length, concurrency = key = case["input_length"], case["concurrency"]
        require(key in matrix and key not in output, "workload_mismatch")
        expected = workload["max_new_tokens"]
        rows, warm = case["rows"], case["warmup"]
        require(len(warm) == 2 and len(rows) == workload["requests_per_case"] and case["expected_output_tokens"] == expected,
                "incomplete_measurements")
        require(len(rows) >= concurrency, "concurrency_unverified")
        base = {"sampling_params": {"max_new_tokens": expected, "temperature": 0, "ignore_eos": True}}
        if vllm:
            base = VLLMEngine.performance_payload(SimpleNamespace(model={"id": plan["model_asset"]}), length, workload)
        upper = benchmark.model_vocabulary(model)
        hashes = [digest(benchmark.payload(base, length, workload, f"{concurrency}:sample-{i}", upper)) for i in range(len(rows))]
        require(hashes == case["input_payload_digests"], "workload_mismatch")
        if "warmup_payload_digests" in case:
            require(case["warmup_payload_digests"] == [digest(benchmark.payload(base, length, workload, f"{concurrency}:warmup-{i}", upper))
                                                        for i in range(len(warm))], "workload_mismatch")
        for row in [*warm, *rows]:
            samples.append(row)
            replay = GenerationStream(native=not vllm, model=plan["model_asset"] if vllm else None)
            try:
                for event in row["events"]:
                    if vllm:
                        require(event.get("model") == plan["model_asset"], "incomplete_measurements")
                    replay.accept(event)
            except ValueError as exc:
                raise Incomparable("incomplete_measurements") from exc
            cached = row.get("cached_input_tokens")
            usage = replay.usage
            require(row["ok"] is True and replay.output and replay.output == row["output"]
                    and row["input_tokens"] == usage.get("prompt_tokens") == length
                    and type(usage.get("completion_tokens")) is int and row["output_tokens"] == usage["completion_tokens"] == expected
                    and (type(cached) is int and 0 <= cached <= length or vllm and cached is None and workload["cache_mode"] == "cold")
                    and cached == cached_input_tokens(usage)
                    and all(type(row[k]) in {int, float} and math.isfinite(row[k]) for k in ("ttft_ms", "latency_ms", "started_at", "finished_at"))
                    and 0 <= row["ttft_ms"] <= row["latency_ms"] and 0 < row["started_at"] <= row["finished_at"],
                    "incomplete_measurements")
        peak = peaks[key]
        elapsed = case["elapsed_seconds"]
        require((result.get("metrics_protocol") == benchmark.PRECISE_METRICS or elapsed <= result["observed_at"] - started)
                and elapsed >= max(r["latency_ms"] for r in rows) / 1000, "incomplete_measurements")
        metrics = summarize(rows, elapsed, ttft_slo_ms=plan["ttft_slo_ms"])
        output[key] = {k: metrics[k] for k in ("attempted", "successful", "elapsed_seconds", "ttft_p95_ms", "latency_p95_ms", "output_tokens_per_second")}
        output[key].update(warmup_attempted=len(warm), peak_client_concurrency=peak, gpu_count=gpu_count,
                           gpu_seconds_per_success=gpu_seconds_per_success(metrics, gpu_count))
        output[key]["cached_input_tokens"] = {"warmup": [r["cached_input_tokens"] for r in warm],
                                            "measured": [r["cached_input_tokens"] for r in rows]}
        if "ttft_goodput" in metrics:
            output[key]["ttft_goodput"] = metrics["ttft_goodput"]
    client_ids, server_ids = set(), set()
    for sample in samples:
        require(started <= sample["started_at"] <= sample["finished_at"] <= result["observed_at"], "incomplete_measurements")
        client = sample["client_request_id"]
        stream_ids = {event.get("id") or event.get("meta_info", {}).get("id") for event in sample["events"]}
        require(isinstance(client, str) and re.fullmatch("[a-f0-9]{12}4[a-f0-9]{3}[89ab][a-f0-9]{15}", client)
                and client not in client_ids and len(stream_ids) == 1 and None not in stream_ids
                and all(isinstance(i, str) and 0 < len(i) <= 200 for i in stream_ids) and not server_ids & stream_ids,
                "incomplete_measurements")
        client_ids.add(client)
        server_ids.update(stream_ids)
    require(set(output) == matrix, "workload_mismatch")
    return output, client_ids | server_ids


def load_run(service, db, summary, *, max_bytes=None, optimization=None, operator_module=False, placement=False):
    job_id = summary["job_id"]
    job = db.execute("SELECT * FROM operations WHERE id=?", (job_id,)).fetchone()
    require(job, "job_not_found")
    task_id = job["task_id"]
    data = json.loads(job["data"])
    require(isinstance(task_id, str) and re.fullmatch("[0-9a-f]{32}", task_id)
            and job["action"] == "test" and job["status"] == "completed" and data["consumer_task_id"] == task_id, "job_not_eligible")
    cid = data["candidate_id"]
    require(isinstance(cid, str) and re.fullmatch("c[1-9][0-9]*", cid), "candidate_mismatch")
    task = db.execute("SELECT plan,state FROM tasks WHERE id=?", (task_id,)).fetchone()
    plan, state = map(json.loads, task)
    require(plan["kind"] == "deploy_verify" and not plan["target_task_id"] and bool(plan["engine_source_profile"]) == operator_module
            and (not operator_module or optimization and plan["workload"].get("operator_profile")), "job_not_eligible")
    summary.update(task_id=task_id, candidate_id=cid)
    result = read_result(service.store, task_id, job, max_bytes)
    if plan["workload"].get("operator_profile") and not operator_module:
        from .service_profile import require_profile_gate, review_profile

        require_profile_gate(review_profile(service, db, service.store.get(task_id), job_id, None))
    require(result["job_id"] == job_id and result["candidate_id"] == data["candidate_id"]
            and data["result"] in state["experiments"] and 0 < data["started_epoch"] <= result["observed_at"] <= data["ended_epoch"],
            "evidence_changed")
    change = db.execute(
        "SELECT * FROM operations WHERE task_id=? AND rowid<(SELECT rowid FROM operations WHERE id=?) "
        "AND action IN ('launch','rollback','stop') AND json_extract(data,'$.dispatch_state') IS NOT 'not_started' ORDER BY rowid DESC LIMIT 1",
        (task_id, job_id),
    ).fetchone()
    require(change and change["action"] == "launch" and change["status"] == "completed" and isinstance(change["id"], str)
            and re.fullmatch("[a-f0-9]{32}", change["id"]), "launch_mismatch")
    launch = json.loads(change["data"])
    identity = result["identity"]
    require(launch["candidate_id"] == data["candidate_id"] and launch["consumer_task_id"] == task_id
            and 0 < launch["started_epoch"] <= launch["ended_epoch"] <= data["started_epoch"]
            and data.get("owner_launch_job_id", change["id"]) == result.get("launch_job_id", change["id"]) == change["id"]
            and digest(read_result(service.store, task_id, change, max_bytes)["identity"]) == digest(identity) and identity["passed"] is True
            and result["gates"]["identity"] is True and identity.get("started_at") and identity.get("container_id")
            and identity["launch_operation"] == uuid.uuid5(uuid.NAMESPACE_URL, "pilot:" + change["id"] + ":launch").hex
            and all(identity["checks"].get(k) is True for k in
                    ("devices", "command", "container", "node", "weights", "environment", "cpu", "memory", "isolation", "running", "lease", "labels", "image")),
            "launch_mismatch")
    candidate = json.loads(read_artifact(service.store.path(task_id, f"candidates/{cid}/candidate.json"), max_bytes))
    material = {k: v for k, v in candidate.items() if k not in {"digest", "created", "id", "parent_id", "request_id", "reason"}}
    require(candidate in state["candidates"] and candidate["id"] == cid and bool(candidate.get("engine_source")) == operator_module
            and digest(material) == candidate["digest"] == result["candidate_digest"] == identity["config_digest"]
            and hashlib.sha256(read_artifact(service.store.path(task_id, f"candidates/{cid}/adapter.py"), max_bytes)).hexdigest() == candidate["source_sha256"],
            "candidate_mismatch")
    assets, limits, observation = approved_environment(db, task_id, plan, result["observed_at"])
    if optimization is not None:
        require(task_id == optimization["task_id"] and cid == optimization["candidate_id"]
                and candidate["digest"] == optimization["candidate_digest"], "candidate_mismatch")
        plan = {**plan, "serving": candidate["serving"]}
        summary["effective_settings"] = result.get("runtime_settings", {})
    require(assets["image"]["platform"] == observation["accelerator_platform"], "device_mismatch")
    conditions = frozen_conditions(assets, limits, plan, candidate, result, placement=placement)
    if limits.get("pid_limit") is not None or "pid_parent_sha256" in identity:
        row = db.execute("SELECT json_extract(data,'$.deployment_pid_binding') FROM resource_grants WHERE id=?", (plan["authorization_id"],)).fetchone()
        expected = digest(json.loads(row[0])) if row and row[0] else None
        require(identity.get("pid_parent_sha256") == expected, "approval_mismatch")
        if expected:
            conditions["pid_parent_sha256"] = expected
    if placement:
        config = assets["model"]["manifest"]["config"]
        conditions["comparison"] = {"origin": result.get("measurement_origin"), "engine": assets["image"]["engine"],
                                    "protocol": result["protocol"], "workload_digest": result["protocol_digest"],
                                    "model_config": digest(config), "platform": assets["image"]["platform"],
                                    "warmup_verified": all("warmup_payload_digests" in case for case in result["cases"])}
    devices, conditions["gpu_type"] = device_identity(observation, identity, plan["gpu_ids"])
    for operation_id in (change["id"], job_id):
        probe = service.store.path(task_id, f"jobs/{operation_id}/probe.json")
        require(probe.is_file(), "evidence_missing")
        require(device_identity(json.loads(read_artifact(probe, max_bytes)), identity, plan["gpu_ids"]) == (devices, conditions["gpu_type"]),
                "device_mismatch")
    layout = plan["serving"].get("parallel")
    if layout:
        capture = result.get("parallel_measurement") or {}
        require(result["gates"].get("parallel_layout") is True and capture.get("status") == "captured"
                and capture.get("protocol") == layout_protocol(plan["serving"]) and capture.get("job_id") == job_id
                and capture.get("candidate_digest") == candidate["digest"] and capture.get("container_id") == identity["container_id"]
                and capture["raw_sha256"] == digest(capture["raw"]) and capture["raw"]["gpu_uuids"] == [devices[i] for i in plan["gpu_ids"]]
                and data["started_epoch"] <= capture["sample"]["started_at"] <= capture["sample"]["finished_at"] <= result["observed_at"],
                "parallel_execution_unverified")
        geometry = single_layout(plan, assets["model"], assets["image"])
        require(assets.get("parallel_layout", geometry) == geometry, "configuration_mismatch")
        try:
            pcp = layout.get("prefill_context_parallel_size", 1) > 1
            if pcp:
                selected = {g["uuid"]: g for g in observation["gpus"]}
                workers = capture["raw"]["workers"]
                require(all(pcp_cuda_device(selected[w["gpu_uuid"]]) and selected[w["gpu_uuid"]]["compute_capability"] == w["compute_capability"]
                            for w in workers), "device_mismatch")
            if pcp or plan["serving"].get("prefill_token_budget") is not None:
                scheduler_args(plan["serving"], assets["image"]["engine"], assets["image"])
            checked = verify_layout(plan, geometry, candidate["digest"], capture["sample"], capture["raw"], benchmark.model_vocabulary(assets["model"]),
                                    archived_routing=capture.get("expert_routing"), capacity=pcp_capacity_for_plan(plan, assets["model"], assets["image"]))
        except (ValueError, KeyError, TypeError, IndexError, AttributeError) as exc:
            raise Incomparable("parallel_execution_unverified") from exc
        routing = checked.pop("expert_routing", None)
        require(all(capture.get(k) == v for k, v in checked.items()), "parallel_execution_unverified")
        if "expert_routing" in capture:
            require(routing is not None and isinstance(capture["expert_routing"], list), "parallel_execution_unverified")
        if routing is not None:
            summary["expert_routing"] = routing
        summary.update(layout_reference(layout, geometry), rank_evidence_sha256=capture["raw_sha256"])
        conditions["layout_sha256"] = summary["layout_sha256"]
        if "pcp_measurement" in checked:
            capacities = {gpu["index"]: gpu["total_mib"] * 1024**2 for gpu in observation["gpus"]}
            require(all(b["requested_bytes"] <= capacities[plan["gpu_ids"][b["rank"]]] for b in checked["rank_budgets"]),
                    "parallel_execution_unverified")
            summary.update(pcp_measurement=checked["pcp_measurement"], rank_budgets=checked["rank_budgets"])
        if "prefill_measurement" in checked:
            capacities = {gpu["index"]: gpu["total_mib"] * 1024**2 for gpu in observation["gpus"]}
            require(all(p["allocator_peak_bytes"] <= capacities[r["gpu_id"]] for r in checked["ranks"] for p in r["phases"]),
                    "parallel_execution_unverified")
            summary["prefill_measurement"] = checked["prefill_measurement"]
            conditions["prefill_input"] = checked["prefill_measurement"]["input_sha256"]
    cases, requests = measured_cases(result, plan, assets["model"], len(devices), data["started_epoch"])
    if layout:
        require(capture["sample"]["client_request_id"] not in requests, "reused_evidence")
        requests.add(capture["sample"]["client_request_id"])
    slo = plan["ttft_slo_ms"]
    target = None if slo is None else all(case["ttft_p95_ms"] <= slo for case in cases.values())
    summary.update(launch_job_id=change["id"], gpu_count=len(devices), tp_size=layout["tensor_parallel_size"] if layout else len(devices),
                   ttft_slo_ms=slo, ttft_target_met=target,
                   evidence_sha256=data["result"]["evidence_sha256"], launch_evidence_sha256=launch["result"]["evidence_sha256"],
                   quality={"attempted": len(result["quality"]), "passed": len(result["quality"]), **result.get("quality_set", {})})
    return conditions, devices, cases, requests, identity["container_id"]


def layout_difference(first_run, second_run, *, compare_recipes=False):
    (a, left, first, a_requests, a_container), (b, right, second, b_requests, b_container) = first_run, second_run
    if a_container == b_container or a_requests & b_requests:
        return "reused_evidence"
    if a["metrics_protocol"] != b["metrics_protocol"]:
        return "metrics_protocol_mismatch"
    for key, reason in (("node", "node_mismatch"), ("gpu_type", "device_mismatch"), ("assets", "asset_mismatch"), ("runtime", "runtime_mismatch")):
        if a[key] != b[key]:
            return reason
    if a.get("pid_parent_sha256") != b.get("pid_parent_sha256"):
        return "configuration_mismatch"
    a_settings, b_settings = a["settings"], b["settings"]
    budget_a, budget_b = (s[0].get("prefill_token_budget") for s in (a_settings, b_settings))
    budget_changed = budget_a != budget_b
    if budget_changed:
        if (budget_a is None or budget_b is None or left != right or a.get("layout_sha256") != b.get("layout_sha256")
                or not a.get("prefill_input") or a["prefill_input"] != b.get("prefill_input")):
            return "configuration_mismatch"
        a_settings = ({k: v for k, v in a_settings[0].items() if k != "prefill_token_budget"}, *a_settings[1:])
        b_settings = ({k: v for k, v in b_settings[0].items() if k != "prefill_token_budget"}, *b_settings[1:])
    a_layout, b_layout = a_settings[0].get("parallel"), b_settings[0].get("parallel")
    if a_layout and b_layout:
        a_settings = ({k: v for k, v in a_settings[0].items() if k != "parallel"}, *a_settings[1:])
        b_settings = ({k: v for k, v in b_settings[0].items() if k != "parallel"}, *b_settings[1:])
    if compare_recipes and left != right:
        a_settings = ({**a_settings[0], "mem_fraction_static": None}, *a_settings[1:])
        b_settings = ({**b_settings[0], "mem_fraction_static": None}, *b_settings[1:])
    if a_settings != b_settings:
        return "configuration_mismatch"
    if not budget_changed and len(left) == len(right) and a.get("layout_sha256") == b.get("layout_sha256"):
        return "same_layout"
    smaller, larger = sorted((left, right), key=len)
    if not smaller.items() <= larger.items():
        return "device_mismatch"
    if first.keys() != second.keys() or any(first[k]["cached_input_tokens"] != second[k]["cached_input_tokens"] for k in first):
        return "workload_mismatch"
    return None


def placement_difference(first_run, second_run):
    (a, left, first, a_requests, a_container), (b, right, second, b_requests, b_container) = first_run, second_run
    if a_container == b_container or a_requests & b_requests:
        return "reused_evidence"
    if a["metrics_protocol"] != b["metrics_protocol"]:
        return "metrics_protocol_mismatch"
    same_node = a["node"][0] == b["node"][0]
    if same_node and a.get("pid_parent_sha256") != b.get("pid_parent_sha256"):
        return "configuration_mismatch"
    if not same_node and (a["node"][1] == b["node"][1] or set(left.values()) & set(right.values())):
        return "device_mismatch"
    ca, cb = a["comparison"], b["comparison"]
    if ca["protocol"] != cb["protocol"] or ca["engine"] != cb["engine"]:
        return "engine_protocol_mismatch"
    if a["assets"][0] != b["assets"][0] or ca["model_config"] != cb["model_config"]:
        return "asset_mismatch"
    origins = [data["origin"] for data in (ca, cb)]
    if not all(isinstance(o, dict) and set(o) == {"method", "client_sha256", "transport", "dtype"} and
               o["method"] == "host_perf_counter_httpx_sse_v1" and sha(o["client_sha256"]) and
               o["transport"] in {"ssh", "ssh_chain", "existing_tunnel", "local"} and o["dtype"] == "bfloat16" for o in origins):
        return "measurement_origin_missing"
    if origins[0] != origins[1]:
        return "measurement_origin_mismatch"
    sa, sb = a["settings"], b["settings"]
    if (sa[0]["context_length"] != sb[0]["context_length"] or sa[1:4] != sb[1:4] or sa[-2:] != sb[-2:]
            or not ca["warmup_verified"] or not cb["warmup_verified"] or ca["workload_digest"] != cb["workload_digest"] or first.keys() != second.keys()
            or any(first[k]["cached_input_tokens"] != second[k]["cached_input_tokens"] for k in first)):
        return "workload_mismatch"
    return layout_difference(first_run, second_run, compare_recipes=True) if same_node else None


def compare_runs(service, args):
    keys = ("baseline_job_id", "candidate_job_id")
    if not isinstance(args, dict) or set(args) != set(keys) or not all(isinstance(args[k], str) and re.fullmatch("[a-f0-9]{32}", args[k]) for k in keys):
        raise ValueError("Select two test Jobs using lowercase 32-character IDs")
    result = {"status": "not_comparable", "reason": None, "cases": [],
              "baseline": {"job_id": args[keys[0]]}, "candidate": {"job_id": args[keys[1]]}}
    if args[keys[0]] == args[keys[1]]:
        return {**result, "reason": "same_job"}
    runs = []
    side = "baseline"
    try:
        with service.store.db() as db:
            db.execute("BEGIN")
            for side in ("baseline", "candidate"):
                runs.append(load_run(service, db, result[side]))
    except (OSError, ValueError, KeyError, TypeError, IndexError, AttributeError, sqlite3.DatabaseError, OverflowError) as error:
        reason = str(error) if isinstance(error, Incomparable) else "evidence_missing"
        return {**result, "reason": reason, "side": side}
    if reason := layout_difference(*runs):
        return {**result, "reason": reason}
    a, _, first, _, _ = runs[0]
    second = runs[1][2]
    tokens = a["settings"][1]["max_new_tokens"]
    cases = [{"input_length": key[0], "concurrency": key[1], "expected_output_tokens": tokens,
              "baseline": first[key], "candidate": second[key]} for key in sorted(first)]
    return {**result, "status": "paired_observation", "cases": cases,
            "timing_scope": "client_stream", "allocation_scope": "timed_batch",
            "rank_execution_verified": all(result[key].get("rank_evidence_sha256") for key in ("baseline", "candidate")),
            **({"rank_execution_scope": "dedicated_forward_probe"} if result["baseline"].get("rank_evidence_sha256") else {}),
            **benchmark.quality_scope(a["settings"][1]), "numeric_error_measured": False,
            "statistical_significance_established": False}
