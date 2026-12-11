"""Exercise an SGLang PD pair over its two task-owned, authenticated container channels."""

import hashlib
import math
import re
import time
from pathlib import Path

from .pd_capacity import UNEQUAL_TP_BLOCKER


def selected_roles(baseline_role=None):
    if baseline_role is None:
        return ("prefill", "decode")
    if baseline_role not in ("prefill", "decode"):
        raise ValueError("Select a registered node role for a single-node baseline")
    return (baseline_role,)


def sampler_sha256():
    return hashlib.sha256(Path(__file__).with_name("pd_workload_probe.py").read_text(encoding="utf-8").encode()).hexdigest()


def probe_result_sha256(probe):
    """Bind the bounded router response to its request without archiving model output in the timeline."""
    from .store import digest

    return digest({key: probe.get(key) for key in ("probe_id", "status", "model", "output")})


def freeze_container_recipe(task, role, run_id, probe_id, deadline, *, memory_fraction, attention_backend,
                            chunked_prefill_size, disable_cuda_graph, trust_remote_code, mini_lb,
                            request_timeout, startup_timeout, loader_threads=None, pid_limit=None,
                            workload_requests=0, workload_concurrency=1, baseline_role=None, gemv_autotune_max_tokens=None,
                            transfer_batch_blocks=None, transfer_source_sha256=None, transfer_native_sha256=None,
                            transfer_fixture_protocol=None, expected_sampler_sha256=None, state_batch_worker_sha256=None,
                            relay_window_frames=None, relay_source_sha256=None,
                            model_port_source_sha256=None, model_port_probe_sha256=None,
                            data_path=None, data_path_source_sha256=None, model_rank_evidence_sha256=None):
    """Produce review material for an isolated TP-only SSH/TCP rehearsal. This cannot launch a node."""
    from .distributed_contracts import DistributedPlan
    from .pd_container import ContainerRecipe
    from .store import digest

    plan = DistributedPlan.model_validate(task["plan"])
    if plan.unequal_pd_widths and baseline_role is None:
        raise ValueError(UNEQUAL_TP_BLOCKER)
    if (task.get("plan_digest") != digest(task["plan"]) or plan.mode != "sglang_pd" or plan.pd_transport != "ssh_tcp"
            or plan.pd_parallel or plan.pd_runtime or role not in selected_roles(baseline_role)):
        raise ValueError("This recipe requires an intact, TP-only SGLang SSH/TCP plan")
    if type(deadline) is not int or not 0 < deadline - time.time() <= plan.duration_seconds:
        raise ValueError("Container lease exceeds the plan or has already expired")
    if plan.pd_memory_fraction is not None and memory_fraction != plan.pd_memory_fraction:
        raise ValueError("Container memory fraction differs from the explicit plan")
    nodes = {n.role: n for n in plan.nodes}
    prefill, decode = nodes["prefill"], nodes["decode"]
    sampler = sampler_sha256() if workload_requests else None
    if expected_sampler_sha256 is not None and expected_sampler_sha256 != sampler:
        raise ValueError("Workload sampler differs from the requested retest material")
    if model_port_probe_sha256 is not None:
        from .pd_model_transport_ports import INSTRUMENTED_SHA256

        probe = Path(__file__).with_name("pd_model_transport_ports.py").read_text(encoding="utf-8").encode()
        if model_port_probe_sha256 != hashlib.sha256(probe).hexdigest() or model_port_source_sha256 != INSTRUMENTED_SHA256:
            raise ValueError("Model observation material differs from the reviewed implementation")
    if model_rank_evidence_sha256 is not None:
        from .pd_model_rank_residency import source_sha256

        if model_rank_evidence_sha256 != source_sha256():
            raise ValueError("Model rank residency policy differs from the reviewed implementation")
    if relay_source_sha256 is not None:
        source = Path(__file__).with_name("pd_relay.py").read_text(encoding="utf-8").encode()
        if relay_source_sha256 != hashlib.sha256(source).hexdigest():
            raise ValueError("Relay material differs from the reviewed implementation")
    if data_path_source_sha256 is not None:
        source = Path(__file__).with_name("pd_peer_data.py").read_text(encoding="utf-8").encode()
        if data_path_source_sha256 != hashlib.sha256(source).hexdigest():
            raise ValueError("Node data path differs from the reviewed implementation")
    recipe = ContainerRecipe(
        task_id=task["id"], plan_digest=task["plan_digest"], run_id=run_id, probe_id=probe_id,
        role=role, model=plan.served_model_name, tp_size=len(nodes[role].gpu_ids),
        context_length=plan.context_length, max_requests=plan.max_concurrency,
        prefill_port=prefill.ports["api"], decode_port=decode.ports["api"],
        bootstrap_port=prefill.ports["bootstrap"], router_port=prefill.ports["router"],
        deadline=deadline, memory_fraction=memory_fraction, attention_backend=attention_backend,
        chunked_prefill_size=chunked_prefill_size, disable_cuda_graph=disable_cuda_graph,
        trust_remote_code=trust_remote_code, mini_lb=mini_lb, request_timeout=request_timeout,
        startup_timeout=startup_timeout, loader_threads=loader_threads, pid_limit=pid_limit,
        gemv_autotune_max_tokens=gemv_autotune_max_tokens,
        transfer_batch_blocks=transfer_batch_blocks, transfer_source_sha256=transfer_source_sha256,
        transfer_native_sha256=transfer_native_sha256,
        transfer_fixture_protocol=transfer_fixture_protocol, state_batch_worker_sha256=state_batch_worker_sha256,
        relay_window_frames=relay_window_frames, relay_source_sha256=relay_source_sha256,
        model_port_source_sha256=model_port_source_sha256, model_port_probe_sha256=model_port_probe_sha256,
        data_path=data_path, data_path_source_sha256=data_path_source_sha256,
        model_rank_evidence_sha256=model_rank_evidence_sha256,
        workload_requests=workload_requests, workload_concurrency=workload_concurrency, baseline_role=baseline_role,
        sampler_sha256=sampler)
    return {"frozen": recipe.frozen, "sha256": recipe.sha256,
            "commands": {service: list(recipe.argv(service)) for service in recipe.services},
            "environment": {service: recipe.environment(service) for service in recipe.services}}


def _state_pool_record(event, binding, devices):
    from .pd_container import checked_state_pool_log
    from .store import digest

    if not isinstance(event, dict) or "state_pool_log" not in event:
        return {"state_pool_log_status": "unavailable"}
    if (not isinstance(binding, dict) or any(not isinstance(binding.get(k), str) or not re.fullmatch(pattern, binding[k])
            for k, pattern in (("run_id", "[0-9a-f]{32}"), ("recipe_sha256", "[0-9a-f]{64}"), ("container_id", "[0-9a-f]{64}")))
            or any(event.get(k) != binding[k] for k in ("run_id", "recipe_sha256"))):
        return {"state_pool_log_status": "binding_mismatch"}
    log = checked_state_pool_log(event["state_pool_log"], len(devices["owned_gpu_ids"]))
    if log is None:
        return {"state_pool_log_status": "invalid_or_incomplete"}
    return {"state_pool_log": log, "state_pool_evidence_sha256": digest([binding, devices, log])}


def archived_state_pool_log(db, task, plan, history, owner):
    from .pd_owned_run import _stored_run

    if (history.get("execution_mode") != "single_node_baseline" or history.get("task_id") != task["id"]
            or history.get("plan_digest") != task["plan_digest"] or history.get("formal_acceptance") is not False):
        return None
    if not isinstance(history.get("stages"), list):
        return None
    stages = [s for s in history["stages"] if isinstance(s, dict)
              and s.get("stage") in ("containers_verified", "engine_ready", "verify_devices")]
    if [s["stage"] for s in stages] != ["containers_verified", "engine_ready", "verify_devices"]:
        return None
    check = stages[-1]
    if "state_pool_log" not in check:
        return None
    server = history.get("server_id")
    node = next((n for n in plan.nodes if n.role == history.get("baseline_role") and n.server_id == server), None)
    inventory = check.get("devices")
    if not node or not isinstance(inventory, dict) or set(inventory) != {server}:
        return None
    devices = inventory[server]
    if (history.get("gpu_ids") != node.gpu_ids or not isinstance(devices, dict)
            or type(devices.get("processes")) is not int or devices["processes"] < 1):
        return None
    ids = devices.get("owned_gpu_ids")
    if not isinstance(ids, list) or any(type(i) is not int for i in ids) or sorted(ids) != sorted(node.gpu_ids):
        return None
    try:
        stored, proofs = _stored_run(db, task["id"], history["run_id"])
        proof = proofs[server]
        if stored != history or proof["workspace"]["owner_namespace"] != owner:
            return None
        binding = {k: proof["binding"][k] for k in ("container_id", "recipe_sha256")} | {"run_id": history["run_id"]}
        record = _state_pool_record({**binding, "state_pool_log": check["state_pool_log"]}, binding, devices)
    except (AttributeError, KeyError, TypeError, ValueError):
        return None
    if "state_pool_log" in record and record["state_pool_evidence_sha256"] == check.get("state_pool_evidence_sha256"):
        return record["state_pool_log"]
    return None


def exercise(relay, roles, gpu_ids, *, probe_id, served_model_name, deadline, inspect_devices, checkpoint, baseline_role=None,
             baseline_binding=None, transfer_native_sha256=None, admit_peer_path=None, observe_probe_window=None):
    """Drive one bounded real request. The channel owner fences and cleans up even on exceptions."""
    if (not isinstance(roles, dict) or set(roles) != set(selected_roles(baseline_role))
            or any(not isinstance(n, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", n) for n in roles.values())
            or len(set(roles.values())) != len(roles) or not isinstance(gpu_ids, dict) or set(gpu_ids) != set(roles.values())
            or not isinstance(probe_id, str) or not re.fullmatch(r"[a-f0-9]{32}", probe_id)
            or not isinstance(served_model_name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", served_model_name)
            or type(deadline) not in (float, int) or not math.isfinite(deadline)
            or not callable(inspect_devices) or not callable(checkpoint)
            or (observe_probe_window is not None and (admit_peer_path is None or not callable(observe_probe_window)))
            or (admit_peer_path is not None and (baseline_role or not transfer_native_sha256 or not callable(admit_peer_path)))):
        raise ValueError("Invalid PD exercise scope")
    for devices in gpu_ids.values():
        if (not isinstance(devices, list) or not 1 <= len(devices) <= 8
                or any(type(d) is not int or not 0 <= d <= 127 for d in devices)
                or len(set(devices)) != len(devices)):
            raise ValueError("Invalid reviewed GPU list")
    if not baseline_role and len({len(devices) for devices in gpu_ids.values()}) != 1:
        raise ValueError(UNEQUAL_TP_BLOCKER)
    started = time.monotonic()
    # A wall-clock adjustment cannot silently extend an active experiment.
    until = started + min(deadline - time.time(), 14400)

    def remaining(cap):
        seconds = min(cap, until - time.monotonic(), deadline - time.time())
        if seconds <= 0:
            raise TimeoutError("PD exercise lease expired")
        return seconds

    def emit(stage, **facts):
        checkpoint({"stage": stage, "elapsed_s": round(time.monotonic() - started, 3), **facts})

    def send(node, kind, **payload):
        remaining(1)
        relay.send(node, {"type": kind, **payload})

    phase = "start_engines"
    devices = {}
    try:
        emit(phase)
        for node in roles.values():
            send(node, "start_engine")
        ready = relay.wait_for({(name, "engine_ready") for name in roles.values()}, remaining(900))
        if transfer_native_sha256:
            counts = {}
            for role, node in roles.items():
                observed = ready[node, "engine_ready"]
                count = observed.get("mapped_processes")
                if observed.get("native_transfer_sha256") != transfer_native_sha256 or type(count) is not int or not 1 <= count <= 1024:
                    raise ValueError("Missing native library identity from the running role")
                counts[role] = count
            emit("native_transfer_verified", native_transfer_sha256=transfer_native_sha256, mapped_processes=counts)
        if baseline_role:
            emit("engine_ready")
        phase = "verify_devices"
        for role, node in roles.items():
            remaining(1)
            proof = inspect_devices(node)
            actual = proof.get("owned_gpu_ids") if isinstance(proof, dict) else None
            if (not isinstance(actual, list) or any(type(i) is not int for i in actual)
                    or sorted(actual) != sorted(gpu_ids[node])
                    or type(proof.get("processes")) is not int or proof["processes"] < 1):
                raise ValueError("Observed GPU processes do not match the reviewed " + role + " container")
            devices[node] = {"owned_gpu_ids": actual, "processes": proof["processes"]}
        endpoint = roles[baseline_role or "prefill"]
        pool = _state_pool_record(ready.get((endpoint, "engine_ready")), baseline_binding, devices[endpoint]) if baseline_role else {}
        emit(phase, devices=devices, **pool)
        if admit_peer_path is not None:
            phase = "verify_model_peer_route"
            remaining(1)
            scope = admit_peer_path()
            remaining(1)
            emit("model_peer_route_verified", **scope)
        if not baseline_role:
            phase = "start_router"
            emit(phase)
            send(endpoint, "start_router")
            relay.wait_for({(endpoint, "router_ready")}, remaining(240))
        phase = "send_probe"
        if observe_probe_window:
            observe_probe_window("before")
        emit(phase, probe_id=probe_id)
        send(endpoint, "probe", probe_id=probe_id)
        emit("probe_dispatched", probe_id=probe_id)
        key = (endpoint, "probe_finished")
        probe = relay.wait_for({key}, remaining(650))[key]["result"]
        remaining(1)
        if not isinstance(probe, dict) or probe.get("probe_id") != probe_id:
            raise ValueError("Probe response does not belong to the submitted request")
        output = probe.get("output")
        generated = (type(probe.get("status")) is int and probe["status"] == 200
                     and probe.get("model") == served_model_name and isinstance(output, str)
                     and output.strip().rstrip(".!").upper() == "OK")
        phase = "generation_observed" if generated else "generation_failed"
        facts = {"http_status": probe.get("status"), "probe_id": probe_id}
        if type(probe.get("status")) is int and probe["status"] >= 300 and "http_error" in probe:
            from .pd_container import checked_http_error

            facts["http_error"] = checked_http_error(probe["http_error"])
        if type(probe.get("status")) is int and isinstance(output, str):
            facts["response_sha256"] = probe_result_sha256(probe)
        if baseline_role:
            facts.update(execution_mode="single_node_baseline", model=served_model_name if generated else None,
                         output=output[:300] if isinstance(output, str) else "")
        emit(phase, **facts)
        if observe_probe_window:
            observe_probe_window("after")
        return {"stage": phase, "devices": devices, "probe": probe}
    except Exception as exc:
        emit("interrupted", failed_stage=phase, error_type=type(exc).__name__)
        raise
