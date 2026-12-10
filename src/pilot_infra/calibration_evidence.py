import re

from .fleet_worker import (
    CALIBRATION_PHASES,
    calibration_memory_windows,
    calibration_rank_mapping,
    calibration_workload,
    rank_state_pool,
)
from .pd_container import checked_state_pool_log, parse_state_pool_log
from .store import digest


def calibration_scope(executor, probe, *, recovering=False):
    scope = {key: probe.get(key) for key in ("machine_identity", "node_identity", "executor_epoch", "worker_sha256", "root", "boot_id")}
    if (not all(isinstance(v, str) and v for v in scope.values()) or scope["root"] != executor["root"]
            or scope["machine_identity"] != executor["machine_identity"] or scope["node_identity"] != executor.get("node_identity")
            or any(scope[key] != executor.get("probe", {}).get(key) for key in ("executor_epoch", "worker_sha256"))
            or not recovering and scope["boot_id"] != executor.get("probe", {}).get("boot_id")):
        raise ValueError("Calibration executor registration changed")
    return scope


def trace_observations(raw, receipt, gpu_uuids, platform, total_mib):
    if total_mib is not None and (not isinstance(total_mib, list) or len(total_mib) != len(receipt["gpu_ids"])
                                  or any(type(n) not in (int, float) or not 0 < n <= 2**32 for n in total_mib)):
        raise ValueError("Invalid reviewed device memory totals")
    if raw == {}:
        return {}
    if not isinstance(raw, dict) or set(raw) not in ({"rank_evidence", "memory_trace"}, {"rank_evidence", "memory_trace", "pool_evidence"}):
        raise ValueError("Incomplete calibration trace envelope")
    ids = receipt["gpu_ids"]
    binding = {"container_id": receipt["container_id"], "operation_id": receipt["node_operation_id"]}
    rank_evidence, trace = raw["rank_evidence"], raw["memory_trace"]
    ranks = calibration_rank_mapping(rank_evidence, ids, gpu_uuids, **binding)
    if rank_evidence is not None and (ranks is None or rank_evidence["platform"] != platform):
        raise ValueError("Cannot verify the original rank evidence")
    phases = calibration_memory_windows(trace, ids, gpu_uuids, **binding)
    if trace is not None and trace["source"] != {"cuda": "nvidia-smi", "musa": "mthreads-gmi"}.get(platform):
        raise ValueError("Calibration sensor differs from the reviewed platform")
    if total_mib is not None:
        limits = dict(zip(gpu_uuids, total_mib, strict=True))
        if rank_evidence and any(
                used > limits[uid] for snapshot in rank_evidence["samples"].values()
                for process in snapshot["processes"] for uid, used in process["memory_mib"].items()):
            raise ValueError("Process residency exceeds physical device memory")
        if trace and any(used > limit for _, _, row in trace["samples"] if row is not None
                         for used, limit in zip(row, total_mib, strict=True)):
            raise ValueError("Calibration reading exceeds physical device memory")
    observations = {"rank_device_mapping": ranks, "phase_memory_samples": phases}
    if "pool_evidence" in raw:
        observations["rank_state_pool"] = rank_state_pool(raw["pool_evidence"], ranks, rank_evidence, gpu_uuids, total_mib)
    return observations


def checked_calibration(row, binding):
    request, operation = row.get("request"), binding["operation_id"]
    if (row.get("operation_id") != operation or row.get("request_digest") != binding["request_sha256"]
            or not isinstance(request, dict) or digest(request) != binding["request_sha256"]
            or request["action"] != "calibrate" or request["candidate"].get("kind") != "capacity_calibration"
            or request["boot_id"] != binding["scope"]["boot_id"] or request["machine_identity"] != binding["scope"]["machine_identity"]
            or request["task_id"] != binding["task_id"] or request["candidate"]["digest"] != binding["candidate_digest"]):
        raise ValueError("Original calibration job binding differs")
    value = row.get("result")
    expected = {"task_id": request["task_id"], "node_operation_id": operation, "node_request_sha256": row["request_digest"],
                "candidate_digest": request["candidate"]["digest"], "model_manifest_sha256": request["candidate"]["model_manifest_digest"],
                "image_digest": request["candidate"]["image_digest"], "gpu_ids": request["gpu_ids"], "machine_identity": request["machine_identity"],
                "boot_id": request["boot_id"], "workload": calibration_workload(request["workload"], request["candidate"]["serving"])}
    if (row["status"] != "completed" or row.get("boot_id") != request["boot_id"] or not isinstance(value, dict)
            or any(digest(value.get(k)) != digest(v) for k, v in expected.items())
            or not re.fullmatch(r"[0-9a-f]{64}", str(value.get("container_id")))
            or value.get("passed") is not True or value.get("capacity_verified") is not False or value.get("cleanup_confirmed") is not True):
        raise ValueError("Incomplete or mismatched calibration receipt")
    cards = len(request["gpu_ids"])
    lines = value.get("pool_log_lines")
    allocation = parse_state_pool_log(lines.encode("utf-8"), cards) if isinstance(lines, str) and len(lines) <= cards * 513 else None
    readings = value.get("observations")
    if not isinstance(readings, dict) or set(readings) != {"device_free_mib", "output_token_sha256"}:
        raise ValueError("Invalid fixed-load observations")
    raw = {key: value[key] for key in ("rank_evidence", "memory_trace", "pool_evidence") if key in value}
    totals = request.get("gpu_total_mib")
    if ("gpu_total_mib" in request and (not raw or totals is None)
            or "calibration_schema" in request and
            (type(request["calibration_schema"]) is not int or request["calibration_schema"] != 3 or "pool_evidence" not in raw or totals is None)):
        raise ValueError("Incomplete calibration trace envelope or reviewed device memory totals")
    traces = trace_observations(raw, value, request.get("gpu_uuids"), request.get("recipe", {}).get("platform"), totals)
    observations = {**readings, "state_pool_log": allocation, **traces}
    missing = calibration_measurements(observations, request["gpu_ids"], expected["workload"], totals)
    result = {**expected, "container_id": value["container_id"], "passed": True, "capacity_verified": False, "cleanup_confirmed": True,
              "observations": observations, "missing_measurements": missing}
    if raw:
        result["measurement_evidence"] = raw
    return result


def calibration_measurements(observations, gpu_ids, workload, total_mib=None):
    base = {"state_pool_log", "device_free_mib", "output_token_sha256"}
    measured = base | {"rank_device_mapping", "phase_memory_samples"}
    if not isinstance(observations, dict) or set(observations) not in (base, measured, measured | {"rank_state_pool"}):
        raise ValueError("Invalid calibration observations")
    rows = observations["output_token_sha256"]
    if (not isinstance(rows, list) or len(rows) != workload["concurrency"]
            or not all(isinstance(h, str) and re.fullmatch(r"[a-f0-9]{64}", h) for h in rows)):
        raise ValueError("Invalid fixed-load output evidence")
    cards = len(gpu_ids)
    samples = observations["device_free_mib"]
    if (not isinstance(samples, dict) or set(samples) != {"before_start", *CALIBRATION_PHASES}
            or any(s is not None and (not isinstance(s, list) or len(s) != cards
                   or any(type(n) is not int or not 0 <= n <= 2**32 for n in s)) for s in samples.values())):
        raise ValueError("Invalid per-device memory samples")
    missing = []
    if observations.get("rank_device_mapping") is None:
        missing.append("rank_device_mapping")
    missing.append("phase_memory_peaks")
    windows = observations.get("phase_memory_samples")
    if "phase_memory_samples" in observations and (windows is None or any(
            phase["sample_count"] == 0 or phase["failed_samples"] > 0 for phase in windows.values())):
        missing.append("phase_memory_samples")
    if total_mib is not None and any(v > limit for reading in samples.values() if reading is not None
                                     for v, limit in zip(reading, total_mib, strict=True)):
        raise ValueError("Calibration reading exceeds physical device memory")
    allocation = observations["state_pool_log"]
    rank_pool = observations.get("rank_state_pool")
    if "rank_state_pool" in observations and rank_pool is None:
        missing.append("rank_state_pool")
    if allocation is None and rank_pool is None:
        missing.append("state_pool_allocation")
    if allocation is not None and checked_state_pool_log(allocation, cards) is None:
        raise ValueError("Invalid calibration state pool allocation")
    if allocation is not None and rank_pool is not None:
        for logged, actual in zip(allocation["rows"], rank_pool, strict=True):
            if (logged["slots"] != actual["slots"] or "intermediate_ssm_gb_x100" in logged
                    or any(abs(logged[key] * 2**30 - actual[field] * 100) > 2**29
                           for key, field in (("ssm_gb_x100", "ssm_bytes"), ("conv_gb_x100", "conv_bytes")))):
                raise ValueError("State pool tensors differ from the engine allocation log")
    if None in samples.values():
        missing.append("device_memory_samples")
    return missing
