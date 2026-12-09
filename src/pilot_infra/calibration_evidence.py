import re

from .fleet_worker import CALIBRATION_PHASES, calibration_workload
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
    observations = {**value["observations"], "state_pool_log": allocation}
    missing = calibration_measurements(observations, request["gpu_ids"], expected["workload"])
    return {**expected, "container_id": value["container_id"], "passed": True, "capacity_verified": False, "cleanup_confirmed": True,
            "observations": observations, "missing_measurements": missing}


def calibration_measurements(observations, gpu_ids, workload):
    if not isinstance(observations, dict) or set(observations) != {"state_pool_log", "device_free_mib", "output_token_sha256"}:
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
    missing = ["rank_device_mapping", "phase_memory_peaks"]
    allocation = observations["state_pool_log"]
    if allocation is None:
        missing.append("state_pool_allocation")
    elif checked_state_pool_log(allocation, cards) is None:
        raise ValueError("Invalid calibration state pool allocation")
    if None in samples.values():
        missing.append("device_memory_samples")
    return missing
