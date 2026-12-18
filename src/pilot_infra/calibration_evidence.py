import base64
import json
import os
import re
import stat
from itertools import pairwise

from .fleet_worker import (
    CALIBRATION_PHASES,
    calibration_memory_windows,
    calibration_rank_mapping,
    calibration_workload,
    musa_allocator_profile,
    rank_allocator_high_water,
    rank_driver_high_water,
    rank_state_pool,
)
from .pd_container import checked_state_pool_log, parse_state_pool_log
from .store import digest


def read_failure_archive(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or not 0 < info.st_size <= 65536:
        raise ValueError("Invalid local calibration diagnostic file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        if not os.path.samestat(info, os.fstat(stream.fileno())):
            raise ValueError("Local calibration diagnostic file changed")
        data = stream.read(65537)
    if len(data) > 65536:
        raise ValueError("Local calibration diagnostic file exceeds its limit")
    return json.loads(data)


def traceback_frames(stderr):
    frames, rank = None, None
    for entry in stderr.splitlines():
        tagged = re.match(r"^\[(rank\d+)\]: ?", entry)
        stream = tagged[1] if tagged else None
        line = (entry[tagged.end():] if tagged else entry).rstrip()
        if line.endswith("Traceback (most recent call last):"):
            frames, rank = [], stream
            continue
        if frames is None:
            continue
        if rank != stream:
            frames = None
            continue
        frame = re.fullmatch(r'\s+File "([^"]+)", line \d+, in (\S+)', line)
        if frame:
            frames.append((frame[1].replace("\\", "/"), frame[2], []))
        elif frames and line.startswith("    "):
            frames[-1][2].append(line.strip())
        else:
            if frames:
                yield line, frames
            frames = None


def weight_loader_thread_trace(stderr):
    for error, frames in traceback_frames(stderr):
        if error != "RuntimeError: can't start new thread" or len(frames) < 4:
            continue
        loader, submit, adjust, start = frames[-4:]
        stdlib = re.fullmatch(r"(.*(?:/lib(?:64)?/python3\.\d+|/Lib))/concurrent/futures/thread\.py", submit[0])
        if (("/" + loader[0]).endswith("/sglang/srt/model_loader/weight_utils.py")
                and loader[1] == "buffered_multi_thread_safetensors_weights_iterator"
                and any(re.match(r'''(?:[^#"']*[^\w#"'])?executor\.submit\s*\(''', source) for source in loader[2])
                and stdlib and submit[1] == "submit" and (adjust[0], adjust[1]) == (submit[0], "_adjust_thread_count")
                and (start[0], start[1]) == (stdlib[1] + "/threading.py", "start")):
            return True
    return False


def musa_tp_stream_trace(stderr):
    for error, frames in traceback_frames(stderr):
        if error != "RuntimeError: Resource temporarily unavailable" or len(frames) < 5:
            continue
        parallel, group, coordinator, comm, stream = frames[-5:]
        if (parallel[0].endswith("/sglang/srt/distributed/parallel_state.py") and parallel[1] == "initialize_model_parallel"
                and "_TP = init_model_parallel_group(" in parallel[2]
                and group[:2] == (parallel[0], "init_model_parallel_group") and coordinator[:2] == (parallel[0], "__init__")
                and "self.pynccl_comm = PyNcclCommunicator(" in coordinator[2]
                and comm[:2] == (parallel[0].rsplit("/", 1)[0] + "/device_communicators/pynccl.py", "__init__")
                and "warmup_stream = torch.cuda.Stream()" in comm[2]
                and stream[0].endswith("/torch_musa/core/stream.py") and stream[1] == "__new__"):
            return True
    return False


def musa_linker_resource_trace(output):
    lines = output.splitlines()
    for index, line in enumerate(lines):
        failed = re.fullmatch(r"FAILED:[ \t]+(?:\[code=\d+\][ \t]+)?(\S+\.o)[ \t]*", line)
        if not failed or index + 5 >= len(lines):
            continue
        args = lines[index + 1].split()
        if (not args or args[0].rsplit("/", 1)[-1] != "mcc"
                or ("-o", failed[1]) not in pairwise(args)
                or not any(option == "-c" and path.endswith(".mu") for option, path in pairwise(args))):
            continue
        if (lines[index + 2] != "terminate called after throwing an instance of 'std::system_error'"
                or not re.fullmatch(r"[ \t]*what\(\):[ \t]+Resource temporarily unavailable", lines[index + 3])):
            continue
        linker_frame = False
        for position in range(index + 4, len(lines) - 1):
            entry = lines[position]
            frame = re.fullmatch(r"(/[^\s(]+)\([^\n)]*\)\[0x[0-9a-fA-F]+\]", entry)
            if frame:
                if frame[1].rsplit("/", 1)[-1] in {"lld", "mtgpu-link"}:
                    linker_frame = True
            elif entry.startswith(("PLEASE submit a bug report ", "Stack dump without symbol names ")):
                continue
            elif re.fullmatch(r"clang(?:-\d+)?: error: unable to execute command: Aborted(?: \(core dumped\))?", entry):
                continue
            else:
                if (linker_frame and re.fullmatch(r"clang(?:-\d+)?: error: mtgpu-link command failed due to signal(?: \(use -v to see invocation\))?", entry)
                        and lines[position + 1] == "ninja: build stopped: subcommand failed."):
                    return True
                break
    return False


def failure_log_summary(archive, binding, sha256, *, legacy=False):
    from .inference_optimization import diagnose_failure
    from .remote_engine import cgroup_window

    identities = {"task_id": binding["task_id"], "node_operation_id": binding["operation_id"],
                  "node_request_sha256": binding["request_sha256"], "candidate_digest": binding["candidate_digest"],
                  **{k: binding["scope"][k] for k in ("machine_identity", "boot_id")}}
    if (not isinstance(archive, dict) or set(archive) - {"cgroup_window"} != set(identities) | {
            "container_id", "started_at", "container_state", "exit_code", "oom_killed", "stdout", "stderr"}
            or any(archive[k] != v for k, v in identities.items()) or not isinstance(archive["container_id"], str)
            or not re.fullmatch(r"[a-f0-9]{64}", archive["container_id"]) or not isinstance(archive["started_at"], str)
            or not 0 < len(archive["started_at"]) <= 128):
        raise ValueError("Calibration diagnostic binding differs")
    state, code, oom = (archive[k] for k in ("container_state", "exit_code", "oom_killed"))
    if (state not in ("running", "dead", "exited") or type(oom) is not bool or state == "running" and code is not None
            or state != "running" and (type(code) is not int or not 0 <= code <= 255)):
        raise ValueError("Calibration diagnostic exit state differs")
    summary = {"status": "captured", "sha256": sha256, "container_state": state, "exit_code": code, "oom_killed": oom}
    lines = []
    for key in ("stdout", "stderr"):
        stream = archive[key]
        if not isinstance(stream, dict) or set(stream) != {"tail_bytes", "limited", "tail_b64"}:
            raise ValueError("Unexpected calibration diagnostic stream")
        size, limited, encoded = (stream[k] for k in ("tail_bytes", "limited", "tail_b64"))
        if (type(size) is not int or not 0 <= size <= 16384 or type(limited) is not bool or limited and size != 16384
                or not isinstance(encoded, str) or len(encoded) != (size + 2) // 3 * 4):
            raise ValueError("Calibration diagnostic stream exceeds its declared size")
        raw = base64.b64decode(encoded, validate=True)
        if len(raw) != size or base64.b64encode(raw).decode("ascii") != encoded:
            raise ValueError("Calibration diagnostic stream length differs")
        if limited:
            for _ in range(3):
                if raw and raw[0] & 0xc0 == 0x80:
                    raw = raw[1:]
                else:
                    break
        lines.append(raw.decode("utf-8"))
        summary[key] = {"tail_bytes": size, "limited": limited}
    if digest(archive) != sha256:
        raise ValueError("Calibration diagnostic digest differs")
    log = "\n".join(lines)
    layer, _ = diagnose_failure({}, log)
    if oom:
        layer = "container_oom"
    elif layer == "unclassified" and re.search(r"\b(?:ModuleNotFoundError|ImportError):", log):
        layer = "dependency_import"
    if not legacy and state in {"exited", "dead"} and code:
        if layer == "compilation" and any(musa_linker_resource_trace(stream) for stream in lines):
            layer = "musa_linker_resource_unavailable"
            summary["next_check"] = "inspect_linker_threads_and_cgroup_events"
        elif layer in {"unclassified", "dependency_import"} and weight_loader_thread_trace(lines[1]):
            layer = "weight_loader_thread_creation"
        elif layer in {"unclassified", "dependency_import"} and musa_tp_stream_trace(lines[1]):
            layer = "musa_tp_stream_resource_unavailable"
            summary["next_check"] = "inspect_device_stream_and_pid_events"
    window = archive.get("cgroup_window")
    root = binding["scope"].get("root")
    if isinstance(window, dict) and isinstance(root, str) and root:
        labels = {"pilot.node.root": digest(root), "pilot.infra.task": binding["task_id"],
                  "pilot.infra.candidate": binding["candidate_digest"], "pilot.infra.launch": binding["operation_id"]}
        checked = cgroup_window(window, labels, identities["boot_id"])
        if (checked and checked["sample_count"] >= 2 and checked["latest"]["observed_at"] > checked["first"]["observed_at"]
                and all(window["binding"][k] == archive[k] for k in ("container_id", "started_at"))):
            events = {}
            for key, field in (("pids.events.local", "max"), ("memory.events.local", "oom_kill")):
                before, after = ((checked[k]["counters"][key] or {}).get(field) for k in ("first", "latest"))
                if before is not None and after is not None and after >= before:
                    events[key + "." + field] = after - before
            if events:
                summary["cgroup_events"] = {"sample_count": checked["sample_count"], **events}
            first, last = checked["first"], checked["latest"]
            if all(point["counters"]["pids.events.local"] is None for point in (first, last)):
                before, after = ((point["counters"]["pids.events"] or {}).get("max") for point in (first, last))
                if before is not None and after is not None and before <= after:
                    summary["pid_limit_window"] = {"counter": "pids.events.max", "first": before, "last": after,
                                                   "first_at": first["observed_at"], "last_at": last["observed_at"],
                                                   "sample_count": checked["sample_count"]}
    return {**summary, "failure_layer": layer}


def verify_calibration_outcome(store, db, task_id, state, *, plan=None):
    from .deployment_comparison import read_result
    from .remote_engine import node_operation_id

    outcome = state.get("outcome") or {}
    job = db.execute("SELECT * FROM operations WHERE id=? AND task_id=? AND action='calibrate'",
                     (outcome.get("job_id"), task_id)).fetchone()
    if (not job or job["status"] != state["status"] or job["status"] not in {"completed", "failed", "cancelled"}
            or outcome.get("task_id") != task_id or outcome.get("kind") != "capacity_calibration"
            or outcome.get("passed") is not (job["status"] == "completed")):
        raise ValueError("Original calibration Job differs from its report")
    data = json.loads(job["data"])
    if data.get("consumer_task_id") != task_id or data.get("candidate_id") != "c1":
        raise ValueError("Original calibration Job belongs to another task or candidate")
    if data.get("dispatch_state") == "not_started":
        event = db.execute("SELECT data FROM events WHERE task_id=? AND kind='job_start_failed' AND json_extract(data,'$.id')=?",
                           (task_id, job["id"])).fetchone()
        receipt = json.loads(event[0]) if event else {}
        if (job["status"] != "failed" or data.get("dispatch_stage") not in {"log", "environment", "spawn"}
                or any(data.get(k) is not None for k in ("pid", "started_epoch", "worker_start_id", "calibration_binding", "result"))
                or receipt.get("action") != "calibrate" or receipt.get("candidate_id") != data["candidate_id"]
                or not data.get("error") or any(data.get(k) != outcome.get(k) or data.get(k) != receipt.get(k)
                                                for k in ("dispatch_state", "dispatch_stage", "error"))):
            raise ValueError("Calibration dispatch differs from its report")
        return
    result = read_result(store, task_id, job, 2 << 20)
    recorded = data["result"]
    if (outcome.get("evidence") != f"jobs/{job['id']}/result.json" or recorded["evidence_sha256"] != outcome.get("evidence_sha256")
            or any(item.get("cleanup_confirmed") is not True for item in (result, recorded, outcome))
            or job["status"] == "completed" and result.get("passed") is not True):
        raise ValueError("Calibration evidence differs from its report")
    binding = data.get("calibration_binding") or {}
    if binding or result.get("node_operation_id") or job["status"] == "completed":
        candidate = next((c for c in state["candidates"] if c["id"] == data["candidate_id"]), {})
        if (binding.get("task_id") != task_id or not candidate or binding.get("candidate_digest") != candidate["digest"]
                or not binding.get("operation_id") == node_operation_id(job["id"], "calibrate") == result.get("node_operation_id")
                or result.get("task_id", task_id) != task_id or result.get("candidate_digest", candidate["digest"]) != candidate["digest"]
                or result.get("node_request_sha256", binding.get("request_sha256")) != binding.get("request_sha256")):
            raise ValueError("Original calibration node operation differs from its report")
    if "failure_log" in result or "failure_log" in recorded or "failure_log" in outcome:
        summary = result.get("failure_log")
        try:
            if (not isinstance(summary, dict) or summary.get("status") != "captured" or summary != recorded.get("failure_log")
                    or summary != outcome.get("failure_log") or job["status"] not in {"failed", "cancelled"}):
                return {"status": "unavailable"}
            if any(item.get("passed") is not False or item.get("capacity_verified") is not False
                   for item in (result, recorded, outcome)):
                return {"status": "unavailable"}
            path = store.path(task_id, f"jobs/{job['id']}/calibration-failure.json")
            archive = read_failure_archive(path)
            checked = failure_log_summary(archive, binding, summary["sha256"])
            def matches(observed):
                return {k: v for k, v in observed.items() if k != "pid_limit_window" or k in summary} == summary
            if not matches(checked):
                if (checked["failure_layer"] not in {"weight_loader_thread_creation", "musa_linker_resource_unavailable", "musa_tp_stream_resource_unavailable"}
                        or not matches(failure_log_summary(archive, binding, summary["sha256"], legacy=True))):
                    return {"status": "unavailable"}
            if (checked["failure_layer"] == "musa_tp_stream_resource_unavailable" and plan is not None
                    and checked.get("next_check") == "inspect_device_stream_and_pid_events"
                    and candidate.get("plan_sha256") == digest(plan)
                    and candidate["digest"] == digest({k: v for k, v in candidate.items() if k not in {"id", "digest"}})
                    and len(plan["gpu_ids"]) > 1):
                checked["stream_comparison"] = {
                    "tp_ranks": len(plan["gpu_ids"]),
                    "procedure": ("两组各用一个新沙箱，保持镜像、设备映射、CPU、内存和 PID 配额相同，全程无需加载权重。"
                                  "各 rank 完成 Gloo 建组后，第一组直接创建 MUSA 流，第二组通过原 TP 通信器创建预热流。"),
                    "interpretation": ("逐 rank 记录失败调用，并核对宿主线程创建、每用户进程限额及容器 cgroup 的 PID 和内存事件。"
                                       "宿主线程创建失败且同期达到限额时，先检查对应限额。只有通信器组失败时，检查 TP 初始化。"
                                       "两组均在建流时失败且宿主线程创建正常时，检查 MUSA 运行时。证据不足或未复现时，根因保留为未知。"),
                }
            return checked
        except (KeyError, TypeError, ValueError, OSError, RecursionError):
            pass
        return {"status": "unavailable"}


def verified_weight_loader_failure(store, db, task_id, state):
    try:
        if state.get("status") != "failed":
            return None
        summary = verify_calibration_outcome(store, db, task_id, state)
        if summary and summary.get("failure_layer") == "weight_loader_thread_creation":
            outcome = state["outcome"]
            return {"task_id": task_id, "job_id": outcome["job_id"], "evidence_sha256": outcome["evidence_sha256"],
                    "failure_log_sha256": summary["sha256"]}
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, RecursionError):
        pass
    return None


def verified_pid_limit_failure(store, db, task_id, state, *, include_target=False):
    try:
        if state.get("status") != "failed":
            return None
        summary = verify_calibration_outcome(store, db, task_id, state)
        if (not summary or summary.get("failure_layer") != "musa_linker_resource_unavailable"
                or summary.get("oom_killed") is not False or summary.get("cgroup_events", {}).get("memory.events.local.oom_kill") != 0):
            return None
        outcome = state["outcome"]
        archive = read_failure_archive(store.path(task_id, f"jobs/{outcome['job_id']}/calibration-failure.json"))
        if digest(archive) != summary["sha256"]:
            return None
        window = archive["cgroup_window"]
        first, last = (window[k]["counters"] for k in ("first", "latest"))
        limit = last["pids.max"]
        if type(limit) is not int or not 64 <= limit <= 1024 or first["pids.max"] != limit or last["pids.current"] != limit:
            return None
        local = summary["cgroup_events"].get("pids.events.local.max")
        if local is not None:
            counter = "pids.events.local"
        elif summary.get("pid_limit_window"):
            counter = "pids.events"
        else:
            return None
        start, end = first[counter]["max"], last[counter]["max"]
        if end <= start:
            return None
        result = {"task_id": task_id, "job_id": outcome["job_id"], "evidence_sha256": outcome["evidence_sha256"],
                  "failure_log_sha256": summary["sha256"], "pid_limit": limit, "counter": counter + ".max",
                  "first": start, "last": end, "sample_count": window["sample_count"]}
        if include_target:
            binding = window["binding"]
            result["pid_target"] = {"container_id": archive["container_id"], "cgroup_path": binding["path"],
                                    "cgroup_device": binding["device"], "boot_id": archive["boot_id"],
                                    "machine_identity": archive["machine_identity"], "task_id": task_id,
                                    "job_id": outcome["job_id"], "failure_log_sha256": summary["sha256"]}
        return result
    except (OSError, ValueError, KeyError, TypeError, AttributeError, IndexError, RecursionError):
        return None


def calibration_scope(executor, probe, *, recovering=False):
    scope = {key: probe.get(key) for key in ("machine_identity", "node_identity", "executor_epoch", "worker_sha256", "root", "boot_id")}
    if (not all(isinstance(v, str) and v for v in scope.values()) or scope["root"] != executor["root"]
            or scope["machine_identity"] != executor["machine_identity"] or scope["node_identity"] != executor.get("node_identity")
            or any(scope[key] != executor.get("probe", {}).get(key) for key in ("executor_epoch", "worker_sha256"))
            or not recovering and scope["boot_id"] != executor.get("probe", {}).get("boot_id")):
        raise ValueError("Calibration executor registration changed")
    return scope


def trace_observations(raw, receipt, gpu_uuids, platform, total_mib, allocator=None):
    if total_mib is not None and (not isinstance(total_mib, list) or len(total_mib) != len(receipt["gpu_ids"])
                                  or any(type(n) not in (int, float) or not 0 < n <= 2**32 for n in total_mib)):
        raise ValueError("Invalid reviewed device memory totals")
    if raw == {}:
        return {}
    core = {"rank_evidence", "memory_trace"}
    pool = core | {"pool_evidence"}
    allocator_fields = pool | {"allocator_evidence"}
    if not isinstance(raw, dict) or set(raw) not in (core, pool, allocator_fields, allocator_fields | {"accounting_evidence"}):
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
                for process in (*snapshot["processes"], *snapshot.get("auxiliary_processes", [])) for uid, used in process["memory_mib"].items()):
            raise ValueError("Process residency exceeds physical device memory")
        if trace and any(used > limit for _, _, row in trace["samples"] if row is not None
                         for used, limit in zip(row, total_mib, strict=True)):
            raise ValueError("Calibration reading exceeds physical device memory")
    observations = {"rank_device_mapping": ranks, "phase_memory_samples": phases}
    if "pool_evidence" in raw:
        observations["rank_state_pool"] = rank_state_pool(raw["pool_evidence"], ranks, rank_evidence, gpu_uuids, total_mib)
    if "allocator_evidence" in raw:
        if not ((platform == "cuda" and allocator is None) or (platform == "musa" and allocator and allocator == musa_allocator_profile(allocator))):
            raise ValueError("Allocator collection requires the matching calibration platform and library")
        observations["rank_allocator_high_water"] = rank_allocator_high_water(raw["allocator_evidence"], rank_evidence,
                                                                             ids, gpu_uuids, total_mib, trace, allocator)
    if "accounting_evidence" in raw:
        if platform != "cuda":
            raise ValueError("NVIDIA process accounting requires a CUDA calibration")
        observations["rank_driver_high_water"] = rank_driver_high_water(raw["accounting_evidence"], rank_evidence, ids, gpu_uuids, total_mib, trace)
    return observations


def checked_calibration_request(row, binding):
    request, operation = row.get("request"), binding["operation_id"]
    if (row.get("operation_id") != operation or row.get("request_digest") != binding["request_sha256"]
            or not isinstance(request, dict) or digest(request) != binding["request_sha256"]
            or request["action"] != "calibrate" or request["candidate"].get("kind") != "capacity_calibration"
            or request["boot_id"] != binding["scope"]["boot_id"] or request["machine_identity"] != binding["scope"]["machine_identity"]
            or request["task_id"] != binding["task_id"] or request["candidate"]["digest"] != binding["candidate_digest"]):
        raise ValueError("Original calibration job binding differs")
    return request


def checked_rank_diagnostic(record, gpu_ids):
    reasons = {"container_identity", "container_inventory", "device_inventory", "resident_count", "scheduler_markers",
               "unattributed_resident", "scheduler_residency", "process_generation", "process_visibility", "sampled", "inspection_denied"}
    if (type(record) is not dict or set(record) != {"expected_ranks", "marker_count", "markers_match", "checkpoints"}
            or type(record["expected_ranks"]) is not int or record["expected_ranks"] != len(gpu_ids)
            or type(record["marker_count"]) is not int or not 0 <= record["marker_count"] <= 2**20
            or type(record["markers_match"]) is not bool or record["markers_match"] and record["marker_count"] != len(gpu_ids)
            or type(record["checkpoints"]) is not dict or set(record["checkpoints"]) != {"loaded", "warmed"}):
        raise ValueError("Invalid calibration rank diagnostic")
    for checkpoint in record["checkpoints"].values():
        if (type(checkpoint) is not dict or "reason" not in checkpoint or set(checkpoint) - {"reason", "residents", "marker_count"}
                or type(checkpoint["reason"]) is not str or checkpoint["reason"] not in reasons
                or "marker_count" in checkpoint and (type(checkpoint["marker_count"]) is not int or not 0 <= checkpoint["marker_count"] <= 2**20)
                or "residents" in checkpoint and (type(checkpoint["residents"]) is not int or not 0 <= checkpoint["residents"] <= 8192)
                or checkpoint["reason"] == "sampled" and
                (checkpoint.get("marker_count") != len(gpu_ids) or not len(gpu_ids) <= checkpoint.get("residents", -1) <= 256)):
            raise ValueError("Invalid calibration checkpoint diagnostic")
    return record


def checked_calibration(row, binding):
    request = checked_calibration_request(row, binding)
    operation = binding["operation_id"]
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
    raw = {key: value[key] for key in ("rank_evidence", "memory_trace", "pool_evidence", "allocator_evidence", "accounting_evidence") if key in value}
    totals = request.get("gpu_total_mib")
    if ("gpu_total_mib" in request and (not raw or totals is None)
            or ("allocator_evidence" in raw) != (request.get("calibration_schema") in {4, 5, 6})
            or ("accounting_evidence" in raw) != (request.get("calibration_schema") == 6)
            or ("allocator_profile" in request) != (request.get("calibration_schema") == 5)
            or request.get("calibration_schema") == 5 and request.get("recipe", {}).get("platform") != "musa"
            or "calibration_schema" in request and
            (type(request["calibration_schema"]) is not int or request["calibration_schema"] not in {3, 4, 5, 6} or "pool_evidence" not in raw or totals is None)):
        raise ValueError("Incomplete calibration trace envelope or reviewed device memory totals")
    traces = trace_observations(raw, value, request.get("gpu_uuids"), request.get("recipe", {}).get("platform"), totals, request.get("allocator_profile"))
    observations = {**readings, "state_pool_log": allocation, **traces}
    missing = calibration_measurements(observations, request["gpu_ids"], expected["workload"], totals)
    result = {**expected, "container_id": value["container_id"], "passed": True, "capacity_verified": False, "cleanup_confirmed": True,
              "observations": observations, "missing_measurements": missing}
    if raw:
        result["measurement_evidence"] = raw
    if "rank_diagnostic" in value:
        if "rank_evidence" not in raw or raw["rank_evidence"] is not None:
            raise ValueError("Unexpected diagnostic for calibration rank evidence")
        result["rank_diagnostic"] = checked_rank_diagnostic(value["rank_diagnostic"], request["gpu_ids"])
    return result


def calibration_measurements(observations, gpu_ids, workload, total_mib=None):
    base = {"state_pool_log", "device_free_mib", "output_token_sha256"}
    measured = base | {"rank_device_mapping", "phase_memory_samples"}
    pool = measured | {"rank_state_pool"}
    allocator = pool | {"rank_allocator_high_water"}
    if not isinstance(observations, dict) or set(observations) not in (base, measured, pool, allocator, allocator | {"rank_driver_high_water"}):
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
    if "rank_allocator_high_water" in observations and observations["rank_allocator_high_water"] is None:
        missing.append("rank_allocator_high_water")
    if "rank_driver_high_water" in observations and observations["rank_driver_high_water"] is None:
        missing.append("rank_driver_high_water")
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
