import asyncio
import base64
import gzip
import hashlib
import io
import json
import math
import os
import re
import time
import zlib
from bisect import bisect_right
from contextlib import ExitStack, contextmanager

import httpx

from repopilot.storage import atomic_json

from . import benchmark, stream_trace
from .engine_source import artifact_path
from .inference_http import GenerationStream
from .operator_trace import (
    MAX_TRACE_BYTES,
    TraceEvidenceError,
    activity_counts,
    kernel_coverage,
    observed_operator_shapes,
    summarize_document,
    trace_bytes,
)
from .software_templates import (
    BF16_RMS,
    MUSA_BF16_RMS,
    SHAPED_OPERATORS,
    SWIGLU,
    SWIGLU_MODULE,
    operator_shape,
    swiglu_image,
    valid_bf16_shape,
)
from .store import deployment_assets, digest, read_private_archive

BF16_TRACE_TYPES = {"bfloat16", "torch.bfloat16", "c10::bfloat16", "struct c10::bfloat16"}
MUSA_RMS = {"musa_csrc_rmsnorm", "musa_csrc_fused_add_rmsnorm"}
RMS_FORWARD = {"aten::rms_norm", "aten::_fused_rms_norm", "aten.rms_norm.default", "aten._fused_rms_norm.default"}
PROFILE_LOG_MARKERS = re.compile(
    rb"^\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d[^\]\r\n]{0,48}\] "
    rb"(?:Profiling starts\. Traces will be saved to: (?P<start>\S+) \(with profile id: \d{1,20}(?:\.\d{1,12})?\)"
    rb"|(?P<stop>Stop profiling\.\.\.)|Profiling done\. Traces are saved to: (?P<end>\S+))\r?$", re.MULTILINE)
MT_PERF_ABORT = re.compile(rb"^Aborting MUPTI: MT-Perf not able to establish (km|hw) connection!\r?$", re.MULTILINE)


def profiler_connection_errors(path, job, runtime):
    if runtime not in ("docker", "remote-docker") or not isinstance(job, str) or not re.fullmatch("[a-f0-9]{32}", job):
        return None
    try:
        raw = read_private_archive(path, 2 << 20)
    except (OSError, ValueError):
        return None
    target = ("/pilot-profile/" if runtime == "remote-docker" else "/state/profile-") + job
    output = target.encode("ascii")
    markers = list(PROFILE_LOG_MARKERS.finditer(raw))
    starts = [i for i, item in enumerate(markers) if item["start"] == output]
    ends = [i for i, item in enumerate(markers) if item["end"] == output]
    if len(starts) != 1 or ends != [starts[0] + 2] or not markers[starts[0] + 1]["stop"]:
        return None
    start, stop = markers[starts[0]:starts[0] + 2]
    errors = MT_PERF_ABORT.findall(raw, start.end(), stop.start())
    if errors:
        return {"code": "musa_mt_perf_connection_failed", "km_errors": errors.count(b"km"), "hw_errors": errors.count(b"hw"),
                "log_sha256": hashlib.sha256(raw).hexdigest()}


def record_profiler_diagnostic(directory, result, image):
    profile, identity = result.get("operator_profile"), result.get("identity")
    if not isinstance(profile, dict) or not isinstance(identity, dict) or not isinstance(image, dict):
        return
    coverage = profile.get("compute_coverage")
    recipe = image.get("stack_recipe")
    platform = image.get("platform") or (recipe.get("platform") if isinstance(recipe, dict) else None)
    if (not isinstance(coverage, dict) or coverage.get("status") != "compute_kernels_missing" or coverage.get("expected_ranks") != 1
            or platform != "musa"
            or profile.get("job_id") != result.get("job_id") or profile.get("job_id") != directory.name
            or identity.get("passed") is not True or identity.get("engine") != "sglang"
            or not all(identity.get(k) and profile.get(k) == identity[k] for k in ("container_id", "started_at"))):
        return
    diagnostic = profiler_connection_errors(directory / "engine.log", directory.name, identity.get("runtime"))
    if diagnostic:
        coverage["profiler_diagnostic"] = diagnostic


class ProfileRecoveryRequired(RuntimeError):
    def __init__(self, message, diagnostic=None):
        super().__init__(message)
        self.diagnostic = diagnostic
        self.prior_requests = None


def control_failure(phase, error):
    diagnostic = {"stage": phase, "code": "control_unconfirmed"}
    if isinstance(error, httpx.HTTPStatusError):
        diagnostic["http_status"] = error.response.status_code
    elif isinstance(error, httpx.TimeoutException):
        diagnostic["code"] = "control_timeout"
    detail = f"HTTP {diagnostic['http_status']}" if "http_status" in diagnostic else diagnostic["code"]
    return ProfileRecoveryRequired(f"Reconcile the original profiler {phase} operation ({detail})", diagnostic)


async def stop_profile(endpoint, guard, read_seconds):
    interrupted = getattr(guard, "interrupted", lambda: False)
    cleanup = interrupted()
    budget = min(5, read_seconds) if cleanup else read_seconds
    deadline = getattr(guard, "deadline", None)
    if deadline is not None:
        budget = min(budget, deadline - time.time())
    if budget <= 0:
        raise ProfileRecoveryRequired("Task deadline reached before profiler stop; reconcile the original operation",
                                      {"stage": "stop", "code": "control_deadline"})
    stop_by = asyncio.get_running_loop().time() + budget
    async with httpx.AsyncClient(timeout=httpx.Timeout(min(5, budget), read=budget), trust_env=False,
                                 follow_redirects=False) as client:
        async def submit():
            async with client.stream("POST", endpoint + "/stop_profile") as response:
                response.raise_for_status()

        request = asyncio.create_task(submit())
        try:
            async with asyncio.timeout_at(stop_by):
                while not request.done():
                    await asyncio.wait({request}, timeout=0.2)
                    if not request.done() and not cleanup and interrupted():
                        raise ProfileRecoveryRequired("Profiler stop interrupted; reconcile the original operation",
                                                      {"stage": "stop", "code": "control_interrupted"})
                await request
        except TimeoutError as error:
            raise httpx.ReadTimeout("Profiler stop timed out") from error
        finally:
            request.cancel()
            await asyncio.gather(request, return_exceptions=True)


def trace_failure(descriptor, remote, stage, error):
    diagnostic = error.diagnostic if isinstance(error, TraceEvidenceError) else {"code": "unverified"}
    return {**descriptor, "status": "trace_unverified", "reason": "remote_trace_unverified" if remote else str(error)[:180],
            "diagnostic": {"stage": stage, **diagnostic}}


def failed_profile_archive(directory, files, diagnostic):
    if diagnostic.get("code") not in {"uncompressed_byte_limit", "event_limit", "group_limit", "string_limit",
                                      "number_limit", "depth_limit", "event_field_limit", "group_name_limit",
                                      "parser_unavailable", "invalid_gpu_event", "no_gpu_events"}:
        return False
    try:
        if not 1 <= len(files) <= 8 or sum(item["bytes"] for item in files) > MAX_TRACE_BYTES:
            return False
        for rank, item in enumerate(files):
            if item["file"] != f"rank-{rank:02}.json.gz" or not 0 < item["bytes"] <= MAX_TRACE_BYTES:
                return False
            content = read_private_archive(directory / item["file"], item["bytes"])
            if len(content) != item["bytes"] or hashlib.sha256(content).hexdigest() != item["sha256"]:
                return False
        return True
    except (KeyError, TypeError, ValueError, OSError):
        return False


def swiglu_device_call(events, root):
    ranges, launches, kernels, repeated = {}, {}, {}, set()
    for event in events:
        if not isinstance(event, dict) or event.get("ph") != "X":
            continue
        kind, name = event.get("cat"), event.get("name")
        args = event.get("args")
        link = args.get("correlation") if isinstance(args, dict) else None
        begin, duration = event.get("ts"), event.get("dur")
        timed = event_window(event)
        correlated = type(link) is int and link > 0
        if kind == "kernel" and correlated:
            if link in kernels:
                repeated.add(link)
            kernels[link] = begin if timed and name == "_pilot_swiglu" else None
            continue
        thread = (event.get("pid"), event.get("tid"))
        if any(type(v) is not int for v in thread) or not isinstance(name, str):
            continue
        if timed and kind == "python_function" and module_call(name, root, (SWIGLU_MODULE,)):
            ranges.setdefault(thread, []).append((begin, begin + duration))
        elif kind in {"cuda_driver", "cuda_runtime"} and name in {"cuLaunchKernel", "cuLaunchKernelEx", "cudaLaunchKernel", "cudaLaunchKernelExC"}:
            if correlated:
                if link in launches:
                    repeated.add(link)
                launches[link] = (thread, begin, begin + duration) if timed else None
    for intervals in ranges.values():
        intervals.sort()
    for link, kernel_start in kernels.items():
        if link not in repeated and kernel_start is not None and launches.get(link):
            thread, begin, end = launches[link]
            intervals = ranges.get(thread, [])
            index = bisect_right(intervals, (begin, math.inf)) - 1
            if index >= 0 and begin <= kernel_start and end <= intervals[index][1]:
                return True
    return False


def module_call(name, root, modules):
    if isinstance(name, str) and name.startswith(root):
        match = re.fullmatch(r"([^():\s]{1,240})(?:\(\d+\)|:\d+):?\s+(?:run|\[run\])", name[len(root):])
        if match and match[1] in modules:
            return match[1]


def event_window(event):
    begin, duration = event.get("ts"), event.get("dur")
    if all(type(v) in (int, float) and abs(v) <= 2**53 for v in (begin, duration)) and duration > 0 and begin + duration > begin:
        return begin, begin + duration


def unweighted_bf16_input(args):
    shapes, types, values = (args.get(k) for k in ("Input Dims", "Input type", "Concrete Inputs"))
    if not all(isinstance(v, list) and len(v) == 4 for v in (shapes, types, values)):
        return None
    shape = shapes[0]
    if (not valid_bf16_shape(shape) or shapes[1:] != [[], [], []]
            or not isinstance(types[0], str) or types[0].lower() not in BF16_TRACE_TYPES
            or types[1] != "ScalarList" or types[2] != "" or types[3] not in ("double", "Scalar")
            or values[0] != "" or values[2] != "" or not isinstance(values[1], str)
            or not re.fullmatch(r"\[\s*" + str(shape[1]) + r"\s*\]", values[1])
            or not isinstance(values[3], str) or len(values[3]) > 32):
        return None
    try:
        if float(values[3]) != 1e-6:
            return None
    except ValueError:
        return None
    return shape


def rmsnorm_calls(events, root, modules):
    calls, repeated, runs = {}, set(), {}
    for event in events:
        if not isinstance(event, dict) or event.get("ph") != "X":
            continue
        kind, name = event.get("cat"), event.get("name")
        args = event.get("args")
        thread = (event.get("pid"), event.get("tid"))
        if kind == "python_function":
            module = module_call(name, root, modules)
            if module and all(type(v) is int for v in thread) and (window := event_window(event)):
                runs.setdefault(thread, []).append((*window, module))
        elif kind == "cpu_op" and isinstance(args, dict):
            link = args.get("External id")
            if type(link) is int and 0 < link < 2**63:
                if link in calls:
                    repeated.add(link)
                known = isinstance(name, str) and (name in RMS_FORWARD or name.rpartition("::")[2] in MUSA_RMS)
                calls[link] = (name, args, thread, event_window(event)) if known else None
    for ranges in runs.values():
        ranges.sort()
    found, incomplete = {}, {}
    for event in events:
        if not isinstance(event, dict) or event.get("cat") != "kernel" or event.get("ph") != "X" or not isinstance(event.get("args"), dict):
            continue
        link, kernel = event["args"].get("External id"), event.get("name")
        if (type(link) is not int or link in repeated or not calls.get(link) or not isinstance(kernel, str)
                or not 0 < len(kernel) <= 180 or not kernel.isprintable()):
            continue
        name, args, thread, window = calls[link]
        if name not in RMS_FORWARD:
            incomplete[kernel] = "musa_weighted_rmsnorm"
            continue
        gpu = event_window(event)
        shape = unweighted_bf16_input(args)
        if not (gpu and window and window[0] <= gpu[0] and shape and all(type(v) is int for v in thread)):
            types = args.get("Input type")
            if isinstance(types, list) and types and isinstance(types[0], str) and types[0].lower() in BF16_TRACE_TYPES:
                incomplete.setdefault(kernel, "unweighted_bf16_rmsnorm_arguments")
            continue
        key = (kernel, name, *shape)
        if key not in found:
            if len(found) >= 64:
                continue
            found[key] = {"kernel": kernel, "operator": name, "input_shapes": args["Input Dims"],
                          "input_dtypes": [args["Input type"][0], "ScalarList", "untyped", args["Input type"][3]], "run_modules": []}
        ranges = runs.get(thread, [])
        index = bisect_right(ranges, (window[0], math.inf, "")) - 1
        if index >= 0 and window[1] <= ranges[index][1] and ranges[index][2] not in found[key]["run_modules"]:
            found[key]["run_modules"].append(ranges[index][2])
    return list(found.values()), incomplete


def trace_contents(path, module_paths=(), *, remote=False, primary_inputs=False, expanded_budget=None, include_activity=False):
    content = trace_bytes(path, MAX_TRACE_BYTES)
    activity = activity_counts() if include_activity else None
    with ExitStack() as stack:
        source = io.BytesIO(content)
        if path.suffix == ".gz":
            source = stack.enter_context(gzip.GzipFile(fileobj=source))
        try:
            limit = min(MAX_TRACE_BYTES, expanded_budget[0]) if expanded_budget is not None else MAX_TRACE_BYTES
            data = source.read(limit + 1)
            if expanded_budget is not None and len(data) > expanded_budget[0]:
                raise TraceEvidenceError("uncompressed_byte_limit", "Trace exceeds the expanded byte budget", stream_trace.MAX_EXPANDED_BYTES)
            if expanded_budget is not None and len(data) > MAX_TRACE_BYTES and path.suffix == ".gz":
                del data
                source.seek(0)
                ranked = stream_trace.ranking_trace(source, expanded_budget[0], activity=activity)
                expanded_budget[0] -= ranked["expanded_bytes"]
                return {"sha256": hashlib.sha256(content).hexdigest(), "bytes": len(content), **ranked}
        except (EOFError, gzip.BadGzipFile, zlib.error) as error:
            raise TraceEvidenceError("invalid_compression", "Invalid compressed service trace") from error
    if len(data) > MAX_TRACE_BYTES:
        raise TraceEvidenceError("uncompressed_byte_limit", "Trace exceeds the uncompressed size limit", MAX_TRACE_BYTES)
    if expanded_budget is not None:
        expanded_budget[0] -= len(data)
    try:
        doc = json.loads(data, object_pairs_hook=rank_metadata_object if include_activity else None)
    except (ValueError, RecursionError) as error:
        raise TraceEvidenceError("invalid_json", "Trace is not valid JSON") from error
    summary = summarize_document(doc, 10, activity=activity)
    linked = {"activity": activity} if include_activity else {}
    root = "/pilot-packages/" if remote else "/engine/"
    if primary_inputs:
        calls, incomplete = rmsnorm_calls(doc["traceEvents"], root, module_paths)
        linked["rmsnorm_review"] = (calls, incomplete)
        if SWIGLU_MODULE in module_paths:
            linked["swiglu_device_call"] = swiglu_device_call(doc["traceEvents"], "/pilot-packages/" if remote else "/engine/")
        changed = False
        for event in doc["traceEvents"]:
            if not isinstance(event, dict) or event.get("cat") != "cpu_op" or not isinstance(event.get("args"), dict):
                continue
            dims, types = (event["args"].get(k) for k in ("Input Dims", "Input type"))
            if not isinstance(dims, list) or not isinstance(types, list) or not (len(dims) == len(types) <= 16):
                continue
            for i in range(1, len(types)):
                if dims[i] == [] and types[i] == "":
                    types[i] = "untyped"
                    changed = True
        if changed:
            kernels = {row["name"] for row in summary["top"] if row["category"] == "kernel"}
            linked["service_input_shapes"] = observed_operator_shapes(doc["traceEvents"], kernels)
    observed = set()
    if module_paths:
        for event in doc["traceEvents"]:
            if not isinstance(event, dict) or event.get("cat") != "python_function" or event.get("ph") != "X":
                continue
            if module := module_call(event.get("name"), root, module_paths):
                observed.add(module)
    return {"sha256": hashlib.sha256(content).hexdigest(), "bytes": len(content), "summary": summary, "observed_run_modules": sorted(observed), **linked}


def rank_metadata_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result and key in {"rank", "world_size", "distributedInfo"}:
            raise ValueError("Ambiguous distributed trace metadata")
        result[key] = value
    return result


def collect_traces(directory, module_paths=(), *, remote=False, primary_inputs=False, allow_ranking=False, include_activity=False):
    directory = artifact_path(directory)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError("Profile directory changed")
    files = []
    for entry in directory.iterdir():
        if entry.is_symlink() or not entry.is_file() or not re.fullmatch(r"[\w.-]{1,180}\.json(?:\.gz)?", entry.name):
            raise ValueError("Unexpected entry in the service profile directory")
        files.append(entry)
        if len(files) > 8:
            raise ValueError("Profile exceeds the rank trace file limit")
    if not files:
        raise ValueError("Engine produced no trace files")
    expanded = [stream_trace.MAX_EXPANDED_BYTES] if allow_ranking else None
    return [{"file": path.name, **trace_contents(path, module_paths, remote=remote, primary_inputs=primary_inputs, expanded_budget=expanded, include_activity=include_activity)}
            for path in sorted(files)]


def profiled_modules(candidate):
    source = candidate.get("engine_source") or {}
    recipe = source.get("profile") or {}
    return [recipe["module"]] if recipe.get("backend") == "sglang-node-module" else source.get("changed_files", [])


def profile_gate(profile, candidate, expected, *, coverage=None):
    coverage = coverage or kernel_coverage(profile.get("traces") or [], expected)
    return profile["status"] == "captured" and coverage["status"] == "compute_kernels_observed" and ("analysis_scope" not in profile
            or profile["analysis_scope"] == stream_trace.PROTOCOL and not profiled_modules(candidate))


def require_profile_gate(review):
    from .deployment_comparison import require

    coverage = review["compute_coverage"]["status"]
    require(coverage == "compute_kernels_observed", coverage)
    require(review["operator_gate_qualified"], "operator_function_execution_unverified")


def operator_inputs(traces, template):
    if any(trace.get("analysis_scope") == stream_trace.PROTOCOL for trace in traces):
        return
    dtypes = {"half": "torch.float16", "c10::half": "torch.float16", "float16": "torch.float16", "torch.float16": "torch.float16",
              "bfloat16": "torch.bfloat16", "c10::bfloat16": "torch.bfloat16", "torch.bfloat16": "torch.bfloat16"}
    for trace in traces:
        summary = trace["summary"]
        kernel = next((r["name"] for r in summary["top"] if r["category"] == "kernel"), None)
        if template in BF16_RMS:
            if trace.get("rmsnorm_hotspot_inconclusive"):
                continue
            for hit in trace.get("unweighted_bf16_rmsnorm", []):
                if hit["kernel"] == kernel:
                    yield hit, "torch.bfloat16", 0
            continue
        for hit in summary.get("operator_shapes", []):
            if hit["kernel"] != kernel:
                continue
            if template != SWIGLU and hit["operator"] in RMS_FORWARD:
                dtype = dtypes.get(hit["input_dtypes"][0].lower())
                if dtype:
                    yield hit, dtype, 0
            elif template == SWIGLU and hit["operator"] in {"sgl_kernel::silu_and_mul", "sgl_kernel.silu_and_mul.default"}:
                shapes = hit["input_shapes"]
                if len(shapes) == 2 and all(dtypes.get(t.lower()) == "torch.bfloat16" for t in hit["input_dtypes"]):
                    for i, packed in enumerate(shapes):
                        if operator_shape(template, packed) and shapes[1-i] == [packed[0], packed[1] // 2]:
                            yield hit, "torch.bfloat16", i


def public_trace_labels(traces):
    for item in traces:
        labels = [point["name"] for point in item["summary"]["top"]]
        labels.extend(hit["kernel"] for hit in item.get("unweighted_bf16_rmsnorm", []))
        for shape in item["summary"].get("operator_shapes", []):
            labels.extend([shape["operator"], shape["kernel"], *shape["input_dtypes"]])
        if any(re.search(r"[/\\]", label) for label in labels):
            return False
    return True


def profile_exchange(engine, scope, op, **options):
    try:
        result = engine.call("service_profile", {"scope": scope, "op": op, **options})
    except InterruptedError:
        raise
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
        raise TraceEvidenceError("node_operation_unconfirmed", "Remote service profile operation unconfirmed") from error
    if not isinstance(result, dict) or set(result) != {"op", "scope", "value"} or result["scope"] != scope or result["op"] != op:
        raise TraceEvidenceError("scope_mismatch", "Remote service profile belongs to a different operation")
    return result["value"]


def download_profile(engine, scope, directory, guard):
    files = profile_exchange(engine, scope, "manifest")
    if (not isinstance(files, list) or not 1 <= len(files) <= 8 or any(
            not isinstance(item, dict) or set(item) != {"file", "bytes", "sha256"}
            or item["file"] not in (f"rank-{i:02}.json", f"rank-{i:02}.json.gz")
            or type(item["bytes"]) is not int or item["bytes"] <= 0
            or not re.fullmatch(r"[0-9a-f]{64}", str(item["sha256"])) for i, item in enumerate(files))):
        raise TraceEvidenceError("invalid_manifest", "Invalid remote service trace manifest")
    if sum(item["bytes"] for item in files) > MAX_TRACE_BYTES:
        raise TraceEvidenceError("download_byte_limit", "Remote service trace exceeds its admitted scope", MAX_TRACE_BYTES)
    written = []
    try:
        for index, item in enumerate(files):
            hashed = hashlib.sha256()
            path = directory / item["file"]
            with open(path, "xb", opener=lambda name, flags: os.open(name, flags, 0o600)) as stream:
                written.append(path)
                for offset in range(0, item["bytes"], 512 << 10):
                    guard.check()
                    size = min(512 << 10, item["bytes"] - offset)
                    encoded = profile_exchange(engine, scope, "read", index=index, offset=offset)
                    if not isinstance(encoded, str) or len(encoded) != 4 * ((size + 2) // 3):
                        raise TraceEvidenceError("invalid_chunk", "Incomplete remote trace transfer")
                    try:
                        block = base64.b64decode(encoded, validate=True)
                    except ValueError as error:
                        raise TraceEvidenceError("invalid_chunk", "Remote trace chunk is not valid base64") from error
                    if len(block) != size:
                        raise TraceEvidenceError("invalid_chunk", "Remote trace chunk has incorrect size")
                    hashed.update(block)
                    stream.write(block)
                stream.flush()
                os.fsync(stream.fileno())
            if hashed.hexdigest() != item["sha256"]:
                raise TraceEvidenceError("digest_mismatch", "Remote service trace changed during transfer")
        if profile_exchange(engine, scope, "manifest") != files:
            raise TraceEvidenceError("manifest_changed", "Remote trace generation changed")
    except BaseException:
        for path in written:
            path.unlink(missing_ok=True)
        raise
    return files


@contextmanager
def profile_workspace(engine, scope, receipt, descriptor):
    if not scope:
        yield
        return
    try:
        if profile_exchange(engine, scope, "prepare") is not True:
            raise ValueError("Unconfirmed profile workspace")
    except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
        raise ProfileRecoveryRequired("Original remote profile preparation must be reconciled") from error
    cleanup = True
    try:
        yield
    except ProfileRecoveryRequired:
        cleanup = False
        raise
    finally:
        if cleanup:
            try:
                if profile_exchange(engine, scope, "cleanup") is not True:
                    raise ValueError("Unconfirmed profile cleanup")
                current = json.loads(receipt.read_bytes())
                if not all(current.get(k) == v for k, v in descriptor.items()):
                    raise ValueError("Profile receipt changed")
                atomic_json(receipt, {**current, "workspace_cleaned": True}, private=True)
            except (OSError, ValueError, KeyError, TypeError, RuntimeError) as error:
                raise ProfileRecoveryRequired("Original remote profile workspace cleanup is unconfirmed") from error


def profile_service(engine, identity, guard, workload, vocabulary):
    job = engine.task.get("_operation_id")
    remote = identity.get("runtime") == "remote-docker"
    if (identity.get("runtime") not in {"docker", "remote-docker"} or identity.get("engine") != "sglang" or not identity.get("passed")
            or not re.fullmatch(r"[a-f0-9]{32}", str(job))):
        raise ValueError("Only a managed SGLang container can collect this service trace")
    base, state, _ = engine.paths()
    name = "profile-" + job
    directory = artifact_path(state / name)
    directory.mkdir(mode=0o700)
    receipt = artifact_path(base / (name + ".json"))
    modules = profiled_modules(engine.candidate)
    capture = {"record_shapes": True, "with_stack": bool(modules)}
    descriptor = {"job_id": job, "task_id": engine.task["id"], "candidate_id": engine.candidate["id"],
                  "candidate_digest": engine.candidate["digest"], "container_id": identity["container_id"],
                  "started_at": identity["started_at"], "directory": name, "requested_capture": capture}
    scope = None
    if remote:
        scope = {k: descriptor[k] for k in ("job_id", "task_id", "candidate_digest", "container_id", "started_at")}
        scope.update({k: identity[k] for k in ("machine_identity", "boot_id", "launch_operation")}, grant_id=engine.task["plan"]["authorization_id"])
        scope.update({k: engine.executor["probe"][k] for k in ("worker_sha256", "executor_epoch")})
        descriptor["remote_scope"] = scope
    guard.check()
    length = workload["input_lengths"][0]
    payload = benchmark.payload(engine.performance_payload(length, workload), length, workload, "service-profile", vocabulary)
    control = {"output_dir": "/pilot-profile/" + job if remote else "/state/" + name, "activities": ["CPU", "GPU"], **capture}
    endpoint = engine.endpoint()
    if engine.verify_identity() != identity:
        raise ValueError("Service changed before profiling")
    atomic_json(receipt, {**descriptor, "status": "starting"})
    with profile_workspace(engine, scope, receipt, descriptor), httpx.Client(timeout=5, trust_env=False, follow_redirects=False) as client:
        try:
            with client.stream("POST", endpoint + "/start_profile", json=control) as response:
                if response.status_code in {400, 404, 405, 409, 422}:
                    status = "busy_or_rejected" if response.status_code in {400, 409} else "unsupported"
                    result = {**descriptor, "status": status, "diagnostic": {"stage": "start", "code": "http_rejected", "http_status": response.status_code}}
                    atomic_json(receipt, result, private=True)
                    return result
                response.raise_for_status()
        except httpx.HTTPError as exc:
            raise control_failure("start", exc) from exc
        try:
            guard.check()
            sample = engine.request(payload, native=True, timeout=workload["timeout_seconds"], guard=guard)
        finally:
            try:
                if engine.verify_identity() != identity:
                    raise ValueError("Service changed while profiling")
                asyncio.run(stop_profile(endpoint, guard, workload["timeout_seconds"]))
                atomic_json(receipt, {**descriptor, "status": "stopped"})
            except ProfileRecoveryRequired:
                raise
            except (OSError, ValueError, RuntimeError, httpx.HTTPError) as exc:
                raise control_failure("stop", exc) from exc
        if (not sample.get("ok") or sample.get("input_tokens") != length or sample.get("output_tokens") != workload["max_new_tokens"]
                or engine.verify_identity() != identity):
            return {**descriptor, "status": "request_or_identity_unverified"}
        if remote:
            try:
                files = download_profile(engine, scope, directory, guard)
                atomic_json(receipt, {**descriptor, "status": "stopped", "files": files}, private=True)
            except InterruptedError:
                raise
            except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
                return trace_failure(descriptor, remote, "download", exc)
    try:
        traces = collect_traces(directory, modules, remote=remote, allow_ranking=True, include_activity=True)
        if remote and not public_trace_labels(traces):
            raise TraceEvidenceError("unsupported_labels", "Unsupported remote service trace labels")
    except (OSError, ValueError, EOFError, RecursionError, zlib.error) as exc:
        failure = trace_failure(descriptor, remote, "parse", exc)
        if remote and failed_profile_archive(directory, files, failure["diagnostic"]):
            failure.update(retained_files=files, sample=sample, input_length=length, input_payload_sha256=digest(payload),
                           output_tokens=workload["max_new_tokens"])
        elif remote:
            for item in files:
                (directory / item["file"]).unlink(missing_ok=True)
        return failure
    return {**descriptor, "status": "captured", **({"analysis_scope": stream_trace.PROTOCOL} if any("analysis_scope" in t for t in traces) else {}),
            "compute_coverage": kernel_coverage(traces, len((engine.task.get("plan") or {}).get("gpu_ids") or [])),
            "sample": sample, "input_length": length, "input_payload_sha256": digest(payload),
            "output_tokens": workload["max_new_tokens"], "traces": traces, "scope": "service_window"}


def validated_operator(db, build_id, task, image):
    from .build_validation import build_validation, replay_bf16_results
    from .deployment_comparison import require

    require(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='build_tasks'").fetchone(), "operator_build_not_found")
    row = db.execute("SELECT data FROM build_tasks WHERE id=?", (build_id,)).fetchone()
    require(row, "operator_build_not_found")
    original = json.loads(row[0])
    build = replay_bf16_results(db, original)
    validation = build_validation(build)
    require(validation.get("operator_retest") == "reproduced" and validation.get("gpu_numerical") == "passed", "operator_retest_missing")
    frozen = next(c for c in build["candidates"] if c["candidate_id"] == validation["candidate_id"])
    results = [r for r in build["results"] if r["candidate_id"] == frozen["candidate_id"]][-2:]
    for result in [r for r in original["results"] if r["candidate_id"] == frozen["candidate_id"]][-2:]:
        op = db.execute("SELECT result FROM build_operations WHERE id=? AND task_id=?", (result["operation_id"], build_id)).fetchone()
        require(op and json.loads(op[0]) == result, "operator_build_receipt_changed")
    scope = build["execution_scope"]
    require(scope.get("server_id") == task["plan"]["machine_id"] and scope.get("gpu_ids") == task["plan"]["gpu_ids"]
            and scope.get("image_digest") == image, "operator_environment_mismatch")
    proof = results[-1]["business_evidence"]
    accuracy = {}
    template = build.get("validation_template")
    if template in SHAPED_OPERATORS:
        accuracy = {"reference_dtype": proof["reference_dtype"], "compute_capability": proof["compute_capability"],
                    "max_scaled_error": max(case["max_scaled_error"] for r in results for case in r["business_evidence"]["cases"]),
                    "tolerance": 1 / 128}
    return {"task_id": build_id, "candidate_id": frozen["candidate_id"], "source_sha256": frozen["files"]["kernel.py"],
            "numerical": "passed", "microbenchmark": "reproduced", "operations": [r["operation_id"] for r in results],
            "device": results[-1]["benchmark_environment"]["device"], "driver": results[-1]["benchmark_environment"]["driver"],
            "template": template, "benchmark_shape": proof["benchmark_shape"], "benchmark_dtype": proof["benchmark_dtype"],
            **({k: proof[k] for k in ("native_operator", "native_output_index", "sglang_version")} if template == SWIGLU else {}),
            **({"bf16_accuracy": accuracy} if accuracy else {})}


def review_profile(infra, db, task, job, build_id):
    from .deployment_comparison import (
        Incomparable,
        approved_environment,
        read_artifact,
        read_result,
        require,
    )
    from .remote_engine import node_operation_id

    tid = task["id"]
    row = db.execute("SELECT * FROM operations WHERE task_id=? AND id=? AND action IN ('test','rollback') AND status='completed'",
                     (tid, job)).fetchone()
    require(row and task["plan"]["workload"].get("operator_profile"), "profile_job_not_eligible")
    data = json.loads(row["data"])
    raw = read_result(infra.store, tid, row, 16 << 20)
    candidate = next((c for c in task["state"]["candidates"] if c["id"] == data.get("candidate_id")), None)
    profile, identity = raw.get("operator_profile", {}), raw.get("identity", {})
    require(candidate and data.get("consumer_task_id") == tid and raw.get("job_id") == job and profile.get("task_id") == tid
            and profile.get("job_id") == job and profile.get("candidate_id") == raw.get("candidate_id") == candidate["id"]
            and profile.get("candidate_digest") == raw.get("candidate_digest") == identity.get("config_digest") == candidate["digest"]
            and profile.get("container_id") == identity["container_id"]
            and profile.get("started_at") == identity["started_at"] and identity.get("runtime") in {"docker", "remote-docker"}
            and identity.get("engine") == "sglang" and identity.get("passed") is True and raw["gates"].get("identity") is True
            and profile["directory"] == "profile-" + job, "profile_binding_mismatch")
    if profile.get("status") == "trace_unverified":
        diagnostic = profile.get("diagnostic") or {}
        reason = str(diagnostic.get("code"))
        if diagnostic.get("stage") == "parse" and re.fullmatch("[a-z_]{1,48}", reason):
            raise Incomparable(f"profile_parse_{reason}")
    require(profile.get("status") == "captured" and (profile.get("sample") or {}).get("ok") is True, "profile_capture_unverified")
    receipt = infra.store.path(tid, f"candidates/{candidate['id']}/profile-{job}.json")
    stopped = json.loads(read_artifact(artifact_path(receipt), 16384))
    binding = ("job_id", "task_id", "candidate_id", "candidate_digest", "container_id", "started_at", "directory")
    expected = {**{k: profile[k] for k in binding}, "status": "stopped"}
    if "requested_capture" in profile:
        capture = profile["requested_capture"]
        require(isinstance(capture, dict) and set(capture) == {"record_shapes", "with_stack"}
                and capture["record_shapes"] is True and capture["with_stack"] is bool(profiled_modules(candidate)),
                "profile_capture_mismatch")
        expected["requested_capture"] = capture
    remote = identity["runtime"] == "remote-docker"
    if remote:
        require(not build_id or candidate.get("engine_source", {}).get("profile", {}).get("backend") == "sglang-node-module",
                "remote_operator_artifact_unavailable")
        assets, _, original = approved_environment(db, tid, task["plan"], raw["observed_at"])
        change = row if row["action"] == "rollback" else db.execute("""
            SELECT * FROM operations WHERE task_id=? AND rowid<(SELECT rowid FROM operations WHERE id=?)
            AND action IN ('launch','rollback','stop') AND json_extract(data,'$.dispatch_state') IS NOT 'not_started'
            ORDER BY rowid DESC LIMIT 1
            """, (tid, job)).fetchone()
        require(change and change["action"] in {"launch", "rollback"} and change["status"] == "completed"
                and json.loads(change["data"])["candidate_id"] == candidate["id"] and data["result"] in task["state"]["experiments"]
                and read_result(infra.store, tid, change, 16 << 20).get("identity" if change["action"] == "launch" else "restored_launch_identity") == identity
                and identity["launch_operation"] == node_operation_id(change["id"], "launch")
                and original["identity"]["machine_fingerprint"] == identity["machine_identity"]
                and identity["image"] == candidate["image_digest"] == assets["image"]["digest"]
                and identity["model_manifest"] == candidate["model_manifest_digest"] == assets["model"]["manifest_digest"],
                "remote_profile_launch_unverified")
        scope = {k: profile[k] for k in ("job_id", "task_id", "candidate_digest", "container_id", "started_at")}
        scope.update({k: identity[k] for k in ("machine_identity", "boot_id", "launch_operation")},
                     grant_id=task["plan"]["authorization_id"], **assets["service_profile_executor"])
        require(profile.get("remote_scope") == scope and isinstance(profile.get("traces"), list), "remote_profile_scope_changed")
        expected.update(remote_scope=scope, workspace_cleaned=True, files=[{k: entry[k] for k in ("file", "bytes", "sha256")} for entry in profile["traces"]])
    require(stopped == expected, "profile_cleanup_unverified")
    workload = task["plan"]["workload"]
    length, tokens = workload["input_lengths"][0], workload["max_new_tokens"]
    if remote:
        model, image = assets["model"], assets["image"]
    else:
        _, model, image = deployment_assets(infra.assets.read(), task["plan"]["machine_id"], task["plan"]["model_asset"], task["plan"]["image_asset"])
    require(model and model["manifest_digest"] == candidate["model_manifest_digest"], "profile_model_changed")
    payload = benchmark.payload({"sampling_params": {"max_new_tokens": tokens, "temperature": 0, "ignore_eos": True}},
                                length, workload, "service-profile", benchmark.model_vocabulary(model))
    sample = profile["sample"]
    replay = GenerationStream(native=True)
    ids = set()
    for event in sample["events"]:
        replay.accept(event)
        ids.add((event.get("meta_info") or {}).get("id"))
    text, usage = replay.output, replay.usage
    require(profile["scope"] == "service_window" and profile["input_payload_sha256"] == digest(payload)
            and profile["input_length"] == sample["input_tokens"] == usage.get("prompt_tokens") == length
            and profile["output_tokens"] == sample["output_tokens"] == usage.get("completion_tokens") == tokens
            and text and text == sample["output"] and data["started_epoch"] <= sample["started_at"] <= sample["finished_at"] <= raw["observed_at"]
            and re.fullmatch(r"[a-f0-9]{12}4[a-f0-9]{3}[89ab][a-f0-9]{15}", sample["client_request_id"])
            and len(ids) == 1 and all(isinstance(i, str) and 0 < len(i) <= 200 for i in ids), "profile_request_unverified")
    other = [*raw.get("quality", []), *(r for case in raw.get("cases", []) for group in ("warmup", "rows") for r in case.get(group, []))]
    require(all(r.get("client_request_id") != sample["client_request_id"] and all(
                e.get("id") not in ids and (e.get("meta_info") or {}).get("id") not in ids for e in r.get("events", []))
                for r in other), "profile_request_reused")
    source = candidate.get("engine_source") or {}
    directory = infra.store.path(tid, f"candidates/{candidate['id']}/container-state/profile-{job}")
    ranking_only = profile.get("analysis_scope") == stream_trace.PROTOCOL
    require("analysis_scope" not in profile or ranking_only, "profile_changed")
    traces = collect_traces(directory, profiled_modules(candidate), remote=remote, primary_inputs=not ranking_only, allow_ranking=ranking_only, include_activity=True)
    require(ranking_only == any(t.get("analysis_scope") == stream_trace.PROTOCOL for t in traces), "profile_changed")
    swiglu_called = any([trace.pop("swiglu_device_call", False) for trace in traces])
    rms = [trace.pop("rmsnorm_review", ([], {})) for trace in traces]
    shapes = [trace.pop("service_input_shapes", None) for trace in traces]
    require(len(traces) == len(profile["traces"]) and all(
        (trace if "activity" in saved else {k: v for k, v in trace.items() if k != "activity"}) == saved
        for trace, saved in zip(traces, profile["traces"], strict=True)), "profile_changed")
    for trace, linked in zip(traces, shapes, strict=True):
        if linked is not None:
            trace["summary"]["operator_shapes"] = linked
    incomplete_rms = set()
    for trace, (calls, incomplete) in zip(traces, rms, strict=True):
        if calls:
            trace["unweighted_bf16_rmsnorm"] = calls
        top = next((row["name"] for row in trace["summary"]["top"] if row["category"] == "kernel"), None)
        if top in incomplete:
            trace["rmsnorm_hotspot_inconclusive"] = True
            incomplete_rms.add(incomplete[top])
    if remote:
        require(all(entry["file"] in (f"rank-{i:02}.json", f"rank-{i:02}.json.gz") for i, entry in enumerate(traces))
                and sum(entry["bytes"] for entry in traces) <= MAX_TRACE_BYTES
                and public_trace_labels(traces),
                "remote_profile_unsupported_trace")
    answer = {"task_id": tid, "job_id": job, "candidate_id": candidate["id"], "status": "verified_service_profile",
              "request_id": sample["client_request_id"], "engine_request_id": ids.pop(), "scope": "service_window", "traces": traces,
              "service_gain": "requires_paired_inference_runs"}
    expected = len(task["plan"]["gpu_ids"])
    answer.update(compute_coverage=kernel_coverage(traces, expected), recorded_operator_gate=raw["gates"].get("operator_profile"),
                  operator_gate_qualified=profile_gate({**profile, "traces": traces}, candidate, expected))
    recorded_diagnostic = (profile.get("compute_coverage") or {}).get("profiler_diagnostic")
    if recorded_diagnostic and expected == 1 and answer["compute_coverage"]["status"] == "compute_kernels_missing":
        diagnostic = profiler_connection_errors(infra.store.path(tid, f"jobs/{job}/engine.log"), job, identity["runtime"])
        if diagnostic and diagnostic == recorded_diagnostic:
            answer["compute_coverage"]["profiler_diagnostic"] = diagnostic
    if "requested_capture" in profile:
        answer["requested_capture"] = profile["requested_capture"]
    if remote and source:
        from .remote_operator import verify_mount

        verify_mount(infra, task, candidate, identity, assets)
    if build_id:
        require_profile_gate(answer)
    if ranking_only or answer["compute_coverage"]["status"] != "compute_kernels_observed":
        require(not build_id, "operator_function_execution_unverified")
        if ranking_only:
            answer["analysis_scope"] = stream_trace.PROTOCOL
        for trace in traces:
            trace["summary"].pop("operator_shapes", None)
            trace.pop("unweighted_bf16_rmsnorm", None)
            trace["observed_run_modules"] = []
        return answer
    platform = image.get("platform") or (image.get("stack_recipe") or {}).get("platform")
    if platform in {"cuda", "musa"}:
        templates = [MUSA_BF16_RMS if platform == "musa" else "rmsnorm_bf16_cuda"]
        if swiglu_image(image) and image["digest"] == identity["image"]:
            templates.append(SWIGLU)
        suggestions = []
        for template in templates:
            shapes = {tuple(hit["input_shapes"][i]) for hit, dtype, i in operator_inputs(traces, template)
                      if dtype == "torch.bfloat16" and operator_shape(template, hit["input_shapes"][i])}
            suggestions.extend({"template": template, "benchmark_shape": list(shape)} for shape in sorted(shapes))
        if suggestions:
            answer["suggested_operator_recipes"] = suggestions
        elif incomplete_rms:
            answer["operator_recipe_requirement"] = ("musa_weighted_rmsnorm" if platform == "musa" and "musa_weighted_rmsnorm" in incomplete_rms
                                                    else "unweighted_bf16_rmsnorm_arguments")

    if not build_id:
        return answer
    operator = validated_operator(db, build_id, task, identity["image"])
    wheel = json.loads(infra.store.path(tid, f"candidates/{candidate['id']}/engine-artifact.json").read_bytes())
    if not remote:
        loaded = identity.get("engine_loaded") or {}
        require(identity["checks"].get("engine_artifact") is True and loaded.get("candidate_digest") == candidate["digest"]
                and loaded.get("wheel_sha256") == wheel["wheel_sha256"] and loaded.get("source_digest") == source["source_digest"],
                "service_build_unverified")
    observed = {name for trace in traces for name in trace["observed_run_modules"]}
    matched = [name for name in source["changed_files"] if name in observed and
               source["files"][name] == wheel["runtime_files"].get(name) == operator["source_sha256"]]
    require(len(matched) == 1, "operator_function_execution_unverified")
    answer["operator"] = {**operator, "module": matched[0], "service_execution": "observed_in_profile"}
    if operator["template"] in BF16_RMS:
        calls = [hit for trace in traces for hit in trace.get("unweighted_bf16_rmsnorm", [])
                 if hit["input_shapes"][0] == operator["benchmark_shape"] and matched[0] in hit["run_modules"]]
        require(calls, "operator_device_call_unverified")
        answer["operator"]["device_kernel"] = calls[0]["kernel"]
    if operator["template"] == SWIGLU:
        require(swiglu_image(image) and source["profile"].get("version") == operator["sglang_version"], "operator_environment_mismatch")
        require(matched == [SWIGLU_MODULE] and swiglu_called, "operator_device_call_unverified")
        answer["operator"]["device_kernel"] = "_pilot_swiglu"
    return answer
