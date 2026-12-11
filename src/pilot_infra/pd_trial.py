"""Store bounded PD rehearsal findings on their matching plan, separate from deployment acceptance."""

import json
import re
from typing import Annotated, Literal

from pydantic import Field, ValidationError

from .contracts import Contract
from .pd_parallel_trace import correlate_parallel_observation
from .pd_participants import reviewed_device_partitions
from .pd_trace_sglang import correlate_observation, parse_events, unique_probe_room
from .store import digest

Identity = Annotated[str, Field(pattern=r"^[a-f0-9]{32}$")]
Asset = Annotated[str, Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")]
LogLine = Annotated[str, Field(max_length=8192)]

NEXT_CHECK = {
    "request_not_observed": "inspect_engine_exit_and_router_readiness",
    "runtime_dependency_missing": "verify_model_class_in_frozen_image",
    "runtime_threads_exhausted": "check_pid_and_cpu_budget_then_limit_loader_threads",
    "cpu_affinity_ineligible": "check_each_rank_cpu_group_against_container_cpuset",
    "request_rank_mapping_required": "inspect_and_bind_runtime_dp_groups",
    "route_binding_missing": "match_probe_marker_and_bootstrap_room_on_both_nodes",
    "prefill_transfer_incomplete": "check_final_kv_return_on_each_prefill_device",
    "parallel_transfer_incomplete": "check_transfers_and_commits_for_dispatched_groups",
    "extra_state_transfer_incomplete": "check_extra_state_start_and_return_per_device",
    "auxiliary_transfer_incomplete": "check_auxiliary_start_and_return_per_device",
    "decode_commit_missing": "check_decode_metadata_and_commit_for_probe_room",
    "generation_unverified": "verify_router_http_status_model_and_output",
    "request_identity_inconsistent": "verify_request_identity_within_each_role",
    "model_manifest_mismatch": "verify_matching_model_manifests_on_both_nodes",
    "engine_native_crash": "inspect_native_engine_stack_and_exit",
    "native_crash_with_pending_extra_state": "compare_state_transfer_layout_and_transport_in_isolation",
}


def followup(summary):
    checks = [NEXT_CHECK[stage] for stage in (summary["stage"], summary.get("trace_stage")) if stage in NEXT_CHECK]
    if (summary.get("request_transfer_failures") and summary.get("prefill_timeout_log")
            and summary["stage"] != "model_manifest_mismatch"):
        checks.append("measure_transfer_bytes_and_time_per_batch")
    if (summary.get("owner_request") or {}).get("probe_phase_interrupted") and summary.get("http_status") is None:
        checks.append("review_request_channel_before_resubmitting")
    if not summary["cleanup_confirmed"]:
        checks.append("reconcile_containers_directories_and_baseline_on_both_nodes")
    return {**summary, "next_checks": checks}


class TrialNode(Contract):
    server_id: Asset
    gpu_ids: list[Annotated[int, Field(strict=True, ge=0, le=127)]] = Field(min_length=1, max_length=8)
    model_asset: Asset
    image_asset: Asset
    runtime_manifest_sha256: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")] | None = None
    model_manifest_sha256: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")] | None = None
    trace_lines: list[LogLine] = Field(max_length=512)
    container_absent: bool | None = Field(default=None, strict=True)
    directory_absent: bool | None = Field(default=None, strict=True)
    baseline_rechecked: bool | None = Field(default=None, strict=True)


class Probe(Contract):
    probe_id: Identity
    status: int | None = Field(default=None, strict=True, ge=100, le=599)
    model: str | None = Field(default=None, max_length=100)
    output: str = Field(default="", max_length=2000)


class Trial(Contract):
    task_id: Identity
    run_id: Identity
    review_digest: Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")] | None = None
    transport: Literal["ssh_tcp", "rdma"]
    served_model_name: str = Field(pattern=r"^[A-Za-z0-9_.-]{1,80}$")
    nodes: dict[Literal["prefill", "decode"], TrialNode] = Field(min_length=2, max_length=2)
    probe: Probe | None = None


def transfer_returns(events, start, end, ranks, *, check_device=False, rank_filter=None):
    """Require paired calls and return codes on every expected rank of this probe."""
    rows = [row for row in events if row["event"] in (start, end) and
            (rank_filter is None or row.get("rank") == rank_filter)]
    if not rows:
        return "unobserved"
    pending, completed = [0] * ranks, set()
    for row in rows:
        rank = row.get("rank")
        if type(rank) is not int or not 0 <= rank < ranks:
            return "incomplete"
        if check_device and "logical_gpu" in row and (type(row["logical_gpu"]) is not int or row["logical_gpu"] != rank):
            return "incomplete"
        if row["event"] == start:
            pending[rank] += 1
        else:
            code = row.get("return_code")
            if type(code) is int and code != 0:
                return "failed"
            if type(code) is not int or not pending[rank]:
                return "incomplete"
            pending[rank] -= 1
            completed.add(rank)
    expected = ranks if rank_filter is None else 1
    return "observed_success" if not any(pending) and len(completed) == expected else "incomplete"


def transfer_failure_details(events, bound, lines):
    """Keep request-bound failed returns separate from Mooncake's untagged process log."""
    pending, failures = {}, {}
    for row in events:
        kind, _, phase = row["event"].partition("_")
        rank = row.get("rank")
        if (kind not in ("extra", "aux") or type(rank) is not int or rank not in bound
                or type(row.get("logical_gpu")) is not int or row["logical_gpu"] != rank):
            continue
        key = kind, rank
        if phase == "started":
            pending[key] = pending.get(key, 0) + 1
        elif phase == "result" and pending.get(key, 0):
            pending[key] -= 1
            code = row.get("return_code")
            if type(code) is int and code != 0 and abs(code) <= 2**31:
                failures.setdefault(kind, {}).setdefault(rank, code)
    details = {}
    for kind in ("extra", "aux"):
        unseen = sorted(rank for (name, rank), count in pending.items() if name == kind and count > 0)
        if unseen:
            details.setdefault("request_transfer_pending", {})[kind] = unseen
    if not failures:
        return details
    details["request_transfer_failures"] = {
        kind: [{"rank": rank, "return_code": code} for rank, code in sorted(values.items())]
        for kind, values in failures.items()
    }
    waits, progress = [], set()
    for line in lines:
        timeout = re.fullmatch(r"[IWE]\d{4} \d\d:\d\d:\d\d\.\d{3,9}\s+\d+ transfer_engine_py\.cpp:\d+\] "
                               r"Sync batch data transfer timeout after ([0-9]{1,15})ns", line.strip())
        if timeout:
            waits.append(int(timeout[1]))
        batch = re.fullmatch(r"\[\d{4}-\d\d-\d\d \d\d:\d\d:\d\d TP(\d{1,3})\] PD transfer batches: "
                             r"limit=(\d{1,2}) blocks=(\d{1,6}) completed=(\d{1,6})", line.strip())
        if batch:
            rank, limit, blocks, completed = map(int, batch.groups())
            if rank in bound and 1 <= limit <= 32 and completed < blocks and completed % limit == 0:
                progress.add((rank, limit, blocks, completed))
    if waits:
        details["prefill_timeout_log"] = {
            "scope": "process_log_without_request_id", "records": len(waits),
            "min_wait_ns": min(waits), "max_wait_ns": max(waits),
            "incomplete_batches": [{"rank": r, "batch_blocks": cap, "total_blocks": n, "completed_blocks": done}
                                   for r, cap, n, done in sorted(progress)[:64]],
        }
    return details


def observe_native_failure(trial, result, *, parallel):
    """Describe process-level signals and unreturned request calls without assigning a crashing rank or cause."""
    signals = {}
    for role, node in trial.nodes.items():
        indices = [i for i, line in enumerate(node.trace_lines) if re.fullmatch(
            r"(?:\[[^\]\r\n]{1,80}\]\s*)*Fatal Python error:\s*Segmentation fault", line.strip())]
        if indices:
            signals[role] = indices
    if not signals:
        return
    facts = {"signal": "SIGSEGV", "records_by_role": {role: len(indices) for role, indices in signals.items()}}
    result["native_failure"] = facts
    if result["stage"] == "request_kv_observed":
        return
    stage = "engine_native_crash"
    if "prefill" in signals and trial.probe and result.get("route_correlated"):
        events = {role: parse_events(node.trace_lines) for role, node in trial.nodes.items()}
        room = unique_probe_room(events, trial.probe.probe_id)
        participants = (result.get("participants") or {}).get("prefill") or {}
        if parallel:
            allowed = participants.get("logical_gpus", [])
        else:
            ranks = range(len(trial.nodes["prefill"].gpu_ids))
            allowed = {e["rank"] for e in events["prefill"] if e["event"] == "prefill_binding"
                       and type(e.get("room")) is int and e["room"] == room and type(e.get("rank")) is int
                       and e["rank"] in ranks and isinstance(e.get("rid"), str) and e["rid"].strip() and e.get("fake") is False}
        pending = {}
        for i, line in enumerate(trial.nodes["prefill"].trace_lines):
            for event in parse_events([line]):
                device = event.get("logical_gpu", None if parallel else event.get("rank"))
                if (room is None or type(event.get("room")) is not int or event["room"] != room
                        or type(device) is not int or device not in allowed):
                    continue
                if parallel:
                    if type(event.get("attention_dp_rank")) is not int or event["attention_dp_rank"] != participants["attention_dp_rank"]:
                        continue
                elif type(event.get("rank")) is not int or event["rank"] != device:
                    continue
                if event["event"] == "extra_started":
                    pending.setdefault(device, []).append(i)
                elif event["event"] == "extra_result" and pending.get(device):
                    pending[device].pop(0)
        unreturned = sorted(gpu for gpu, starts in pending.items() if starts and starts[0] < signals["prefill"][-1])
        if unreturned:
            facts["pending_extra_logical_gpus"] = unreturned
            stage = "native_crash_with_pending_extra_state"
    result.update(trace_stage=result["stage"], stage=stage)


def registered_model_evidence(service, plan):
    """Read local, content-bound asset records for the two nodes in this plan."""
    from .pd_recommend import _model_evidence

    assets = {(a["server_id"], a["asset_id"]): a for a in service.assets.rows("fleet_assets") if a.get("kind") == "model"}
    evidence = {}
    for node in plan["nodes"]:
        asset = assets.get((node["server_id"], node["model_asset"]))
        if not asset:
            continue
        try:
            server = service.registry.get(node["server_id"])
        except ValueError:
            continue
        item = _model_evidence(service.assets, server, asset)
        if not item:
            continue
        manifest = item["manifest"]
        files = manifest.get("files")
        if (not isinstance(files, list) or not files or not all(
                isinstance(row, dict) and isinstance(row.get("path"), str)
                and type(row.get("bytes")) is int and row["bytes"] >= 0
                and re.fullmatch(r"[a-f0-9]{64}", str(row.get("sha256"))) for row in files)
                or manifest.get("digest") != digest(files)):
            continue
        paths = {row["path"] for row in files}
        if "config.json" not in paths or not any(path.endswith(".safetensors") for path in paths):
            continue
        config = manifest["config"]
        text_config = config.get("text_config")
        layers = (text_config if isinstance(text_config, dict) else config).get("layer_types")
        hybrid = (isinstance(layers, list) and "full_attention" in layers
                  and any(kind in layers for kind in ("linear_attention", "mamba", "mamba2", "ssm")))
        evidence[node["role"]] = {"basis": item["basis"], "digest": manifest["digest"], "hybrid": hybrid}
    return evidence


def diagnose(task, trial, *, models=None, legacy=False):
    """Validate identity first; an uploaded log is never authority to start, stop or unlock."""
    if task.get("plan_digest") != digest(task["plan"]) or trial.task_id != task["id"]:
        raise ValueError("试跑记录与任务摘要不符")
    plan = task["plan"]
    review = task.get("review") or {}
    scope = review.get("scope") or {}
    if trial.review_digest is not None and (trial.review_digest != review.get("digest")
            or trial.review_digest != digest(review.get("scope"))
            or (not legacy and scope.get("plan_digest") != task["plan_digest"])):
        raise ValueError("试跑引用的审阅与当前方案不符")
    if plan["mode"] != "sglang_pd" or trial.transport != plan.get("pd_transport", "rdma"):
        raise ValueError("试跑传输方式与 PD 方案不符")
    for expected in plan["nodes"]:
        node = trial.nodes[expected["role"]]
        if any(getattr(node, key) != expected[key] for key in ("server_id", "gpu_ids", "model_asset", "image_asset")):
            raise ValueError("试跑节点、设备或固定资产与方案不符")
    cleanup = {role: {key: getattr(node, key) for key in ("container_absent", "directory_absent", "baseline_rechecked")}
               for role, node in trial.nodes.items()}
    probe = trial.probe
    generated = None if probe is None or (not legacy and probe.status is None) else (probe.status == 200 and probe.model == trial.served_model_name
                and trial.served_model_name == plan["served_model_name"] and probe.output.strip().rstrip(".!").upper() == "OK")
    summary = {"run_id": trial.run_id, "plan_digest": task["plan_digest"],
               "provenance": "owner_supplied_engine_observation", "served_model_name": trial.served_model_name,
               "runtime_manifests": {role: node.runtime_manifest_sha256 for role, node in trial.nodes.items()
                                     if node.runtime_manifest_sha256 is not None},
               "matches_planned_alias": trial.served_model_name == plan["served_model_name"],
               "cleanup": cleanup, "cleanup_confirmed": all(v is True for row in cleanup.values() for v in row.values()),
               "http_status": trial.probe.status if trial.probe else None,
               "generation_observed": generated,
               "probe_id": trial.probe.probe_id if trial.probe else None,
               "formal_acceptance": False, "stage": "request_not_observed"}
    weights = {role: node.model_manifest_sha256 for role, node in trial.nodes.items() if node.model_manifest_sha256}
    if weights:
        summary["model_manifests"] = weights
    if legacy:
        return diagnose_trace(task, trial, summary, requires_state=False)

    frozen = {}
    reviewed_state = None
    if trial.review_digest:
        from .distributed_service import DistributedService

        rows = {row["server_id"]: row for row in scope.get("nodes", [])}
        for role, node in trial.nodes.items():
            fingerprint = rows.get(node.server_id, {}).get("model_digest")
            if isinstance(fingerprint, str) and re.fullmatch(r"[a-f0-9]{64}", fingerprint):
                frozen[role] = fingerprint
        reviewed_state = DistributedService.reviewed_pd_state_requirements(task)
    # A receipt tied to an older review describes the frozen model, even if the asset was later replaced.
    models = {role: row for role, row in (models or {}).items() if role not in frozen or row["digest"] == frozen[role]}
    if models:
        summary["registered_model_evidence"] = models
    if frozen:
        summary.update(review_digest=trial.review_digest, reviewed_model_manifests=frozen)
    bound = {role: row["digest"] for role, row in models.items()} | frozen
    hybrid_pair = len(bound) == 2 and len(set(bound.values())) == 1 and any(row["hybrid"] for row in models.values())
    requires_state = hybrid_pair or bool(reviewed_state and any(reviewed_state.values()))
    if requires_state:
        summary["state_transfer_required"] = True
    result = diagnose_trace(task, trial, summary, requires_state=requires_state, keep_partial=True)
    observe_native_failure(trial, result, parallel=(plan.get("pd_parallel") or {}).get("dp_size", 1) != 1)
    fingerprints = set(weights.values()) | set(bound.values())
    if len(fingerprints) > 1:
        result.update(trace_stage=result["stage"], stage="model_manifest_mismatch")
    elif len(weights.keys() | bound.keys()) == 2:
        result["model_manifest_sha256"] = next(iter(fingerprints))
    return result


def diagnose_trace(task, trial, summary, *, requires_state, keep_partial=False):
    plan = task["plan"]
    if not trial.probe:
        missing = {}
        thread_failures = []
        affinity_failures = []
        for role, node in trial.nodes.items():
            names = {m.group(1) for line in node.trace_lines for m in
                     re.finditer(r"ModuleNotFoundError: No module named ['\"]([A-Za-z_][A-Za-z0-9_.]{0,79})['\"]", line)}
            if names:
                missing[role] = sorted(names)[:8]
            if any("RuntimeError: can't start new thread" in line for line in node.trace_lines):
                thread_failures.append(role)
            if any(re.search(r"ValueError: CPU number [0-9]+ is not eligible\b", line) for line in node.trace_lines):
                affinity_failures.append(role)
        if missing:
            summary.update(stage="runtime_dependency_missing", missing_modules=missing)
        elif affinity_failures:
            summary.update(stage="cpu_affinity_ineligible", affected_roles=sorted(affinity_failures))
        elif thread_failures:
            summary.update(stage="runtime_threads_exhausted", affected_roles=sorted(thread_failures))
        return summary
    if len(trial.nodes["prefill"].gpu_ids) != len(trial.nodes["decode"].gpu_ids):
        return {**summary, "stage": "parallel_transfer_incomplete"}
    if (plan.get("pd_parallel") or {}).get("dp_size", 1) != 1:
        return diagnose_parallel(task, trial, summary)
    ranks = len(trial.nodes["prefill"].gpu_ids)
    lines = {role: node.trace_lines for role, node in trial.nodes.items()}
    probe = trial.probe.model_dump()
    correlated = correlate_observation(probe, lines["prefill"], lines["decode"], ranks)
    events = {role: parse_events(rows) for role, rows in lines.items()}
    room = unique_probe_room(events, probe["probe_id"])
    send = [e for e in events["prefill"] if room is not None and type(e.get("room")) is int and e["room"] == room]
    extra = transfer_returns(send, "extra_started", "extra_result", ranks, check_device=requires_state)
    aux = transfer_returns(send, "aux_started", "aux_result", ranks, check_device=requires_state)
    summary.update(route_correlated=room is not None, prefill_ranks=correlated["prefill_ranks"],
                   decode_ranks=correlated["decode_ranks"], extra_state_returns=extra, aux_returns=aux)
    bound = {r["rank"] for r in correlated["prefill_ranks"]}
    if keep_partial and ({extra, aux} & {"incomplete", "failed"}):
        summary.update(transfer_failure_details(send, bound, lines["prefill"]))
    if keep_partial and room is not None and ranks > 1:
        stages = {"extra": (extra, "extra_started", "extra_result"), "aux": (aux, "aux_started", "aux_result")}
        partial = {key: [rank for rank in sorted(bound)
                         if transfer_returns(send, start, end, ranks, check_device=True, rank_filter=rank) == "observed_success"]
                   for key, (status, start, end) in stages.items() if status in ("failed", "incomplete")}
        if any(partial.values()):
            summary["partial_state_returned_ranks"] = {key: ids for key, ids in partial.items() if ids}
    if room is None:
        summary["stage"] = "route_binding_missing"
    elif len(correlated["prefill_ranks"]) != ranks:
        summary["stage"] = "prefill_transfer_incomplete"
    elif extra in {"failed", "incomplete"} or (requires_state and extra != "observed_success"):
        summary["stage"] = "extra_state_transfer_incomplete"
    elif aux in {"failed", "incomplete"} or (requires_state and aux != "observed_success"):
        summary["stage"] = "auxiliary_transfer_incomplete"
    elif len(correlated["decode_ranks"]) != ranks:
        summary["stage"] = "decode_commit_missing"
    elif not summary["generation_observed"]:
        summary["stage"] = "generation_unverified"
    elif not correlated["kv_correlated"]:
        summary["stage"] = "request_identity_inconsistent"
    else:
        summary["stage"] = "request_kv_observed"
    return summary


def diagnose_parallel(task, trial, summary):
    # Use partitions from the referenced review, never infer them from a request's own logs.
    from .distributed_service import DistributedService

    partitions = reviewed_device_partitions(task) if trial.review_digest else None
    if not partitions:
        return {**summary, "stage": "request_rank_mapping_required"}
    groups = {role: [{"attention_dp_rank": rank, "logical_gpus": sorted(gpus)}
                     for rank, gpus in rows.items()] for role, rows in partitions.items()}
    probe = trial.probe
    inventory = DistributedService.reviewed_pd_state_requirements(task)
    needs_extra = summary.get("state_transfer_required") is True or inventory is None or any(inventory.values())
    result = correlate_parallel_observation(
        probe.model_dump(), trial.nodes["prefill"].trace_lines, trial.nodes["decode"].trace_lines,
        prefill_groups=groups["prefill"], decode_groups=groups["decode"], required_extra_state=needs_extra)
    summary.update(review_digest=trial.review_digest, **{key: result[key] for key in (
        "route_correlated", "participants", "extra_state_returns", "aux_returns")})
    if not result["route_correlated"]:
        stage = "route_binding_missing"
    elif not result["participants"] or not result.get("kv_bytes_by_gpu"):
        stage = "parallel_transfer_incomplete"
    elif (result["extra_state_returns"] in {"failed", "incomplete"}
          or (needs_extra and result["extra_state_returns"] != "observed_success")):
        stage = "extra_state_transfer_incomplete"
    elif result["aux_returns"] != "observed_success":
        stage = "auxiliary_transfer_incomplete"
    elif not result["kv_correlated"] or not summary["generation_observed"]:
        stage = "generation_unverified"
    else:
        stage = "request_kv_observed"
    summary["kv_bytes_by_gpu"] = result.get("kv_bytes_by_gpu", {})
    summary["stage"] = stage
    return summary


def owner_request_evidence(history, task, trial, summary):
    """Match a supplied probe to the immutable dispatch in a product-driven two-node run."""
    from .pd_rehearsal import probe_result_sha256

    if history.get("execution_mode") != "disaggregated_pair" or not trial.probe:
        return None
    stages = history.get("stages") or []
    submitted = [e for e in stages if e.get("stage") == "send_probe"]
    terminal = [e for e in stages if e.get("stage") in ("generation_failed", "generation_observed")]
    if (history.get("run_id") != trial.run_id or history.get("task_id") != task["id"]
            or history.get("plan_digest") != task["plan_digest"] or len(submitted) != 1
            or submitted[0].get("probe_id") != trial.probe.probe_id or len(terminal) > 1):
        raise ValueError("试跑回执的请求与本次受管运行的提交记录不符")
    result = terminal[0] if terminal else {}
    if result and (stages.index(result) <= stages.index(submitted[0]) or result.get("probe_id") != trial.probe.probe_id
                   or result.get("http_status") is not None and trial.probe.status is not None
                   and result["http_status"] != trial.probe.status
                   or summary["generation_observed"] is not None
                   and summary["generation_observed"] != (result["stage"] == "generation_observed")):
        raise ValueError("试跑回执与本次受管运行的请求结果不符")
    following = stages[stages.index(submitted[0]) + 1:]
    proof = {}
    if result.get("http_error") is not None:
        from .pd_container import checked_http_error

        proof["http_error"] = checked_http_error(result["http_error"])
    if "response_sha256" in result and trial.probe.status is not None:
        checksum = probe_result_sha256(trial.probe.model_dump())
        if result["response_sha256"] != checksum:
            raise ValueError("试跑回执的响应摘要与受管运行不符")
        proof["response_sha256"] = checksum
    dispatched = any(e.get("stage") == "probe_dispatched" and e.get("probe_id") == trial.probe.probe_id for e in following)
    basis = ("owner_response" if result else "owner_channel_write" if dispatched else
             "matched_engine_routes" if summary.get("route_correlated") else "dispatch_attempt_only")
    return {**proof, "dispatch_basis": basis, "terminal_stage": result.get("stage"), "http_status": result.get("http_status"),
            "probe_phase_interrupted": not terminal and any(e.get("stage") == "interrupted" and e.get("failed_stage") == "send_probe"
                                                            for e in following)}


def record(service, payload):
    try:
        trial = Trial.model_validate(payload)
    except ValidationError as error:
        # A raw line or an unrecognized JSON key may itself contain credentials.
        fields = set(Trial.model_fields) | set(TrialNode.model_fields) | set(Probe.model_fields) | {"prefill", "decode"}
        first = error.errors(include_input=False, include_context=False, include_url=False)[0]
        path = ".".join(str(part) for part in first["loc"] if type(part) is int or part in fields)
        raise ValueError("试跑回执字段无效" + (" · " + path if path else "")) from None
    input_digest = digest(trial.model_dump(mode="json", exclude_none=True))
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        run = db.execute("SELECT task_id,json_extract(receipt,'$.execution_mode'),receipt FROM pd_rehearsal_runs WHERE id=?",
                         (trial.run_id,)).fetchone()
        if run and run[1] == "single_node_baseline":
            raise ValueError("单节点基线运行不能登记为双机 PD 试跑")
        if run and run[1] == "state_batch_diagnostic":
            raise ValueError("仅传输诊断的运行不能登记为模型 PD 试跑")
        if run and run[0] != trial.task_id:
            raise ValueError("试跑编号与已登记的任务不符")
        previous = db.execute(
            "SELECT t.task_id,t.summary,i.input_digest FROM pd_trials t LEFT JOIN pd_trial_inputs i ON t.id=i.id "
            "WHERE t.id=?", (trial.run_id,)).fetchone()
        if previous:
            if previous[0] != trial.task_id or previous[2] not in (None, input_digest):
                raise ValueError("同一运行编号已有不同的诊断记录")
            if previous[2] is not None:
                return json.loads(previous[1])
        row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (trial.task_id,)).fetchone()
        if not row:
            raise ValueError("试跑引用的任务不存在")
        task = json.loads(row[0])
        models = registered_model_evidence(service, task["plan"]) if previous is None else None
        summary = diagnose(task, trial, models=models, legacy=previous is not None)
        if run and previous is None and (owner := owner_request_evidence(json.loads(run[2]), task, trial, summary)):
            summary["owner_request"] = owner
        if previous:
            historical = json.loads(previous[1])
            comparable = {**{"runtime_manifests": {}}, **historical}
            if "generation_observed" not in comparable:
                comparable["generation_observed"] = summary["generation_observed"]
            if comparable != summary:
                raise ValueError("同一运行编号已有不同的诊断记录")
            summary = historical
        else:
            raw = json.dumps(summary, sort_keys=True, ensure_ascii=False)
            db.execute("INSERT INTO pd_trials VALUES(?,?,?)", (trial.run_id, trial.task_id, raw))
        db.execute("INSERT INTO pd_trial_inputs VALUES(?,?)", (trial.run_id, input_digest))
    return summary
