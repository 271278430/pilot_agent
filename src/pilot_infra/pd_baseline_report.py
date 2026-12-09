"""Owner-side validation of single-node engine startup, warm A/B samples and later weight-content observations."""

import json
import math
import re
import time
import uuid
from pathlib import PurePosixPath
from typing import Annotated, Literal

from pydantic import Field

from .contracts import Contract
from .metrics import preferred_measurement
from .pd_container import ContainerRecipe
from .pd_rehearsal import sampler_sha256
from .pd_trial import Identity
from .pd_workload import SamplerBatch, Sha, inputs, measured, verified_batches
from .store import digest


class ModelSnapshot(Contract):
    stat_digest: Sha
    entries: Annotated[int, Field(strict=True, ge=1, le=32_768)]
    time: Annotated[float, Field(strict=True, gt=0, allow_inf_nan=False)]


class WeightFile(Contract):
    path: Annotated[str, Field(min_length=1, max_length=512)]
    bytes: Annotated[int, Field(strict=True, ge=0, le=2**50)]
    sha256: Sha


class ModelContent(ModelSnapshot):
    model_manifest_sha256: Sha
    files: Annotated[int, Field(strict=True, ge=1, le=32_768)]
    bytes: Annotated[int, Field(strict=True, gt=0, le=2**50)]
    finished_at: Annotated[float, Field(strict=True, gt=0, allow_inf_nan=False)]
    entries_sha256: list[WeightFile] = Field(min_length=1, max_length=32_768)
    matches_prior_registered_manifest: bool | None = None


class WeightBracket(Contract):
    run_id: Identity
    node_identity: Sha
    role: Literal["prefill", "decode"]
    before: ModelSnapshot
    after: ModelSnapshot
    full: ModelContent


def _weight_proof(history, payload):
    assets = history.get("baseline_assets") or {}
    before, after, full = payload.before, payload.after, payload.full
    files = [row.model_dump() for row in full.entries_sha256]
    names = [row["path"] for row in files]
    valid_paths = all(
        not PurePosixPath(name).is_absolute()
        and ".." not in PurePosixPath(name).parts
        and name == str(PurePosixPath(name))
        and "\\" not in name
        and name.isprintable()
        for name in names
    )
    if (
        history.get("execution_mode") != "single_node_baseline"
        or payload.run_id != history.get("run_id")
        or payload.node_identity != assets.get("node_identity")
        or payload.role != history.get("baseline_role")
        or not valid_paths
        or len(set(names)) != len(names)
        or not any(n.endswith(".safetensors") for n in names)
        or full.files != len(names)
        or full.files > full.entries
        or sum(row["bytes"] for row in files) != full.bytes
        or digest(files) != full.model_manifest_sha256
        or assets.get("model_manifest_sha256") != full.model_manifest_sha256
        or not (before.time < after.time <= full.time <= full.finished_at)
        or len({(part.stat_digest, part.entries) for part in (before, after, full)}) != 1
    ):
        raise ValueError("Model snapshot bracket or full content differs from this run")
    launched = assets.get("model_stat")
    if launched is not None and (
        launched.get("stat_digest") != before.stat_digest
        or launched.get("entries") != before.entries
        or not before.time <= launched.get("time", 0) <= after.time
    ):
        raise ValueError("Run's prelaunch physical model snapshot differs from supplied evidence")
    return {
        "basis": "owner_full_content_with_prelaunch_stat"
        if launched
        else "owner_snapshots_without_launch_binding",
        "stat_sha256": before.stat_digest,
        "manifest_sha256": full.model_manifest_sha256,
        "files": full.files,
        "bytes": full.bytes,
        "before_time": before.time,
        "after_time": after.time,
        "full_finished_at": full.finished_at,
    }


def attach_baseline_weights(service, task_id, payload):
    proof = WeightBracket.model_validate(payload, strict=True)
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        return archive_weight_bracket(db, service, task_id, proof)


def archive_weight_bracket(db, service, task_id, proof):
    from .pd_owned_run import _stored_run

    raw = proof.model_dump(mode="json", exclude_none=True)
    content = raw.pop("full")
    content_hash = digest(content)
    doc_hash = digest([raw, content_hash])
    history, bindings = _stored_run(db, task_id, proof.run_id)
    own = bindings.get(history.get("server_id"), {}).get("workspace", {}).get("owner_namespace")
    if own != digest(str(service.root)):
        raise ValueError("This run does not belong to the current Owner workspace")
    result = _weight_proof(history, proof)
    prior = db.execute("SELECT sha256 FROM pd_weight_brackets WHERE id=?", (proof.run_id,)).fetchone()
    if prior and prior[0] != doc_hash:
        raise ValueError("This run already has a different archived weight bracket")
    db.execute("INSERT OR IGNORE INTO pd_weight_contents VALUES(?,?)", (content_hash, json.dumps(content, allow_nan=False)))
    db.execute(
        "INSERT OR IGNORE INTO pd_weight_brackets VALUES(?,?,?,?,?)",
        (proof.run_id, task_id, content_hash, doc_hash, json.dumps(raw, allow_nan=False)),
    )
    return {**result, "evidence_sha256": doc_hash}


def _retained_weights(db, history):
    row = db.execute(
        "SELECT b.raw,b.content_sha256,b.sha256,c.raw FROM pd_weight_brackets b "
        "LEFT JOIN pd_weight_contents c ON b.content_sha256=c.sha256 WHERE b.id=? AND b.task_id=?",
        (history["run_id"], history["task_id"]),
    ).fetchone()
    if not row:
        return None
    raw, content = json.loads(row[0]), json.loads(row[3]) if row[3] else None
    if digest(content) != row[1] or digest([raw, row[1]]) != row[2]:
        raise ValueError("Archived weight evidence integrity check failed")
    return {
        **_weight_proof(
            history, WeightBracket.model_validate({**raw, "full": content}, strict=True)
        ),
        "evidence_sha256": row[2],
    }


def _stage(history, name):
    values = [row for row in history.get("stages", []) if row.get("stage") == name]
    return values[0] if len(values) == 1 else {}


def _duration(history, start, end):
    a, b = (_stage(history, key).get("elapsed_s") for key in (start, end))
    if all(type(v) in (int, float) and math.isfinite(v) for v in (a, b)) and 0 <= a < b:
        return round(b - a, 6)
    return None


def _single_observation(db, task_id, run_id):
    from .pd_owned_run import _stored_run

    history, bindings = _stored_run(db, task_id, run_id)
    if history.get("execution_mode") != "single_node_baseline":
        raise ValueError("A single-node run is required")
    task_row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()
    if not task_row:
        raise ValueError("Owner plan not found")
    task = json.loads(task_row[0])
    scope = history.get("workload_scope") or {}
    if (
        task.get("id") != task_id
        or digest(task.get("plan")) != history.get("plan_digest")
        or task.get("plan_digest") != scope.get("plan_digest")
    ):
        raise ValueError("Run and saved draft integrity check failed")
    server = history["server_id"]
    row = db.execute(
        "SELECT raw,measured_digest,warm_ok FROM pd_runner_batches WHERE id=? AND task_id=?",
        (run_id, task_id),
    ).fetchone()
    if not row:
        raise ValueError("Authenticated single-node workload not found")
    raw = verified_batches(row[0], row[1], history)
    warm, batch = (
        SamplerBatch.model_validate(raw[name], strict=True) for name in ("warmup", "measured")
    )
    alias = task["plan"]["served_model_name"]
    stats = measured(batch, alias)
    assets = history.get("baseline_assets") or {}
    facts = {
        "task_id": task_id,
        "run_id": run_id,
        "engine_ready_seconds": _duration(history, "start_engines", "engine_ready"),
        "first_probe_seconds": _duration(history, "send_probe", "generation_observed"),
        "metrics": stats,
        "requests": len(batch.samples),
        "concurrency": batch.concurrency,
        "measured_sha256": row[1],
        "warmup_sha256": digest(raw["warmup"]),
        "model_manifest_basis": assets.get("model_manifest_basis"),
        "model_content_observation": _retained_weights(db, history),
    }
    verified = _stage(history, "containers_verified")
    probes = [
        r
        for r in history.get("stages", [])
        if r.get("stage") == "verify_devices" and "devices" in r
    ]
    devices = probes[0].get("devices", {}).get(server, {}) if len(probes) == 1 else {}
    return {
        "facts": facts,
        "history": history,
        "scope": scope,
        "task": task,
        "assets": assets,
        "binding": bindings[server],
        "sandbox": (verified.get("sandbox_limits") or {}).get(server),
        "devices": devices,
        "affinity": (verified.get("cpu_affinity") or {}).get(server),
        "alias": alias,
        "warm": warm,
        "batch": batch,
        "warm_ok": row[2] == 1,
    }


def _hash(value):
    return isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value) is not None


def _original_recipe(run, conditions):
    history = run["history"]
    names = {"max_running_requests": "max_requests", history["baseline_role"] + "_memory_fraction": "memory_fraction"}
    settings = {names.get(key, key): value for key, value in run["scope"]["settings"].items()}
    frozen = ContainerRecipe(**conditions["recipe"], **settings, task_id=history["task_id"], run_id=history["run_id"],
                             probe_id=_stage(history, "generation_observed").get("probe_id"), deadline=history["deadline"])
    if frozen.sha256 != run["binding"]["binding"]["recipe_sha256"]:
        raise ValueError("Stored settings differ from the original container recipe")
    return frozen


def _matches_recorded_conditions(run, source):
    scope = run["scope"]
    role = run["history"]["baseline_role"]
    if not isinstance(source, dict) or not isinstance(source.get("recipe"), dict):
        return False
    own = scope.get("single_node_conditions")
    if own is not None:
        recipe = own.get("recipe") if isinstance(own, dict) else None
        if (not isinstance(recipe, dict) or own.get("node") != run["binding"]["node_identity"]
                or own.get("boot") != run["binding"]["binding"]["boot_id"] or own.get("image") != run["assets"].get("image_id")
                or own.get("sandbox_limits") != run["sandbox"] or recipe.get("plan_digest") != scope["plan_digest"]
                or recipe.get("baseline_role") != role or recipe.get("workload_requests") != run["history"].get("workload_requests")
                or recipe.get("workload_concurrency") != run["batch"].concurrency or not _hash(recipe.get("sampler_sha256"))
                or digest({role: own}) != scope.get("environment_sha256")):
            return False
    projected = {**source, "recipe": {**source["recipe"], "plan_digest": scope["plan_digest"]}}
    if digest({role: projected}) != scope.get("environment_sha256"):
        return False
    try:
        _original_recipe(run, projected)
    except (TypeError, ValueError, KeyError):
        return False
    return True


def _conditions_match(a, b):
    source = a["scope"].get("single_node_conditions") or b["scope"].get("single_node_conditions")
    return all(_matches_recorded_conditions(run, source) for run in (a, b))


def calibration_observation(db, baseline, target, boot_id, owner):
    from .distributed_contracts import DistributedPlan
    from .pd_rehearsal import archived_state_pool_log

    run = _single_observation(db, baseline["source_task_id"], baseline["run_id"])
    task, history, proof = run["task"], run["history"], run["binding"]
    binding, assets = proof["binding"], run["assets"]
    if (task.get("session_id") is not None or history.get("container_cleanup_confirmed") is not True
            or proof["workspace"]["owner_namespace"] != owner or binding["boot_id"] != boot_id
            or proof["node_identity"] != assets["node_identity"] or binding["image_id"] != target["image_digest"]
            or assets["model_manifest_sha256"] != target["model_manifest_sha256"] or assets["model_manifest_basis"] != "current"
            or assets["runtime_binding"] not in {"image_only", "registered_cache"}
            or (assets["runtime_binding"] == "registered_cache") != bool(assets.get("runtime_packages_sha256"))
            or any(history[key] != target[key] for key in ("server_id", "model_asset", "image_asset", "gpu_ids"))
            or run["batch"].concurrency != target["concurrency"] or not run["warm_ok"]
            or not _matches_recorded_conditions(run, run["scope"].get("single_node_conditions"))):
        return None
    plan = DistributedPlan.model_validate(task["plan"])
    frozen = run["scope"]["single_node_conditions"]["recipe"]
    if (frozen["context_length"] != plan.context_length or plan.context_length != target["context_length"]
            or frozen["tp_size"] != len(target["gpu_ids"])):
        return None
    log = archived_state_pool_log(db, task, plan, history, owner)
    if log:
        return {"source_task_id": task["id"], "run_id": history["run_id"], "recipe_sha256": binding["recipe_sha256"],
                "mem_fraction_static": run["scope"]["settings"][history["baseline_role"] + "_memory_fraction"],
                "max_running_requests": run["scope"]["settings"]["max_running_requests"], "state_pool_log": log}


def baseline_settings(service, task_id, run_id, duration_seconds, *, retest_sampler_sha256=None):
    """Reissue successful single-node controls as review material with a new run and lease."""
    with service.store.db() as db:
        db.execute("BEGIN")
        run = _single_observation(db, task_id, run_id)
    return _reissue_settings(service, run, duration_seconds, retest_sampler_sha256)


def _reissue_settings(service, run, duration_seconds, selected_sampler=None):
    history, task = run["history"], run["task"]
    conditions = run["scope"].get("single_node_conditions")
    generation = _stage(history, "generation_observed")
    if run["binding"].get("workspace", {}).get("owner_namespace") != digest(str(service.root)):
        raise ValueError("Baseline does not belong to this Owner workspace")
    n = history.get("workload_requests")
    if (not _matches_recorded_conditions(run, conditions) or generation.get("http_status") != 200
            or generation.get("model") != run["alias"] or str(generation.get("output", "")).strip().rstrip(".!").upper() != "OK"
            or _stage(history, "send_probe").get("probe_id") != generation.get("probe_id")
            or run["devices"].get("owned_gpu_ids") != sorted(history.get("gpu_ids", []))
            or type(run["devices"].get("processes")) is not int or run["devices"]["processes"] < 1
            or not run["warm_ok"] or _stage(history, "workload_measured").get("warmup_verified") is not True
            or inputs(run["warm"]) != inputs(run["batch"]) or run["warm"].concurrency != run["batch"].concurrency
            or measured(run["warm"], run["alias"])["successful"] != n or run["facts"]["metrics"]["successful"] != n
            or len(run["warm"].samples) != n or run["facts"]["requests"] != n):
        raise ValueError("A reproducible run requires its original recipe, successful generation and verified measured samples")
    if type(duration_seconds) is not int or not 120 <= duration_seconds <= task["plan"].get("duration_seconds", 1800):
        raise ValueError("Requested material lifetime exceeds the reviewed plan or is below 120 seconds")
    original = _original_recipe(run, conditions)
    keys = ("baseline_role", "memory_fraction", "attention_backend", "chunked_prefill_size", "disable_cuda_graph",
            "trust_remote_code", "mini_lb", "request_timeout", "startup_timeout", "loader_threads", "pid_limit",
            "workload_requests", "workload_concurrency", "gemv_autotune_max_tokens")
    settings = {k: original.frozen[k] for k in keys if k in original.frozen}
    settings.update(run_id=uuid.uuid4().hex, probe_id=uuid.uuid4().hex, deadline=int(time.time()) + duration_seconds)
    sampler = sampler_sha256()
    if selected_sampler is not None and selected_sampler != sampler:
        raise ValueError("Workload sampler differs from the requested retest material")
    if original.sampler_sha256 != sampler and selected_sampler is None:
        raise ValueError("The installed workload sampler differs from the observed run")
    settings["expected_sampler_sha256"] = sampler
    return {"source_task_id": history["task_id"], "source_run_id": history["run_id"], "source_recipe_sha256": original.sha256,
            "sampler": {"original_sha256": original.sampler_sha256, "selected_sha256": sampler,
                        "changed": sampler != original.sampler_sha256},
            "settings": settings, "requires_current_admission": True, "execution_started": False}


def _pair_reason(a, b, changes):
    assets = [run["assets"] for run in (a, b)]
    for run, asset in zip((a, b), assets, strict=True):
        if (
            not _hash(asset.get("node_identity"))
            or asset.get("node_identity") != run["binding"]["node_identity"]
            or asset.get("image_id") != run["binding"]["binding"]["image_id"]
            or not _hash(asset.get("engine_source_sha256"))
            or not _hash(asset.get("model_manifest_sha256"))
            or asset.get("runtime_binding") not in {"image_only", "run_overlay", "registered_cache"}
            or asset.get("runtime_binding") == "run_overlay"
            and not _hash(asset.get("run_overlay_sha256"))
            or asset.get("runtime_binding") == "registered_cache"
            and not _hash(asset.get("runtime_packages_sha256"))
        ):
            return "asset_evidence_missing"
    relevant = (
        "node_identity",
        "image_id",
        "model_manifest_sha256",
        "engine_source_sha256",
        "runtime_binding",
        "runtime_packages_sha256",
        "run_overlay_sha256",
    )
    if any(assets[0].get(k) != assets[1].get(k) for k in relevant) or a["alias"] != b["alias"]:
        return "asset_identity_differ"
    for run in (a, b):
        sandbox, gpus, devices = run["sandbox"], run["history"].get("gpu_ids"), run["devices"]
        if (
            not isinstance(sandbox, dict)
            or not {
                "nano_cpus",
                "effective_cpuset",
                "pids_limit",
                "memory_bytes",
                "memory_swap_bytes",
                "shm_bytes",
                "writable_bytes",
                "task_storage",
            }
            <= sandbox.keys()
            or not gpus
            or devices.get("owned_gpu_ids") != sorted(gpus)
            or type(devices.get("processes")) is not int
            or devices["processes"] < 1
        ):
            return "sandbox_or_devices_differ"
    if (
        a["sandbox"] != b["sandbox"]
        or a["affinity"] != b["affinity"]
        or a["history"]["gpu_ids"] != b["history"]["gpu_ids"]
        or a["binding"]["binding"]["boot_id"] != b["binding"]["binding"]["boot_id"]
        or a["binding"]["binding"]["container_id"] == b["binding"]["binding"]["container_id"]
    ):
        return "sandbox_or_devices_differ"
    if not _conditions_match(a, b):
        return "frozen_conditions_differ"
    ids = []
    for run in (a, b):
        history, warm, batch = run["history"], run["warm"], run["batch"]
        n = history.get("workload_requests")
        stage, probe = _stage(history, "workload_measured"), _stage(history, "generation_observed")
        if (
            not run["warm_ok"]
            or stage.get("warmup_verified") is not True
            or type(n) is not int
            or n < 1
            or len(warm.samples) != n
            or warm.concurrency != batch.concurrency
            or inputs(warm) != inputs(batch)
            or measured(warm, run["alias"])["successful"] != n
        ):
            return "warmup_incomplete"
        if (
            stage.get("requests") != n
            or len(batch.samples) != n
            or run["facts"]["metrics"]["successful"] != n
            or probe.get("http_status") != 200
            or probe.get("model") != run["alias"]
            or _stage(history, "send_probe").get("probe_id") != probe.get("probe_id")
            or str(probe.get("output", "")).strip().rstrip(".!").upper() != "OK"
            or any(
                row.ttft_ms is None or not row.output_tokens for row in warm.samples + batch.samples
            )
        ):
            return "measured_quality_or_timing_incomplete"
        ids.extend(row.request_id for row in warm.samples + batch.samples)
    if (
        len(ids) != len(set(ids))
        or inputs(a["batch"]) != inputs(b["batch"])
        or a["batch"].concurrency != b["batch"].concurrency
        or [r.output_tokens for r in a["batch"].samples]
        != [r.output_tokens for r in b["batch"].samples]
    ):
        return "request_inputs_or_outputs_differ"
    if any(run["facts"]["engine_ready_seconds"] is None for run in (a, b)):
        return "startup_timing_missing"
    if len(changes) != 1:
        return "expected_one_changed_setting"
    if any(
        run["assets"].get("model_manifest_basis") != "current"
        and not _has_verified_launch_content(run)
        for run in (a, b)
    ):
        return "weight_content_unconfirmed"
    if not all(_has_verified_launch_content(run) for run in (a, b)):
        snapshots = [asset.get("model_stat") or {} for asset in assets]
        if (not _hash(snapshots[0].get("stat_digest")) or type(snapshots[0].get("entries")) is not int
                or snapshots[0]["entries"] < 1
                or any(snapshots[0].get(k) != snapshots[1].get(k) for k in ("stat_digest", "entries"))):
            return "weight_content_unconfirmed"
    return None


def _has_verified_launch_content(run):
    return (run["facts"]["model_content_observation"] or {}).get("basis") == "owner_full_content_with_prelaunch_stat"


def _retest_advice(service, request, comparison, a, b):
    objective = request.objective
    advice = {"objective": objective}
    if comparison["reason"]:
        return {**advice, "status": "insufficient_evidence", "reason": comparison["reason"]}
    metrics = {"engine_ready_seconds": comparison["engine_ready_seconds"], **comparison["warm_metrics"]}

    better = {key: preferred_measurement(key, row) for key, row in metrics.items()}
    side = better[objective]
    if side is None:
        return {**advice, "status": "observed_tie"}
    run, other = (a, b) if side == "baseline" else (b, a)
    source = run["scope"].get("single_node_conditions") or other["scope"]["single_node_conditions"]
    original_sampler = source["recipe"]["sampler_sha256"]
    current_sampler = sampler_sha256()
    advice.update(status="retest_observed_setting", preferred=side,
                  source_task_id=run["facts"]["task_id"], source_run_id=run["facts"]["run_id"],
                  max_retest_duration_seconds=run["task"]["plan"].get("duration_seconds", 1800),
                  sampler={"original_sha256": original_sampler, "installed_sha256": current_sampler,
                           "changed": original_sampler != current_sampler},
                  worse_metrics=[key for key, winner in better.items() if winner and winner != side])
    if request.retest_duration_seconds is not None:
        # A legacy peer may lack the cleartext condition record. _conditions_match
        # has already proved its normalized conditions and original recipe digests.
        if not run["scope"].get("single_node_conditions"):
            original = {**source, "recipe": {**source["recipe"], "plan_digest": run["scope"]["plan_digest"]}}
            run = {**run, "scope": {**run["scope"], "single_node_conditions": original}}
        advice["material"] = _reissue_settings(service, run, request.retest_duration_seconds, request.retest_sampler_sha256)
    return advice


def paired_baselines(service, request):
    if request.run_id == request.baseline_run_id:
        raise ValueError("Select distinct baseline and candidate runs")
    with service.store.db() as db:
        db.execute("BEGIN")
        row = db.execute(
            "SELECT task_id FROM pd_rehearsal_runs WHERE id=?", (request.baseline_run_id,)
        ).fetchone()
        if not row:
            raise ValueError("Baseline not found in this Owner workspace")
        a, b = (
            _single_observation(db, row[0], request.baseline_run_id),
            _single_observation(db, request.task_id, request.run_id),
        )
    owners = [run["binding"].get("workspace", {}).get("owner_namespace") for run in (a, b)]
    if (
        _hash(owners[0]) is False
        or owners[0] != owners[1]
        or owners[0] != digest(str(service.root))
        or a["task"].get("session_id") != b["task"].get("session_id")
    ):
        raise ValueError("Both runs must belong to the same Owner workspace and session scope")
    settings = [run["scope"]["settings"] for run in (a, b)]
    changes = [
        {"key": k, "baseline": settings[0].get(k), "candidate": settings[1].get(k)}
        for k in sorted(settings[0].keys() | settings[1].keys())
        if settings[0].get(k) != settings[1].get(k)
    ]
    reason = _pair_reason(a, b, changes)
    comparison = {
        "status": "not_comparable" if reason else "single_factor_observation",
        "reason": reason,
        "changed_settings": changes,
    }

    def delta(x, y):
        return {"baseline": x, "candidate": y, "delta": round(y - x, 6)}

    if reason is None:
        if not all(_has_verified_launch_content(run) for run in (a, b)):
            comparison["weight_evidence"] = "registered_manifest_and_matching_launch_metadata"
        comparison["engine_ready_seconds"] = delta(
            a["facts"]["engine_ready_seconds"], b["facts"]["engine_ready_seconds"]
        )
        comparison["warm_metrics"] = {
            k: delta(a["facts"]["metrics"][k], b["facts"]["metrics"][k])
            for k in ("latency_p50_ms", "latency_p95_ms", "ttft_p95_ms", "output_tokens_per_second")
        }
    limits = [
        "one_engine_start_per_setting",
        "engine_ready_excludes_first_inference_and_jit",
        "single_node_only",
    ]
    if min(run["facts"]["requests"] for run in (a, b)) < 30:
        limits.append("small_sample_descriptive_only")
    if any(c["baseline"] is None or c["candidate"] is None for c in changes):
        limits.append("unset_is_not_a_verified_engine_default")
    report = {
        "comparison": comparison,
        "baseline": a["facts"],
        "candidate": b["facts"],
        "limitations": limits,
        **({"retest": _retest_advice(service, request, comparison, a, b)} if request.objective else {}),
        "formal_acceptance": False,
    }
    return {**report, "sha256": digest(report)}
