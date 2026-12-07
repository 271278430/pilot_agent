"""Reissue a measured PD pair's configuration as a preview under a fresh run and lease."""

import json
import re
import time
import uuid
from inspect import Parameter, signature

from .distributed_contracts import DistributedPlan
from .pd_container import ContainerRecipe
from .pd_owned_run import _stored_run
from .pd_rehearsal import freeze_container_recipe
from .store import digest


def measured_objectives(db, before, after, comparison):
    """Suggest which measured setting to retest for a particular goal on the same workload."""
    from .metrics import preferred_measurement
    from .pd_baseline_report import _duration, _stage
    from .pd_workload import SamplerBatch, inputs, measured, verified_batches

    if comparison["status"] != "single_factor_observation":
        return
    timings = {}
    metrics = {}
    for side, sample in (("baseline", before), ("candidate", after)):
        row = db.execute("SELECT r.receipt,t.summary,b.raw,b.measured_digest,b.warm_ok FROM pd_rehearsal_runs r "
                         "JOIN pd_trials t ON t.id=r.id AND t.task_id=r.task_id JOIN pd_runner_batches b "
                         "ON b.id=r.id AND b.task_id=r.task_id WHERE r.id=? AND r.task_id=?",
                         (sample.run_id, sample.task_id)).fetchone()
        if not row:
            return
        history, trial = map(json.loads, row[:2])
        probe = _stage(history, "generation_observed")
        owner = trial.get("owner_request") or {}
        if (history.get("execution_mode") != "disaggregated_pair" or not history.get("container_cleanup_confirmed")
                or history.get("workspace_cleanup") != "verified_absent" or not row[4]
                or not history.get("sampler_batches_sha256") or trial.get("stage") != "request_kv_observed"
                or trial.get("run_id") != sample.run_id or sample.plan_digest != trial.get("plan_digest")
                or trial.get("matches_planned_alias") is not True or probe.get("http_status") != 200
                or not probe.get("probe_id") or trial.get("probe_id") != probe["probe_id"]
                or not probe.get("response_sha256") or owner.get("response_sha256") != probe["response_sha256"]
                or owner.get("dispatch_basis") != "owner_response" or _stage(history, "send_probe").get("probe_id") != probe["probe_id"]):
            return
        archive = verified_batches(row[2], row[3], history)
        warmup = SamplerBatch.model_validate(archive["warmup"])
        alias = (history.get("model_role_recipes") or {}).get("prefill", {}).get("model")
        if (not alias or archive["measured"] != sample.model_dump(include={"samples", "concurrency", "elapsed_ms"})
                or sample.phase != "warm" or warmup.concurrency != sample.concurrency or inputs(warmup) != inputs(sample)
                or measured(warmup, alias)["successful"] != len(sample.samples)):
            return
        metrics[side] = measured(sample, alias)
        if metrics[side]["successful"] != len(sample.samples):
            return
        timings[side] = {
            "pair_route_ready_seconds": _duration(history, "start_engines", "model_peer_route_verified"),
            "first_probe_seconds": _duration(history, "send_probe", "generation_observed"),
        }
    deltas = {}
    for key in (*comparison["metrics"], *timings["baseline"]):
        a, b = (timings[side].get(key, metrics[side].get(key)) for side in ("baseline", "candidate"))
        if a is not None and b is not None:
            deltas[key] = {"baseline": a, "candidate": b, "delta": b-a}
    winners = {key: preferred_measurement(key, values) for key, values in deltas.items()}
    sources = {"baseline": before, "candidate": after}
    return {
        "requests_per_setting": [len(before.samples), len(after.samples)],
        "concurrency": after.concurrency, "metrics": deltas,
        "retest_by_objective": {
            key: ({"preferred": side, "source_run_id": sources[side].run_id,
                   "source_observation_id": sources[side].observation_id,
                   "worse_metrics": [k for k, winner in winners.items() if winner and winner != side]}
                  if side else {"preferred": None})
            for key, side in winners.items()
        },
    }


def paired_settings(service, task_id, run_id, duration_seconds):
    if not isinstance(run_id, str) or not re.fullmatch(r"[a-f0-9]{32}", run_id):
        raise ValueError("Expected a PD run ID")
    with service.store.db() as db:
        db.execute("BEGIN")
        history, bindings = _stored_run(db, task_id, run_id)
        task_row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()
        if not task_row:
            raise ValueError("Original PD plan is missing")
        task = json.loads(task_row[0])
        result = db.execute(
            "SELECT t.summary,i.input_digest FROM pd_trials t JOIN pd_trial_inputs i ON i.id=t.id "
            "WHERE t.id=? AND t.task_id=?",
            (run_id, task_id),
        ).fetchone()
    if (
        task.get("id") != task_id
        or history.get("execution_mode") != "disaggregated_pair"
        or not history.get("container_cleanup_confirmed")
        or digest(task.get("plan")) != task.get("plan_digest")
        or task["plan_digest"] != history.get("plan_digest")
        or any(
            b.get("workspace", {}).get("owner_namespace") != digest(str(service.root))
            for b in bindings.values()
        )
        or not result
    ):
        raise ValueError(
            "A settled model pair with an observed request in this Owner workspace is required"
        )
    trial = json.loads(result[0])
    terminal = [
        s
        for s in history.get("stages", [])
        if s.get("stage") in ("generation_observed", "generation_failed")
    ]
    if (
        len(terminal) != 1
        or not re.fullmatch(r"[a-f0-9]{64}", str(result[1]))
        or trial.get("run_id") != run_id
        or trial.get("plan_digest") != task["plan_digest"]
        or not trial.get("cleanup_confirmed")
        or trial.get("probe_id") != terminal[0].get("probe_id")
        or type(trial.get("http_status")) is not int
        or trial["http_status"] != terminal[0].get("http_status")
        or trial.get("generation_observed") is not (terminal[0]["stage"] == "generation_observed")
        or trial.get("owner_request", {}).get("dispatch_basis") != "owner_response"
        or not re.fullmatch(r"[a-f0-9]{64}", str(terminal[0].get("response_sha256")))
        or terminal[0]["response_sha256"] != trial["owner_request"].get("response_sha256")
    ):
        raise ValueError("The archived trial is missing the matching managed response")
    plan = DistributedPlan.model_validate(task["plan"])
    if type(duration_seconds) is not int or not 120 <= duration_seconds <= plan.duration_seconds:
        raise ValueError("Requested lifetime exceeds the plan or is below 120 seconds")
    originals = history.get("model_role_recipes")
    if not isinstance(originals, dict) or set(originals) != {"prefill", "decode"}:
        raise ValueError(
            "Attach the original frozen role materials to this run with attach-transfer-material"
        )

    fresh = {
        "run_id": uuid.uuid4().hex,
        "probe_id": uuid.uuid4().hex,
        "deadline": int(time.time()) + duration_seconds,
    }
    controls = {
        k
        for k, p in signature(freeze_container_recipe).parameters.items()
        if p.kind == Parameter.KEYWORD_ONLY
    }
    original_hashes, preview_hashes = {}, {}
    shared_settings = None
    for node in task["plan"]["nodes"]:
        role = node["role"]
        original = ContainerRecipe(**originals[role])
        if (
            original.sha256 != bindings[node["server_id"]]["binding"]["recipe_sha256"]
            or (
                original.task_id,
                original.run_id,
                original.probe_id,
                original.deadline,
                original.role,
            )
            != (task_id, run_id, trial["probe_id"], history["deadline"], role)
            or original.baseline_role is not None
            or original.state_batch_worker_sha256 is not None
        ):
            raise ValueError("Stored role configuration differs from the executed model pair")
        settings = {k: v for k, v in original.frozen.items() if k in controls}
        if original.sampler_sha256:
            settings["expected_sampler_sha256"] = original.sampler_sha256
        preview = freeze_container_recipe(task, role, **fresh, **settings)
        if preview["frozen"] != {**original.frozen, **fresh}:
            raise ValueError("The current planner cannot reproduce the archived role configuration")
        if shared_settings is not None and settings != shared_settings:
            raise ValueError("The original roles disagree on shared retest settings")
        shared_settings = settings
        original_hashes[role] = original.sha256
        preview_hashes[role] = preview["sha256"]
    return {
        "source_task_id": task_id,
        "source_run_id": run_id,
        "source_probe_id": trial["probe_id"],
        "source_result": {
            "stage": trial["stage"],
            "http_status": trial["http_status"],
            "generation_observed": trial.get("generation_observed"),
            "input_sha256": result[1],
            "response_sha256": terminal[0]["response_sha256"],
        },
        "source_recipe_sha256": original_hashes,
        "preview_recipe_sha256": preview_hashes,
        "settings": {**shared_settings, **fresh},
        "requires_current_admission": True,
        "execution_started": False,
    }
