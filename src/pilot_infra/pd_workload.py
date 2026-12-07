"""Keep bounded, request-level PD workload measurements on the plan the owner tested."""

import json
import uuid
from typing import Annotated, Literal, get_args

from pydantic import Field, ValidationError, model_validator

from .contracts import Contract
from .distributed_contracts import BaselineObjective
from .metrics import summarize
from .pd_trial import Identity
from .store import digest

Sha = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
Milliseconds = Annotated[float, Field(strict=True, gt=0, le=14_400_000, allow_inf_nan=False)]
Tuning = Literal[
    "chunked_prefill_size",
    "max_running_requests",
    "disable_cuda_graph",
    "mini_lb",
    "prefill_memory_fraction",
    "decode_memory_fraction",
    "loader_threads",
    "gemv_autotune_max_tokens",
    "transfer_batch_blocks",
]


class Sample(Contract):
    request_id: Identity
    payload_sha256: Sha
    expected_output_sha256: Sha
    output_sha256: Sha | None = None
    response_model: Annotated[str, Field(pattern=r"^[a-zA-Z0-9_.-]{1,80}$")] | None = None
    http_status: Annotated[int, Field(strict=True, ge=100, le=599)] | None = None
    latency_ms: Milliseconds
    ttft_ms: Milliseconds | None = None
    output_tokens: Annotated[int, Field(strict=True, ge=0, le=131072)] | None = None

    @model_validator(mode="after")
    def timing(self):
        if self.ttft_ms is not None and self.ttft_ms > self.latency_ms:
            raise ValueError("First content cannot arrive after the request ends")
        return self


class SamplerBatch(Contract):
    samples: list[Sample] = Field(max_length=64)
    concurrency: Annotated[int, Field(strict=True, ge=1, le=32)]
    elapsed_ms: Annotated[float, Field(strict=True, ge=0, le=14_400_000, allow_inf_nan=False)]

    @model_validator(mode="after")
    def bounds(self):
        if (
            len({row.request_id for row in self.samples}) != len(self.samples)
            or any(row.latency_ms > self.elapsed_ms for row in self.samples)
            or sum(row.latency_ms for row in self.samples) > self.elapsed_ms * self.concurrency + 1
        ):
            raise ValueError("Request timings or IDs conflict with the measured batch")
        return self


class Observation(SamplerBatch):
    protocol: Literal["pd_workload_v1"]
    observation_id: Identity
    task_id: Identity
    plan_digest: Sha
    environment_sha256: Sha
    run_id: Identity | None = None
    baseline_observation_id: Identity | None = None
    phase: Literal["cold", "warm"]
    settings: dict[Tuning, bool | int | float] = Field(max_length=len(get_args(Tuning)), strict=True)
    elapsed_ms: Milliseconds
    samples: list[Sample] = Field(min_length=1, max_length=64)

    @model_validator(mode="after")
    def check_batch(self):
        if self.baseline_observation_id == self.observation_id or self.concurrency > len(
            self.samples
        ):
            raise ValueError("Invalid batch identity, concurrency or timing")
        for key, value in self.settings.items():
            if key in {"mini_lb", "disable_cuda_graph"}:
                valid = type(value) is bool
            elif key == "loader_threads":
                valid = type(value) is int and 0 <= value <= 8
            elif key in {"gemv_autotune_max_tokens", "transfer_batch_blocks"}:
                valid = type(value) is int and 1 <= value <= 32
            elif key == "chunked_prefill_size":
                valid = type(value) is int and (value == -1 or 0 < value <= 131072)
            elif key.endswith("_fraction"):
                valid = type(value) in {int, float} and 0 < value <= 1
            else:
                valid = type(value) is int and 0 < value <= 1048576
            if not valid:
                raise ValueError("Invalid tuning setting")
        return self


def measured(batch, alias):
    rows = [
        {
            "ok": r.http_status == 200
            and r.response_model == alias
            and r.output_sha256 == r.expected_output_sha256,
            "latency_ms": r.latency_ms,
            "ttft_ms": r.ttft_ms,
            "output_tokens": r.output_tokens,
        }
        for r in batch.samples
    ]
    metrics = summarize(rows, batch.elapsed_ms / 1000)
    if not all(
        row["ok"] and row["output_tokens"] is not None and row["output_tokens"] > 0 for row in rows
    ):
        metrics["output_tokens_per_second"] = None
    return {
        key: metrics[key]
        for key in (
            "attempted",
            "successful",
            "failed",
            "elapsed_seconds",
            "latency_p50_ms",
            "latency_p95_ms",
            "ttft_p95_ms",
            "output_tokens_per_second",
            "metric_samples",
        )
    }


def inputs(batch):
    return [(r.payload_sha256, r.expected_output_sha256) for r in batch.samples]


def compare(before, after, baseline, candidate, *, controlled=False, shared_fraction=False, frozen_gemv=False,
            batch_proof=None):

    reason = None
    changed = []
    keys = before.settings.keys() | after.settings.keys()
    omitted = before.settings.keys() ^ after.settings.keys()
    default_change = controlled and frozen_gemv and omitted == {"gemv_autotune_max_tokens"}
    if batch_proof is not None and not batch_proof["verified"]:
        reason = batch_proof["reason"]
    elif (
        (before.environment_sha256 != after.environment_sha256 and not (controlled and batch_proof))
        or bool(before.run_id) != bool(after.run_id)
        or before.phase != after.phase
        or before.concurrency != after.concurrency
        or (omitted and not default_change)
        or inputs(before) != inputs(after)
    ):
        reason = "different_conditions"
    else:
        changed = [
            key for key in sorted(keys) if before.settings.get(key) != after.settings.get(key)
        ]
        role_fractions = {"prefill_memory_fraction", "decode_memory_fraction"}
        if shared_fraction and role_fractions.issubset(changed):
            changed = sorted((set(changed) - role_fractions) | {"memory_fraction"})
        if len(changed) > 1:
            reason = "multiple_settings_changed"
        elif changed and before.run_id and before.run_id == after.run_id:
            reason = "same_frozen_run"
        elif baseline["failed"] or candidate["failed"]:
            reason = "quality_gate_failed"
        elif len(after.samples) < 2:
            reason = "single_sample"
    result = {"baseline": before.observation_id, "changed_settings": changed}
    if batch_proof is not None:
        result["transfer_batch_proof"] = batch_proof
    if default_change and changed:
        result["gemv_setting"] = {
            label: ({"source": "explicit", "value": batch.settings["gemv_autotune_max_tokens"]}
                    if "gemv_autotune_max_tokens" in batch.settings else {"source": "engine_default"})
            for label, batch in (("baseline", before), ("candidate", after))
        }
    if reason:
        return {**result, "status": "not_comparable", "reason": reason}
    deltas = {}
    for metric in ("latency_p95_ms", "ttft_p95_ms", "output_tokens_per_second"):
        if metric == "ttft_p95_ms" and any(
            m["metric_samples"]["ttft"] != m["attempted"] for m in (baseline, candidate)
        ):
            continue
        a, b = baseline[metric], candidate[metric]
        if a is not None and b is not None:
            deltas[metric] = {"baseline": a, "candidate": b, "delta": b - a}
    return {
        **result,
        "status": ("single_factor_observation" if changed else "repeat_observation")
        if controlled
        else "owner_reported_pair",
        "metrics": deltas,
    }


def run_environment(scope, trial, run_id):
    manifests = trial.get("runtime_manifests", {})
    if set(manifests) != {"prefill", "decode"}:
        raise ValueError("Both recorded runtime manifests are required")
    weights = trial.get("model_manifests") or {}
    # Without a checked weight manifest, two separate starts can read different files at the same path.
    same_model = set(weights) == {"prefill", "decode"} and len(set(weights.values())) == 1
    return digest([scope["environment_sha256"], manifests, weights, None if same_model else run_id])


def frozen_pair_observation(db, batch):
    row = db.execute(
        "SELECT r.receipt,t.summary FROM pd_rehearsal_runs r JOIN pd_trials t "
        "ON r.id=t.id AND r.task_id=t.task_id WHERE r.id=? AND r.task_id=?",
        (batch.run_id, batch.task_id),
    ).fetchone()
    if not row:
        return False
    history, trial = map(json.loads, row)
    scope = history.get("workload_scope") or {}
    if (history.get("execution_mode") != "disaggregated_pair" or scope.get("settings") != batch.settings
            or scope.get("plan_digest") != batch.plan_digest or not scope.get("environment_sha256")):
        return False
    try:
        return run_environment(scope, trial, batch.run_id) == batch.environment_sha256
    except ValueError:
        return False


def store_channel_batches(
    service, task_id, run_id, event, *, challenge, recipe, alias, requests, concurrency, include_metrics=False
):
    if (
        event.get("challenge") != challenge
        or event.get("run_id") != run_id
        or event.get("recipe_sha256") != recipe
        or set(event.get("batches") or {}) != {"warmup", "measured"}
    ):
        raise ValueError("Workload event does not match the approved router and challenge")
    try:
        warm, measurement = (
            SamplerBatch.model_validate(event["batches"][name], strict=True)
            for name in ("warmup", "measured")
        )
    except ValidationError:
        raise ValueError("Invalid authenticated workload batch") from None
    attempts = warm.samples + measurement.samples
    if any(
        b.concurrency != concurrency or len(b.samples) > requests for b in (warm, measurement)
    ) or len(attempts) != len({s.request_id for s in attempts}):
        raise ValueError("Workload samples exceed the approved scope or reuse request IDs")
    warm_ok = (
        len(warm.samples) == requests == len(measurement.samples)
        and inputs(warm) == inputs(measurement)
        and measured(warm, alias)["successful"] == requests
    )
    raw = {"warmup": warm.model_dump(mode="json"), "measured": measurement.model_dump(mode="json")}
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        updated = db.execute(
            "UPDATE pd_rehearsal_runs SET receipt=json_set(receipt,'$.sampler_batches_sha256',?) "
            "WHERE id=? AND task_id=?",
            (digest(raw), run_id, task_id),
        )
        if updated.rowcount != 1:
            raise ValueError("Sampling receipts require the original managed run")
        db.execute(
            "INSERT INTO pd_runner_batches VALUES(?,?,?,?,?)",
            (
                run_id,
                task_id,
                digest(raw["measured"]),
                int(warm_ok),
                json.dumps(raw, allow_nan=False),
            ),
        )
    return {
        "stage": "workload_measured",
        "requests": len(measurement.samples),
        "warmup_verified": warm_ok,
        **({"metrics": measured(measurement, alias)} if include_metrics else {}),
    }


def verified_batches(raw, measured_digest, history):
    batches = json.loads(raw)
    if (
        not isinstance(batches, dict)
        or set(batches) != {"warmup", "measured"}
        or digest(batches["measured"]) != measured_digest
        or ("sampler_batches_sha256" in history and digest(batches) != history["sampler_batches_sha256"])
    ):
        raise ValueError("Stored workload digest mismatch")
    return batches


def comparison_summary(db, batch, summary, *, refresh=False):
    """Compare the original samples against the material available at the time of review."""
    if not batch.baseline_observation_id:
        return summary
    width = "transfer_batch_blocks"
    if refresh and (not batch.run_id or width not in batch.settings
                    and (summary.get("comparison") or {}).get("status") != "single_factor_observation"):
        return summary
    prior = db.execute(
        "SELECT raw,summary,sha256 FROM pd_workloads WHERE id=? AND task_id=?",
        (batch.baseline_observation_id, batch.task_id),
    ).fetchone()
    if not prior:
        raise ValueError("Baseline observation is missing from this PD plan")
    before = Observation.model_validate_json(prior["raw"])
    if (digest(json.loads(prior["raw"])) != prior["sha256"] or before.task_id != batch.task_id
            or before.observation_id != batch.baseline_observation_id or before.plan_digest != batch.plan_digest):
        raise ValueError("Baseline workload receipt digest or identity mismatch")
    width_changed = (before.run_id and batch.run_id and before.run_id != batch.run_id
                     and width in before.settings and width in batch.settings
                     and before.settings[width] != batch.settings[width])
    if refresh and not width_changed and (summary.get("comparison") or {}).get("status") != "single_factor_observation":
        return summary
    first = json.loads(prior["summary"])
    controlled = first.get("controlled_sampling") is True and summary["controlled_sampling"]
    proof = None
    if width_changed:
        from .pd_batch_comparison import compare_transfer_batches

        proof = compare_transfer_batches(db, before, batch) if controlled else {
            "verified": False, "reason": "batch_sampler_unverified",
        }
    omitted = before.settings.keys() ^ batch.settings.keys()
    comparison = compare(
        before, batch, first["metrics"], summary["metrics"], controlled=controlled,
        frozen_gemv=(controlled and omitted == {"gemv_autotune_max_tokens"}
                     and frozen_pair_observation(db, before) and frozen_pair_observation(db, batch)),
        shared_fraction=first.get("shared_memory_fraction") is True and summary["shared_memory_fraction"],
        batch_proof=proof,
    )
    if controlled and before.run_id and batch.run_id and before.run_id != batch.run_id:
        from .pd_pair_retest import measured_objectives

        if advice := measured_objectives(db, before, batch, comparison):
            comparison.update(advice)
    return {**summary, "comparison": comparison}


def record(service, payload):
    try:
        batch = Observation.model_validate(payload, strict=True)
    except ValidationError:
        raise ValueError("Invalid PD workload receipt fields, limits or timing") from None
    raw = batch.model_dump(mode="json")
    fingerprint = digest(raw)
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        old = db.execute(
            "SELECT sha256,summary FROM pd_workloads WHERE id=?", (batch.observation_id,)
        ).fetchone()
        if old:
            if old["sha256"] != fingerprint:
                raise ValueError("Workload observation ID already binds different inputs")
            return comparison_summary(db, batch, json.loads(old["summary"]), refresh=True)
        task_row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (batch.task_id,)).fetchone()
        task = json.loads(task_row[0]) if task_row else {}
        plan = task.get("plan") or {}
        if (
            plan.get("mode") != "sglang_pd"
            or task.get("plan_digest") != batch.plan_digest
            or digest(plan) != batch.plan_digest
        ):
            raise ValueError("Workload receipt does not match the saved PD plan")
        shared_fraction = False
        if batch.run_id:
            if batch.concurrency > plan["max_concurrency"]:
                raise ValueError("Measured concurrency exceeds the bound rehearsal plan")
            run = db.execute(
                "SELECT receipt FROM pd_rehearsal_runs WHERE id=? AND task_id=?",
                (batch.run_id, batch.task_id),
            ).fetchone()
            history = json.loads(run[0]) if run else {}
            if not any(s.get("stage") == "generation_observed" for s in history.get("stages", [])):
                raise ValueError("Referenced Pilot run has no matching generation receipt")
            scope = history.get("workload_scope")
            if scope:
                trial = db.execute(
                    "SELECT summary FROM pd_trials WHERE id=? AND task_id=?",
                    (batch.run_id, batch.task_id),
                ).fetchone()
                environment = run_environment(
                    scope, json.loads(trial[0]) if trial else {}, batch.run_id
                )
                if batch.settings != scope["settings"] or batch.environment_sha256 != environment:
                    raise ValueError(
                        "Workload settings or environment differ from the frozen run and runtime manifests"
                    )
                shared_fraction = (
                    plan.get("pd_transport") == "ssh_tcp"
                    and not plan.get("pd_parallel")
                    and not plan.get("pd_runtime")
                    and "prefill_memory_fraction" in batch.settings
                    and batch.settings["prefill_memory_fraction"]
                    == batch.settings.get("decode_memory_fraction")
                )
        stats = measured(batch, plan["served_model_name"])
        sampler = db.execute(
            "SELECT measured_digest,warm_ok FROM pd_runner_batches WHERE id=? AND task_id=?",
            (batch.run_id, batch.task_id),
        ).fetchone()
        sampled = bool(
            sampler
            and sampler["measured_digest"]
            == digest({k: raw[k] for k in ("samples", "elapsed_ms", "concurrency")})
        )
        if sampled and batch.phase != "warm":
            raise ValueError("The authenticated sampling protocol uses a warm-up batch")
        summary = {
            "observation_id": batch.observation_id,
            "run_id": batch.run_id,
            "plan_digest": batch.plan_digest,
            "source": "owner_workload_on_rehearsal"
            if batch.run_id
            else "owner_workload_on_existing_service",
            "phase": batch.phase,
            "concurrency": batch.concurrency,
            "settings": batch.settings,
            "metrics": stats,
            "comparison": None,
            "formal_acceptance": False,
            "controlled_sampling": sampled and bool(sampler["warm_ok"]),
            "shared_memory_fraction": shared_fraction,
        }
        if sampled:
            summary["source"] = "pilot_router_channel"
        summary = comparison_summary(db, batch, summary)
        for sample in batch.samples:
            if db.execute(
                "SELECT 1 FROM pd_workload_requests WHERE request_id=?", (sample.request_id,)
            ).fetchone():
                raise ValueError("Request ID already belongs to an observation")
            db.execute(
                "INSERT INTO pd_workload_requests VALUES(?,?)",
                (sample.request_id, batch.observation_id),
            )
        db.execute(
            "INSERT INTO pd_workloads VALUES(?,?,?,?,?)",
            (
                batch.observation_id,
                batch.task_id,
                fingerprint,
                json.dumps(raw, allow_nan=False),
                json.dumps(summary, allow_nan=False),
            ),
        )
    return summary


class Lookup(Contract):
    task_id: Identity
    observation_id: Identity


class BaselineLookup(Contract):
    task_id: Identity
    run_id: Identity
    baseline_run_id: Identity | None = None
    objective: BaselineObjective | None = None
    retest_duration_seconds: Annotated[int, Field(strict=True, ge=120, le=14400)] | None = None
    retest_sampler_sha256: Sha | None = None

    @model_validator(mode="after")
    def retest_scope(self):
        if self.objective and not self.baseline_run_id:
            raise ValueError("An optimization objective requires two measured runs")
        if self.retest_duration_seconds is not None and not self.objective:
            raise ValueError("Select a measured objective before requesting new retest settings")
        if self.retest_sampler_sha256 and self.retest_duration_seconds is None:
            raise ValueError("A sampler selection belongs to a new retest")
        return self


def frozen_scope(task, scopes, bound, identities, *, checks=None):
    """Separate measured controls from the rest of the admitted engine configuration."""
    environment = {}
    settings = {}
    for server, material in scopes.items():
        recipe = dict(material["frozen"])
        role = recipe["role"]
        for name in ("task_id", "run_id", "probe_id", "deadline"):
            del recipe[name]
        for name in (
            "chunked_prefill_size",
            "disable_cuda_graph",
            "mini_lb",
            "max_requests",
            "loader_threads",
            "gemv_autotune_max_tokens",
            "transfer_batch_blocks",
        ):
            if name in recipe:
                settings["max_running_requests" if name == "max_requests" else name] = recipe.pop(
                    name
                )
        settings[role + "_memory_fraction"] = recipe.pop("memory_fraction")
        environment[role] = {
            "node": identities[server],
            "boot": bound[server]["boot_id"],
            "image": bound[server]["image_id"],
            "recipe": recipe,
        }
        if checks:
            environment[role]["sandbox_limits"] = checks[server].get("sandbox_limits")
    result = {
        "environment_sha256": digest(environment),
        "settings": settings,
        "plan_digest": task["plan_digest"],
    }
    if len(environment) == 1 and recipe.get("baseline_role") == role:
        # Keep the actual frozen conditions so different draft IDs can be verified against
        # each side's original environment digest without losing a recipe or sandbox control.
        result["single_node_conditions"] = environment[role]
    return result


def attach_batch(service, task_id, run_id, batch, *, phase, baseline_id=None):
    """Attach the loopback sampler output to its actual frozen run and runtime manifest."""
    if not isinstance(batch, dict) or set(batch) != {"samples", "elapsed_ms", "concurrency"}:
        raise ValueError("Expected the bounded router sampler output")
    with service.store.db() as db:
        row = db.execute(
            "SELECT receipt FROM pd_rehearsal_runs WHERE id=? AND task_id=?", (run_id, task_id)
        ).fetchone()
        trial = db.execute(
            "SELECT summary FROM pd_trials WHERE id=? AND task_id=?", (run_id, task_id)
        ).fetchone()
    scope = (json.loads(row[0]).get("workload_scope") if row else None) or {}
    if not scope:
        raise ValueError("Matching frozen run settings are required")
    environment = run_environment(scope, json.loads(trial[0]) if trial else {}, run_id)
    return record(
        service,
        {
            **batch,
            "protocol": "pd_workload_v1",
            "task_id": task_id,
            "run_id": run_id,
            "observation_id": uuid.uuid5(uuid.NAMESPACE_OID, digest([task_id, run_id, batch])).hex,
            "plan_digest": scope["plan_digest"],
            "settings": scope["settings"],
            "phase": phase,
            "environment_sha256": environment,
            "baseline_observation_id": baseline_id,
        },
    )


def attach_recorded(service, task_id, run_id):
    with service.store.db() as db:
        channel = db.execute(
            "SELECT b.raw,b.measured_digest,r.receipt FROM pd_runner_batches b "
            "JOIN pd_rehearsal_runs r ON r.id=b.id AND r.task_id=b.task_id WHERE b.id=? AND b.task_id=?",
            (run_id, task_id),
        ).fetchone()
        if not channel:
            return None
        batch = verified_batches(channel["raw"], channel["measured_digest"], json.loads(channel["receipt"]))["measured"]
        prior = db.execute(
            "SELECT id FROM pd_workloads WHERE task_id=? AND json_extract(summary,'$.controlled_sampling')=1 "
            "AND json_extract(summary,'$.run_id')!=? ORDER BY rowid DESC LIMIT 1",
            (task_id, run_id),
        ).fetchone()
        existing = db.execute(
            "SELECT summary,raw,sha256 FROM pd_workloads WHERE task_id=? AND json_extract(summary,'$.run_id')=? "
            "AND json_extract(summary,'$.source')='pilot_router_channel'",
            (task_id, run_id),
        ).fetchone()
        if existing:
            receipt = json.loads(existing["raw"])
            if digest(receipt) != existing["sha256"]:
                raise ValueError("Stored workload receipt digest mismatch")
            return comparison_summary(db, Observation.model_validate(receipt), json.loads(existing["summary"]), refresh=True)
    if not batch["samples"]:
        return {"status": "no_measurement_requests"}
    try:
        return attach_batch(
            service, task_id, run_id, batch, phase="warm", baseline_id=prior[0] if prior else None
        )
    except ValueError:
        # The performance evidence is already durable. A trial may have no manifests or verified generation.
        return {"status": "waiting_for_matching_run_evidence"}


def details(service, payload):
    if "run_id" in payload:
        request = BaselineLookup.model_validate(payload)
        if request.baseline_run_id:
            from .pd_baseline_report import paired_baselines

            return paired_baselines(service, request)
        with service.store.db() as db:
            run = db.execute(
                "SELECT r.receipt,b.raw,b.measured_digest FROM pd_rehearsal_runs r "
                "JOIN pd_runner_batches b ON r.id=b.id AND r.task_id=b.task_id WHERE r.id=? AND r.task_id=?",
                (request.run_id, request.task_id),
            ).fetchone()
            if run:
                from .pd_baseline_report import _retained_weights

                weights = _retained_weights(db,json.loads(run["receipt"]))
        if not run:
            raise ValueError("Single-node workload not found on this plan")
        history = json.loads(run["receipt"])
        batches = verified_batches(run["raw"], run["measured_digest"], history)
        if history.get("execution_mode") != "single_node_baseline":
            raise ValueError("Stored samples do not match this single-node run")
        receipt = {"task_id": request.task_id, "run_id": request.run_id, "execution_mode": "single_node_baseline",
                   "server_id": history["server_id"], **batches["measured"]}
        return {"receipt": receipt, "sha256": digest(receipt), "warmup": batches["warmup"],
                **({"model_content_observation":weights} if weights else {})}
    request = Lookup.model_validate(payload)
    with service.store.db() as db:
        row = db.execute(
            "SELECT raw,summary,sha256 FROM pd_workloads WHERE id=? AND task_id=?",
            (request.observation_id, request.task_id),
        ).fetchone()
        if not row:
            raise ValueError("Workload observation not found on this PD plan")
        receipt = json.loads(row["raw"])
        if (digest(receipt) != row["sha256"] or receipt.get("task_id") != request.task_id
                or receipt.get("observation_id") != request.observation_id):
            raise ValueError("Stored workload receipt digest or identity mismatch")
        summary = comparison_summary(db, Observation.model_validate(receipt), json.loads(row["summary"]), refresh=True)
        batches = None
        if summary["source"] == "pilot_router_channel":
            channel = db.execute(
                "SELECT b.raw,b.measured_digest,r.receipt FROM pd_runner_batches b "
                "JOIN pd_rehearsal_runs r ON r.id=b.id AND r.task_id=b.task_id WHERE b.id=? AND b.task_id=?",
                (receipt["run_id"], request.task_id),
            ).fetchone()
            if not channel:
                raise ValueError("Missing managed workload samples")
            batches = verified_batches(channel["raw"], channel["measured_digest"], json.loads(channel["receipt"]))
            if batches["measured"] != {k:receipt[k] for k in ("samples", "elapsed_ms", "concurrency")}:
                raise ValueError("Workload receipt and authenticated samples differ")
        from .pd_workload_timing import read_timing

        timing = read_timing(db, request.task_id, request.observation_id)
        if timing and timing["measurement_sha256"] != row["sha256"]:
            raise ValueError("Timing report refers to a different measured workload")
    return {
        "receipt": receipt,
        "summary": summary,
        "sha256": row["sha256"],
        **({"warmup": batches["warmup"]} if batches is not None else {}),
        **({"transfer_timing": timing} if timing else {}),
    }
