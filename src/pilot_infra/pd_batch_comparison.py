"""Verify the installed engine and sampler before attributing a PD result to batch width."""

import hashlib
import json
import re
from pathlib import PurePosixPath

from .pd_container import ContainerRecipe
from .pd_engine_inventory import engine_inventory_bytes
from .pd_owned_run import _stored_run
from .pd_sglang_guard import bound_transfer_batches, guard_extra_state
from .pd_trace_sglang import FILES, instrument_sources, source_hashes
from .store import digest

CONNECTOR = FILES[2]
ROLES = {"prefill", "decode"}
SHA = re.compile("[a-f0-9]{64}")


def rebuild_batch_sources(originals, width, *, observe_bytes):
    """Compile the fixed transforms as data. Never execute supplied engine code."""
    if (not isinstance(originals, dict) or set(originals) != set(FILES)
            or any(not isinstance(s, str) or len(s.encode()) > 2_000_000 for s in originals.values())):
        raise ValueError("Expected the four bounded original engine sources")
    upstream = source_hashes(originals)
    bounded = bound_transfer_batches(originals[CONNECTOR], upstream[CONNECTOR], width, observe_bytes=observe_bytes)
    guarded = guard_extra_state(bounded["source"], bounded["candidate_sha256"])
    staged = instrument_sources({**originals, CONNECTOR: guarded["source"]})
    return {
        "width": width, "observe_bytes": observe_bytes, "original_sha256": upstream,
        "batch_sha256": bounded["candidate_sha256"], "guard_sha256": guarded["candidate_sha256"],
        "staged_sha256": source_hashes(staged), "staged_bytes": {k: len(v.encode()) for k, v in staged.items()},
    }


def _engine_tree(files, derived):
    if not isinstance(files, list) or not 4 <= len(files) <= 10_000:
        raise ValueError("Expected the complete staged engine package file manifest")
    by_name = {}
    for row in files:
        if not isinstance(row, dict) or set(row) != {"path", "bytes", "sha256", "executable"}:
            raise ValueError("Invalid staged engine manifest entry")
        name = row["path"]
        if not isinstance(name, str) or not name or len(name) > 512:
            raise ValueError("Invalid engine package path")
        path = PurePosixPath(name)
        if (path.is_absolute() or not path.parts or str(path) != name or ".." in path.parts
                or "\\" in name or any(ord(c) < 32 for c in name) or name in by_name
                or not isinstance(row["sha256"], str) or not SHA.fullmatch(row["sha256"])
                or type(row["bytes"]) is not int or not 0 <= row["bytes"] <= 4_000_000
                or type(row["executable"]) is not bool):
            raise ValueError("Invalid or duplicate staged engine manifest entry")
        by_name[name] = row
    if (sum(r["bytes"] for r in files) > 128 * 1024**2 or not set(FILES) <= by_name.keys()
            or any((by_name[n]["sha256"], by_name[n]["bytes"])
                   != (derived["staged_sha256"][n], derived["staged_bytes"][n]) for n in FILES)):
        raise ValueError("Staged engine package does not contain the reproduced sources")
    ordered = [by_name[n] for n in sorted(by_name)]
    # Both discarded values for this one file were verified against the freshly compiled bytes.
    other = [{k: v for k, v in row.items() if k not in {"bytes", "sha256"}}
             if row["path"] == CONNECTOR else row for row in ordered]
    return ordered, {"tree_sha256": digest(ordered), "other_files_sha256": digest(other), "files": len(ordered)}


def _frozen(db, task_id, run_id):
    history, bindings = _stored_run(db, task_id, run_id)
    task_row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()
    task = json.loads(task_row[0]) if task_row else {}
    recipes = history.get("model_role_recipes") or {}
    if (history.get("execution_mode") != "disaggregated_pair" or task.get("id") != task_id
            or digest(task.get("plan")) != history.get("plan_digest") or task.get("plan_digest") != history["plan_digest"]
            or set(recipes) != ROLES):
        raise ValueError("Missing original frozen model pair")
    nodes = {n["role"]: n["server_id"] for n in task["plan"]["nodes"]}
    if set(nodes) != ROLES or set(nodes.values()) != set(bindings):
        raise ValueError("Plan role identities differ from the prepared containers")
    proofs = {role: bindings[server] for role, server in nodes.items()}
    for role, raw in recipes.items():
        recipe = ContainerRecipe(**raw)
        if (recipe.frozen != raw or recipe.sha256 != proofs[role]["binding"]["recipe_sha256"]
                or (recipe.role, recipe.task_id, recipe.run_id, recipe.plan_digest, recipe.deadline)
                != (role, task_id, run_id, task["plan_digest"], history["deadline"])
                or recipe.baseline_role or recipe.state_batch_worker_sha256
                or (recipe.probe_id, recipe.transfer_batch_blocks, recipe.transfer_source_sha256)
                != tuple(recipes["prefill"].get(k) for k in ("probe_id", "transfer_batch_blocks", "transfer_source_sha256"))):
            raise ValueError("Role recipe differs from its admitted model container")
    return task, history, nodes, proofs


def attach_batch_material(service, task_id, payload):
    """Owner attachment for both complete, read-only engine inventories of one run."""
    if (not isinstance(payload, dict) or set(payload) != {"run_id", "originals", "observe_bytes", "roles"}
            or not isinstance(payload["run_id"], str) or not re.fullmatch("[a-f0-9]{32}", payload["run_id"])
            or not isinstance(payload["roles"], dict) or set(payload["roles"]) != ROLES):
        raise ValueError("Expected source and inventory material for one two-node experiment")
    run = payload["run_id"]
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        _, history, _, proofs = _frozen(db, task_id, run)
        if any(p["workspace"]["owner_namespace"] != digest(str(service.root)) for p in proofs.values()):
            raise ValueError("Engine inventory belongs to another Owner workspace")
        frozen = history["model_role_recipes"]["prefill"]
        derived = rebuild_batch_sources(payload["originals"], frozen.get("transfer_batch_blocks"),
                                        observe_bytes=payload["observe_bytes"])
        if derived["staged_sha256"][CONNECTOR] != frozen.get("transfer_source_sha256"):
            raise ValueError("Reproduced connector differs from the frozen launch digest")
        material = {"schema": 1, "run_id": run, "task_id": task_id, "plan_digest": history["plan_digest"],
                    "binding_digest": history["binding_digest"], "derivation": derived, "engines": {}}
        contents = {digest(payload["originals"]): payload["originals"]}
        material["originals_content_sha256"] = next(iter(contents))
        for role, proof in proofs.items():
            engine = payload["roles"][role]
            if (not isinstance(engine, dict) or set(engine) != {"container_id", "recipe_sha256", "files", "witness"}
                    or any(engine[k] != proof["binding"][k] for k in ("container_id", "recipe_sha256"))):
                raise ValueError("Engine inventory differs from its admitted role and container")
            rows, result = _engine_tree(engine["files"], derived)
            witness = engine["witness"]
            wire_sha = hashlib.sha256(engine_inventory_bytes(rows)).hexdigest()
            if (not isinstance(witness, dict) or witness.get("role") != role or witness.get("count") != len(rows)
                    or witness.get("encoded_sha") != wire_sha
                    or any(witness.get(k) != proof["binding"][k] for k in ("container_id", "recipe_sha256"))):
                raise ValueError("Inventory differs from the complete snapshot returned by the node")
            material["engines"][role] = {**result, "snapshot_sha256": wire_sha}
            contents[result["tree_sha256"]] = rows
        # Existing Owner processes can attach material without migrating an active run.
        db.execute("CREATE TABLE IF NOT EXISTS pd_batch_proofs(id TEXT PRIMARY KEY, task_id TEXT NOT NULL, "
                   "sha256 TEXT NOT NULL, raw TEXT NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS pd_batch_contents(sha256 TEXT PRIMARY KEY, raw TEXT NOT NULL)")
        for key, content in contents.items():
            db.execute("INSERT OR IGNORE INTO pd_batch_contents VALUES(?,?)", (key, json.dumps(content)))
            saved = db.execute("SELECT raw FROM pd_batch_contents WHERE sha256=?", (key,)).fetchone()
            if digest(json.loads(saved[0])) != key:
                raise ValueError("Stored engine material failed its content check")
        sha = digest(material)
        db.execute("INSERT OR IGNORE INTO pd_batch_proofs VALUES(?,?,?,?)", (run, task_id, sha, json.dumps(material)))
        old = db.execute("SELECT sha256,raw FROM pd_batch_proofs WHERE id=? AND task_id=?", (run, task_id)).fetchone()
        if not old or old[0] != sha or digest(json.loads(old[1])) != sha:
            raise ValueError("A different engine inventory is already attached to this run")
        return {"run_id": run, "width": derived["width"], "evidence_sha256": sha, "formal_acceptance": False}


def _content(db, key):
    if not isinstance(key, str) or not SHA.fullmatch(key):
        raise ValueError("Invalid content address in the batch material")
    row = db.execute("SELECT raw FROM pd_batch_contents WHERE sha256=? AND length(raw)<=?", (key, 32 * 1024**2)).fetchone()
    if not row:
        raise ValueError("Batch source or engine manifest is missing or exceeds its size limit")
    value = json.loads(row[0])
    if digest(value) != key:
        raise ValueError("Stored batch content differs from its original digest")
    return value


def verify_batch_material(service, task_id, run_id, *, include_image_inputs=False):
    """Deep local verification. Rebuild the connector and rehash every retained inventory row."""
    if not all(isinstance(v, str) and re.fullmatch("[a-f0-9]{32}", v) for v in (task_id, run_id)):
        raise ValueError("Expected the reviewed task and run IDs")
    with service.store.db() as db:
        db.execute("BEGIN")
        _, history, _, proofs = _frozen(db, task_id, run_id)
        if any(p["workspace"]["owner_namespace"] != digest(str(service.root)) for p in proofs.values()):
            raise ValueError("Engine inventory belongs to another Owner workspace")
        present = db.execute("SELECT count(*) FROM sqlite_master WHERE type='table' "
                             "AND name IN ('pd_batch_contents','pd_batch_proofs')").fetchone()[0]
        if present != 2:
            raise ValueError("No archived batch material found")
        row = db.execute("SELECT raw,sha256 FROM pd_batch_proofs WHERE id=? AND task_id=?", (run_id, task_id)).fetchone()
        if not row:
            raise ValueError("No archived batch material found on this task and run")
        material = json.loads(row[0])
        if (digest(material) != row[1] or material.get("schema") != 1 or material.get("task_id") != task_id
                or material.get("run_id") != run_id or material.get("plan_digest") != history["plan_digest"]
                or material.get("binding_digest") != history["binding_digest"] or set(material.get("engines") or {}) != ROLES):
            raise ValueError("Archived batch proof is inconsistent with the frozen containers")
        originals = _content(db, material.get("originals_content_sha256"))
        recipe = history["model_role_recipes"]["prefill"]
        derived = rebuild_batch_sources(originals, recipe["transfer_batch_blocks"],
                                        observe_bytes=material["derivation"]["observe_bytes"])
        if derived != material["derivation"] or derived["staged_sha256"][CONNECTOR] != recipe["transfer_source_sha256"]:
            raise ValueError("Archived source does not reproduce this frozen connector")
        engines = {}
        for role, recorded in material["engines"].items():
            rows, actual = _engine_tree(_content(db, recorded["tree_sha256"]), derived)
            actual["snapshot_sha256"] = hashlib.sha256(engine_inventory_bytes(rows)).hexdigest()
            if actual != recorded:
                raise ValueError("Archived file inventory differs from the role's complete node witness")
            engines[role] = actual
        image_inputs = {name: {"bytes": len(original.encode()), "sha256": derived["original_sha256"][name],
                               "staged_bytes": derived["staged_bytes"][name], "staged_sha256": derived["staged_sha256"][name]}
                        for name, original in originals.items()} if include_image_inputs else {}
        return {"verified": True, "task_id": task_id, "run_id": run_id, "width": derived["width"],
                **({"image_inputs": image_inputs} if include_image_inputs else {}),
                "source_files": len(originals), "transfer_source_sha256": recipe["transfer_source_sha256"],
                "evidence_sha256": row[1], "engines": engines, "formal_acceptance": False}


class _Unverified(ValueError):
    pass


def _launch(db, observation, task, history, nodes, proofs):
    from .pd_workload import frozen_scope, run_environment

    rows = [s for s in history["stages"] if s["stage"] == "containers_verified"]
    if len(rows) != 1:
        raise _Unverified("batch_launch_conditions_unverified")
    stage = rows[0]
    originals = history["model_role_recipes"]
    scopes = {server: {"frozen": originals[role]} for role, server in nodes.items()}
    bound = {n: proofs[r]["binding"] for r, n in nodes.items()}
    identities = {n: proofs[r]["node_identity"] for r, n in nodes.items()}
    limits = {n: {"sandbox_limits": stage["sandbox_limits"][n]} for n in nodes.values()}
    scope = frozen_scope(task, scopes, bound, identities, checks=limits)
    trial_row = db.execute("SELECT summary FROM pd_trials WHERE id=? AND task_id=?",
                           (observation.run_id, observation.task_id)).fetchone()
    trial = json.loads(trial_row[0]) if trial_row else {}
    terminals = [s for s in history["stages"] if s.get("stage") in {"generation_observed", "generation_failed"}]
    owner = trial.get("owner_request", {})
    if (len(terminals) != 1 or terminals[0]["stage"] != "generation_observed"
            or trial.get("generation_observed") is not True or trial.get("http_status") != 200
            or terminals[0].get("http_status") != 200 or terminals[0].get("probe_id") != trial.get("probe_id")
            or owner.get("dispatch_basis") != "owner_response" or not SHA.fullmatch(str(owner.get("response_sha256")))
            or terminals[0].get("response_sha256") != owner["response_sha256"]):
        raise _Unverified("batch_launch_conditions_unverified")
    for field, reason in (("model_manifests", "batch_weights_unverified"), ("runtime_manifests", "batch_runtime_unverified")):
        hashes = trial.get(field) or {}
        if set(hashes) != ROLES or not all(isinstance(v, str) and SHA.fullmatch(v) for v in hashes.values()):
            raise _Unverified(reason)
    if len(set(trial["model_manifests"].values())) != 1:
        raise _Unverified("batch_weights_unverified")
    if any(v.get("digest") != trial["model_manifests"].get(role)
           for role, v in (trial.get("registered_model_evidence") or {}).items()):
        raise _Unverified("batch_weights_unverified")
    if (scope != history["workload_scope"] or scope["settings"] != observation.settings
            or trial.get("run_id") != observation.run_id or trial.get("plan_digest") != observation.plan_digest
            or trial.get("probe_id") != originals["prefill"]["probe_id"]
            or observation.plan_digest != scope["plan_digest"]
            or observation.environment_sha256 != run_environment(scope, trial, observation.run_id)):
        raise _Unverified("batch_launch_conditions_unverified")
    conditions = {}
    for role, server in nodes.items():
        workspace = proofs[role]["workspace"]
        if (workspace["node_identity"] != identities[server] or not workspace["epoch"]
                or not isinstance(stage["sandbox_limits"][server], dict) or not stage["sandbox_limits"][server]
                or not isinstance(stage["process_identity"][server], dict) or not stage["process_identity"][server]
                or PurePosixPath(workspace["base"]) != PurePosixPath(workspace["executor_root"], "pd-rehearsals", observation.run_id)):
            raise _Unverified("batch_launch_conditions_unverified")
        # Each successful run receives a fresh lease, container, executor epoch and stage directory.
        # Retain their physical parent, model, storage and sandbox constraints for comparison.
        conditions[role] = {
            "node": identities[server], "boot": bound[server]["boot_id"], "image": bound[server]["image_id"],
            "recipe": {k: v for k, v in originals[role].items() if k not in
                       {"run_id", "probe_id", "deadline", "transfer_batch_blocks", "transfer_source_sha256"}},
            "workspace": {k: v for k, v in workspace.items() if k not in {"base", "epoch", "objects"}},
            "workspace_objects": {k: v for k, v in workspace["objects"].items() if k != "run"},
            "sandbox": {k: stage[k][server] for k in ("process_identity", "sandbox_limits", "writable_capacity_bytes", "cpu_affinity")},
        }
    return digest(conditions), trial


def _sampler(db, observation, history):
    from .pd_workload import SamplerBatch, inputs, measured, verified_batches

    row = db.execute("SELECT measured_digest,warm_ok,raw FROM pd_runner_batches WHERE id=? AND task_id=?",
                     (observation.run_id, observation.task_id)).fetchone()
    if not row or row[1] != 1 or not history.get("sampler_batches_sha256") or observation.phase != "warm":
        raise _Unverified("batch_sampler_unverified")
    try:
        batches = verified_batches(row[2], row[0], history)
        warm = SamplerBatch.model_validate(batches["warmup"], strict=True)
    except (ValueError, KeyError, TypeError) as exc:
        raise _Unverified("batch_sampler_unverified") from exc
    actual = observation.model_dump(mode="json", include={"samples", "elapsed_ms", "concurrency"})
    count = history["workload_requests"]
    alias = history["model_role_recipes"]["prefill"]["model"]
    measurements = [s for s in history["stages"] if s.get("stage") == "workload_measured"]
    if (len(measurements) != 1 or measurements[0].get("warmup_verified") is not True or measurements[0].get("requests") != count
            or batches["measured"] != actual or not 2 <= count == len(observation.samples) == len(warm.samples)
            or len({s.request_id for s in warm.samples + observation.samples}) != 2 * count
            or warm.concurrency != observation.concurrency or inputs(warm) != inputs(observation)
            or any(measured(batch, alias)["successful"] != count for batch in (warm, observation))):
        raise _Unverified("batch_sampler_unverified")
    return digest([observation.concurrency, inputs(warm), inputs(observation)])


def _side(db, observation):
    row = db.execute("SELECT raw,sha256 FROM pd_batch_proofs WHERE id=? AND task_id=?",
                     (observation.run_id, observation.task_id)).fetchone()
    if not row:
        raise _Unverified("batch_material_missing")
    material = json.loads(row[0])
    if (digest(material) != row[1] or material["schema"] != 1 or material["run_id"] != observation.run_id
            or material["task_id"] != observation.task_id or material["plan_digest"] != observation.plan_digest):
        raise _Unverified("batch_material_invalid")
    refs = {material["originals_content_sha256"], *(e["tree_sha256"] for e in material["engines"].values())}
    if any(not db.execute("SELECT 1 FROM pd_batch_contents WHERE sha256=?", (k,)).fetchone() for k in refs):
        raise _Unverified("batch_material_missing")
    task, history, nodes, proofs = _frozen(db, observation.task_id, observation.run_id)
    derived = material["derivation"]
    if (material["binding_digest"] != history["binding_digest"] or set(material["engines"]) != ROLES
            or derived["width"] != observation.settings["transfer_batch_blocks"]
            or any(r["transfer_source_sha256"] != derived["staged_sha256"][CONNECTOR]
                   for r in history["model_role_recipes"].values())):
        raise _Unverified("batch_material_invalid")
    launch, trial = _launch(db, observation, task, history, nodes, proofs)
    report = {"run_id": observation.run_id, "evidence_sha256": row[1], "width": derived["width"],
              "batch_sha256": derived["batch_sha256"], "guard_sha256": derived["guard_sha256"],
              "transfer_source_sha256": derived["staged_sha256"][CONNECTOR],
              "engine_sha256": {role: engine["tree_sha256"] for role, engine in material["engines"].items()}}
    return report, {
        "batch_engine_changed": [material["originals_content_sha256"], derived["observe_bytes"],
                                 {role: e["other_files_sha256"] for role, e in material["engines"].items()}],
        "batch_runtime_changed": trial["runtime_manifests"], "batch_weights_changed": trial["model_manifests"],
        "batch_launch_conditions_changed": launch, "batch_sampler_unverified": _sampler(db, observation, history),
    }


def compare_transfer_batches(db, before, after):
    """Read only local compact receipts. Unknown changes must never justify a width effect."""
    try:
        if (before.task_id != after.task_id or before.plan_digest != after.plan_digest
                or not before.run_id or not after.run_id or before.run_id == after.run_id
                or before.settings.get("transfer_batch_blocks") == after.settings.get("transfer_batch_blocks")):
            raise _Unverified("batch_launch_conditions_unverified")
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pd_batch_proofs'").fetchone():
            raise _Unverified("batch_material_missing")
        a, conditions = _side(db, before)
        b, other = _side(db, after)
        for reason in conditions:
            if conditions[reason] != other[reason]:
                raise _Unverified(reason)
        return {"verified": True, "baseline": a, "candidate": b, "formal_acceptance": False}
    except _Unverified as exc:
        return {"verified": False, "reason": str(exc)}
    except (ValueError, KeyError, IndexError, TypeError):
        return {"verified": False, "reason": "batch_material_invalid"}
