"""Retain reviewed transport settings without copying a previous run's authority or lifetime."""

import json
import re

from .pd_container import ContainerRecipe
from .store import digest


def archive_transfer_material(db, task, run_id, materials, bindings):
    roles = {n["role"]: n for n in task["plan"]["nodes"]}
    if (
        set(roles) != {"prefill", "decode"}
        or not isinstance(materials, dict)
        or set(materials) != set(roles)
    ):
        raise ValueError("Both original frozen PD role materials are required")
    settings = {}
    profiles = {}
    checksums = {}
    for role, node in roles.items():
        item = materials[role]
        try:
            recipe = ContainerRecipe(**item["frozen"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("Invalid frozen PD role recipe") from exc
        checksum = recipe.sha256
        if (
            recipe.baseline_role is not None
            or (recipe.run_id, recipe.role, recipe.task_id, recipe.plan_digest)
            != (run_id, role, task["id"], task["plan_digest"])
            or recipe.tp_size != len(node["gpu_ids"])
            or checksum != bindings[node["server_id"]]["recipe_sha256"]
            or item.get("sha256") != checksum
            or item.get("commands") != {s: list(recipe.argv(s)) for s in recipe.services}
            or item.get("environment") != {s: recipe.environment(s) for s in recipe.services}
        ):
            raise ValueError("Supplied role material does not match the bound run")
        settings[role] = {
            k: v
            for k, v in recipe.frozen.items()
            if k
            in {
                "transfer_batch_blocks",
                "transfer_source_sha256",
                "transfer_native_sha256",
                "transfer_fixture_protocol",
                "model_port_source_sha256",
                "model_port_probe_sha256",
                "model_rank_evidence_sha256",
            }
        }
        checksums[role] = checksum
        profiles[role] = {k: recipe.frozen[k] for k in
                          ("relay_window_frames", "relay_source_sha256", "state_batch_worker_sha256",
                           "data_path", "data_path_source_sha256")
                          if k in recipe.frozen}
    if settings["prefill"] != settings["decode"] or profiles["prefill"] != profiles["decode"]:
        raise ValueError("The two roles use different transport settings")
    if not settings["prefill"]:
        return None
    evidence = {
        "run_id": run_id,
        "task_id": task["id"],
        "plan_digest": task["plan_digest"],
        "settings": settings["prefill"],
        "role_recipe_sha256": checksums,
    }
    sha = digest(evidence)
    db.execute(
        "INSERT OR IGNORE INTO pd_transfer_materials VALUES(?,?,?,?)",
        (run_id, task["id"], sha, json.dumps(evidence)),
    )
    profile = profiles["prefill"]
    if profile:
        # An older run may already have a cited material digest. Preserve it when attaching its relay profile.
        # A live Owner may have opened this store before relay profiles were introduced.
        db.execute("CREATE TABLE IF NOT EXISTS pd_relay_profiles(id TEXT PRIMARY KEY,task_id TEXT NOT NULL,"
                   "sha256 TEXT NOT NULL,raw TEXT NOT NULL)")
        record = {"material_sha256": sha, "settings": profile}
        db.execute("INSERT OR IGNORE INTO pd_relay_profiles VALUES(?,?,?,?)",
                   (run_id, task["id"], digest(record), json.dumps(record)))
    archived = read_transfer_material(db, task["id"], run_id)
    if archived["evidence_sha256"] != sha or archived.get("relay_settings", {}) != profile:
        raise ValueError("This run already has different transport material")
    return archived


def read_transfer_material(db, task_id, run_id):
    row = db.execute(
        "SELECT sha256, raw FROM pd_transfer_materials WHERE id=? AND task_id=?", (run_id, task_id)
    ).fetchone()
    if not row:
        return None
    value = json.loads(row[1])
    if digest(value) != row[0] or value.get("task_id") != task_id or value.get("run_id") != run_id:
        raise ValueError("Archived transport material failed its integrity check")
    result = {**value, "evidence_sha256": row[0]}
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pd_relay_profiles'").fetchone():
        return result
    profile = db.execute("SELECT sha256, raw FROM pd_relay_profiles WHERE id=? AND task_id=?",
                         (run_id, task_id)).fetchone()
    if profile:
        record = json.loads(profile[1])
        if digest(record) != profile[0] or record.get("material_sha256") != row[0]:
            raise ValueError("Archived relay profile failed its integrity check")
        result.update(relay_settings=record["settings"], relay_evidence_sha256=profile[0])
    return result


def attach_transfer_material(service, task_id, materials):
    from .pd_owned_run import _stored_run

    if not isinstance(materials, dict) or not isinstance(materials.get("prefill"), dict):
        raise ValueError("Expected the frozen PD materials from rehearsal-material")
    frozen = materials["prefill"].get("frozen")
    if not isinstance(frozen, dict):
        raise ValueError("Expected the frozen prefill recipe")
    run_id = frozen.get("run_id")
    if not isinstance(run_id, str) or not re.fullmatch(r"[0-9a-f]{32}", run_id):
        raise ValueError("Expected the original PD run ID")
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        history, proofs = _stored_run(db, task_id, run_id)
        row = db.execute("SELECT data FROM pd_tasks WHERE id=?", (task_id,)).fetchone()
        task = json.loads(row[0]) if row else {}
        if (
            history.get("execution_mode") not in ("disaggregated_pair", "state_batch_diagnostic")
            or not history.get("container_cleanup_confirmed")
            or history["plan_digest"] != task.get("plan_digest")
            or digest(task.get("plan")) != history["plan_digest"]
            or any(
                p.get("workspace", {}).get("owner_namespace") != digest(str(service.root))
                for p in proofs.values()
            )
        ):
            raise ValueError("A settled PD pair from the current Owner workspace is required")
        archived = archive_transfer_material(
            db, task, run_id, materials, {k: p["binding"] for k, p in proofs.items()}
        )
        if history["execution_mode"] == "disaggregated_pair":
            recipes = {role: ContainerRecipe(**part["frozen"]).frozen for role, part in materials.items()}
            if "model_role_recipes" in history and history["model_role_recipes"] != recipes:
                raise ValueError("Stored role configuration differs from the supplied original")
            if "model_role_recipes" not in history:
                db.execute("UPDATE pd_rehearsal_runs SET receipt=json_set(receipt,'$.model_role_recipes',json(?)) "
                           "WHERE id=? AND task_id=?", (json.dumps(recipes), run_id, task_id))
        return archived
