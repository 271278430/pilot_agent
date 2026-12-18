import hashlib
import json
import re
import sqlite3

from repopilot.storage import atomic_json

from .deployment_comparison import read_result
from .fleet_worker import checked_exit_state
from .remote_engine import node_operation_id
from .store import read_private_archive


def exit_scope(store, db, job):
    owner = job["task_id"]
    owner_state = json.loads(db.execute("SELECT state FROM tasks WHERE id=?", (owner,)).fetchone()[0])
    candidate = next((c for c in owner_state["candidates"] if c["id"] == job["data"]["candidate_id"]), {})
    scope = {"task_id": owner, "candidate_digest": candidate.get("digest")}
    if job["action"] in {"launch", "rollback"}:
        return {**scope, "launch_operation": node_operation_id(job["id"], "launch")}
    row = db.execute("SELECT * FROM operations WHERE task_id=? AND rowid<(SELECT rowid FROM operations WHERE id=?) "
                     "AND action IN ('launch','rollback','stop') AND json_extract(data,'$.dispatch_state') IS NOT 'not_started' "
                     "ORDER BY rowid DESC LIMIT 1", (owner, job["id"])).fetchone()
    if (not row or row["action"] == "stop" or row["status"] != "completed"
            or job["data"].get("owner_launch_job_id", row["id"]) != row["id"]):
        return None
    original = json.loads(row["data"])
    launch = node_operation_id(row["id"], "launch")
    identity = read_result(store, original["consumer_task_id"], row, 2 << 20).get("identity") or {}
    if (original["candidate_id"] == candidate.get("id") and identity.get("passed") is True
            and identity.get("config_digest") == scope["candidate_digest"] and identity.get("launch_operation") == launch):
        return {**scope, "launch_operation": launch, **{k: identity[k] for k in ("container_id", "machine_identity", "boot_id")},
                "started_at": identity["started_at"]}
    return None


def matches_exit(receipt, scope):
    if (not isinstance(receipt, dict) or not scope or set(receipt) != {
            "task_id", "candidate_digest", "launch_operation", "container_id", "machine_identity", "boot_id", "state"}
            or not checked_exit_state(receipt["state"])):
        return False
    return (all(isinstance(receipt[k], str) and 0 < len(receipt[k]) <= 128 for k in ("machine_identity", "boot_id"))
            and isinstance(receipt["container_id"], str) and re.fullmatch("[a-f0-9]{64}", receipt["container_id"]) is not None
            and all((receipt["state"]["started_at"] if k == "started_at" else receipt[k]) == v for k, v in scope.items()))


def save_service_exit(store, job, engine, *, show_unknown=True):
    if job["action"] not in {"launch", "rollback", "test", "stop"} or not hasattr(engine, "service_exit"):
        return
    try:
        with store.db() as db:
            scope = exit_scope(store, db, job)
        receipt = engine.service_exit(scope["launch_operation"]) if scope else None
    except (KeyError, TypeError, ValueError, OSError, RuntimeError, IndexError, sqlite3.Error):
        receipt, scope = None, None
    try:
        if matches_exit(receipt, scope):
            archive_exit(store, job, receipt)
        elif show_unknown:
            archive_exit(store, job, None)
    except (KeyError, TypeError, ValueError, OSError, sqlite3.Error):
        return


def archive_exit(store, job, receipt):
    tid = job["data"]["consumer_task_id"]
    with store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        ref = db.execute("SELECT json_extract(data,'$.service_exit') FROM operations WHERE id=?", (job["id"],)).fetchone()[0]
        if ref and ref != "unavailable":
            return
        ref = "unavailable"
        if receipt is not None:
            path = store.path(tid, f"jobs/{job['id']}/service-exit.json")
            value = {"job_id": job["id"], "consumer_task_id": tid, "receipt": receipt}
            if not path.exists():
                atomic_json(path, value, private=True)
            try:
                content = read_private_archive(path)
                if json.loads(content) == value:
                    ref = hashlib.sha256(content).hexdigest()
            except (OSError, ValueError):
                pass
        db.execute("UPDATE operations SET data=json_set(data,'$.service_exit',?) WHERE id=?", (ref, job["id"]))


def checked_exit_archive(store, db, job, task):
    ref = job["data"].get("service_exit")
    if job["data"]["consumer_task_id"] != task or not ref or ref == "unavailable":
        return None
    try:
        content = read_private_archive(store.path(task, f"jobs/{job['id']}/service-exit.json"))
        if hashlib.sha256(content).hexdigest() != ref:
            return None
        value = json.loads(content)
        if (set(value) == {"job_id", "consumer_task_id", "receipt"} and value["job_id"] == job["id"]
                and value["consumer_task_id"] == task and matches_exit(value["receipt"], exit_scope(store, db, job))):
            return content
    except (KeyError, TypeError, OSError, ValueError, IndexError):
        pass
    return None


def service_exits(store, task, owner):
    result = []
    with store.db() as db:
        rows = db.execute("SELECT * FROM operations WHERE task_id=? AND json_extract(data,'$.consumer_task_id')=? "
                          "AND json_extract(data,'$.service_exit') IS NOT NULL ORDER BY rowid DESC LIMIT 20", (owner, task))
        for row in rows:
            job = {**dict(row), "data": json.loads(row["data"])}
            item = {"job_id": job["id"], "status": "unavailable"}
            content = checked_exit_archive(store, db, job, task)
            if content:
                item.update(status="verified", **json.loads(content)["receipt"]["state"], sha256=job["data"]["service_exit"])
            result.append(item)
    return result
