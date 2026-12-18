"""Host checks for a previously reviewed PID limit comparison."""

from .fleet_worker import available_pid_slots
from .fleet_worker import pid_ancestor_paths as pid_ancestor_paths
from .fleet_worker import sample_pid_headroom as sample_pid_headroom


def pid_headroom(observation, prior, limit, *, previous=None):
    try:
        target, snapshot = prior["pid_target"], observation["pid_headroom"]
        if (type(limit) is not int or not 1 <= limit < 2**64 or observation["scope"] != "whole-machine"
                or type(observation["schema_version"]) is not int or observation["schema_version"] != 1
                or observation["identity"]["machine_fingerprint"] != target["machine_identity"]
                or any(prior.get(key, target[key]) != target[key] for key in ("task_id", "job_id", "failure_log_sha256"))):
            return False
        available = available_pid_slots(snapshot, target)
        if type(snapshot["available"]) is not int or snapshot["available"] != available or available < limit:
            return False
        if previous is not None:
            if not pid_headroom(previous, prior, limit):
                return False
            earlier = previous["pid_headroom"]["ancestors"]
            return all(a["inode"] == b["inode"] for a, b in zip(earlier, snapshot["ancestors"], strict=True))
        return True
    except (AttributeError, KeyError, TypeError, ValueError):
        return False


def archived_pid_target(store, db, server_id):
    import json

    from .calibration_evidence import read_failure_archive, verify_calibration_outcome
    from .deployment_comparison import approved_environment
    from .fleet_worker import deployment_pid_parent
    from .remote_engine import cgroup_window
    from .store import digest

    rows = db.execute("""SELECT t.id,t.plan,t.state,o.data FROM tasks t JOIN operations o
        ON o.task_id=t.id AND o.id=json_extract(t.state,'$.outcome.job_id') AND o.action='calibrate'
        WHERE json_extract(t.plan,'$.machine_id')=? AND json_extract(t.state,'$.outcome.failure_log.status')='captured'
        ORDER BY o.rowid DESC LIMIT 16""", (server_id,))
    for task_id, plan, state, data in rows:
        try:
            state, job = json.loads(state), json.loads(data)
            _, _, original = approved_environment(db, task_id, json.loads(plan), job["started_epoch"])
            summary = verify_calibration_outcome(store, db, task_id, state)
            job_id = state["outcome"]["job_id"]
            if not summary or summary.get("status") != "captured":
                continue
            archive = read_failure_archive(store.path(task_id, f"jobs/{job_id}/calibration-failure.json"))
            approved = job["calibration_binding"]
            window = archive["cgroup_window"]
            labels = {"pilot.node.root": digest(approved["scope"]["root"]), "pilot.infra.task": task_id,
                      "pilot.infra.candidate": approved["candidate_digest"], "pilot.infra.launch": approved["operation_id"]}
            if (digest(archive) != summary["sha256"] or not cgroup_window(window, labels, archive["boot_id"])
                    or archive["machine_identity"] != original["identity"]["machine_fingerprint"]
                    or any(window["binding"].get(k) != archive[k] for k in ("container_id", "started_at"))):
                continue
            target = {"task_id": task_id, "job_id": job_id, "failure_log_sha256": summary["sha256"],
                      "container_id": archive["container_id"], "cgroup_path": window["binding"]["path"],
                      "cgroup_device": window["binding"]["device"], "boot_id": archive["boot_id"], "machine_identity": archive["machine_identity"]}
            deployment_pid_parent(target)
            return target
        except (KeyError, OSError, TypeError, ValueError, AttributeError, IndexError, RecursionError):
            continue
    grants = db.execute("""SELECT g.task_id,t.plan,g.data,o.data FROM resource_grants g JOIN tasks t ON t.id=g.task_id
        JOIN operations o ON o.task_id=t.id AND o.action IN ('calibrate','launch','rollback')
        WHERE json_extract(t.plan,'$.machine_id')=? AND json_type(g.data,'$.deployment_pid_binding')='object'
        AND o.status='completed' ORDER BY o.rowid DESC LIMIT 16""", (server_id,))
    for task_id, plan, grant, job in grants:
        try:
            approved_environment(db, task_id, json.loads(plan), json.loads(job)["started_epoch"])
            binding = json.loads(grant)["deployment_pid_binding"]
            return {k: binding[k] for k in ("docker_parent", "machine_identity", "boot_id", "cgroup_device")}
        except (KeyError, OSError, TypeError, ValueError, AttributeError, IndexError):
            continue
