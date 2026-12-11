"""Pre-launch workspace identity and read-only residual inventory for Owner-operated PD trials."""

import json
import os
import re
import stat
import time
from concurrent.futures import ThreadPoolExecutor
from functools import cache
from pathlib import Path

from . import fleet_worker
from .node_source import node_source
from .pd_sandbox import executor_marker, workspace_inventory
from .store import digest


def workspace_objects(layout, run_id, node_identity):
    """Recheck the executor marker; sample the actual directories, including the parent of a missing run."""
    state = workspace_inventory(layout, run_id, node_identity)
    base, model = Path(layout["base"]), Path(layout["model"])
    if (
        not base.is_absolute()
        or not model.is_absolute()
        or base.is_relative_to(model)
        or model.is_relative_to(base)
    ):
        raise ValueError("Registered model overlaps the run directory")

    def identity(path):
        row = path.lstat()
        if not stat.S_ISDIR(row.st_mode) or row.st_ino <= 0 or path.resolve(strict=True) != path:
            raise ValueError("Directory identity is missing or aliased")
        return [row.st_dev, row.st_ino]

    parent, source = identity(base.parent), identity(model)
    run = identity(base) if state == "present" else None
    if parent[0] != layout["root_device"] or run and run[0] != parent[0]:
        raise ValueError("Run staging is on a different device")
    if run and (source == run or source == parent or run == parent):
        raise ValueError("Model or run is a filesystem alias")
    return {"parent": parent, "model": source, "run": run}


def workspace_references(base, proc):
    """Bounded observations in the auditor's /proc view; permissions and mount aliases limit visibility."""
    cutoff = time.monotonic() + 3
    exact = str(base)
    prefix = exact + "/"

    def inside(value):
        value = value.removesuffix(" (deleted)")
        return value == exact or value.startswith(prefix)

    budget = 8 * 1024**2

    def bounded(path, limit):
        nonlocal budget
        if budget <= 0:
            raise ValueError("Observation exceeded its read budget")
        limit = min(budget, limit)
        with path.open("rb") as stream:
            data = stream.read(limit + 1)
        budget -= len(data)
        if len(data) > limit:
            raise ValueError("Observation exceeded its read budget")
        return data.decode(errors="surrogateescape")

    mounts = "unknown"
    try:
        table = bounded(proc / "self" / "mountinfo", 2**20).splitlines()
        if not table:
            raise ValueError("Empty mount inventory")
        paths = []
        for line in table:
            columns = line.split()
            if len(columns) < 10 or "-" not in columns[6:]:
                raise ValueError("Unreadable mount inventory")
            path = re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), columns[4])
            paths.append(path)
        mounts = "observed" if any(inside(path) for path in paths) else "none_observed"
    except (OSError, ValueError):
        pass

    incomplete = False
    seen = 0
    descriptors = 0
    try:
        with os.scandir(proc) as processes:
            for item in processes:
                if not item.name.isdecimal():
                    continue
                if (
                    seen >= 1024
                    or descriptors >= 16384
                    or budget <= 0
                    or time.monotonic() >= cutoff
                ):
                    incomplete = True
                    break
                seen += 1
                directory = proc / item.name
                for pointer in ("cwd", "root", "exe"):
                    try:
                        if inside(os.readlink(directory / pointer)):
                            return {"mounts": mounts, "holders": "observed"}
                    except OSError:
                        incomplete = True
                try:
                    with os.scandir(directory / "fd") as fds:
                        for fd in fds:
                            if descriptors >= 16384 or time.monotonic() >= cutoff:
                                incomplete = True
                                break
                            descriptors += 1
                            try:
                                if inside(os.readlink(fd.path)):
                                    return {"mounts": mounts, "holders": "observed"}
                            except OSError:
                                incomplete = True
                except OSError:
                    incomplete = True
                try:
                    for line in bounded(directory / "maps", 512 * 1024).splitlines():
                        fields = line.split(None, 5)
                        if len(fields) == 6 and inside(fields[5]):
                            return {"mounts": mounts, "holders": "observed"}
                except (OSError, ValueError):
                    incomplete = True
    except OSError:
        incomplete = True
    holders = "incomplete" if incomplete or not seen else "none_observed"
    return {"mounts": mounts, "holders": holders}


def inspect_workspace(request, check_node, container_inventory):
    """Fixed node operation; enumerate only registered run objects and return no host paths or process data."""
    check_node(request, require_boot=False)
    container = container_inventory(request)
    if container != "absent":
        return {"container": container, "workspace": "unconfirmed"}
    try:
        result = inspect_staging(request)
    except FileNotFoundError:
        result = {"workspace": "path_absent" if missing_staging_parent(request, check_node) else "unconfirmed"}
    except (OSError, ValueError, KeyError, RuntimeError):
        result = {"workspace": "unconfirmed"}
    final = container_inventory(request)
    if final != container:
        result = {"workspace": "changed_during_review"}
    return {"container": final, **result}


def inspect_staging(request):
    layout = request["workspace"]
    expected = layout["objects"]
    run, node = request["run_id"], request["node_identity"]
    first = workspace_objects(layout, run, node)
    if first["parent"] != expected["parent"] or first["model"] != expected["model"]:
        return {"workspace": "identity_changed"}
    if first["run"] is not None and first["run"] != expected["run"]:
        return {"workspace": "identity_changed"}
    base = Path(layout["base"])
    if first["run"] is None:
        result = {"workspace": "path_absent"}
    else:
        entries, revision = registered_entries(base, expected["run"])
        result = {
            "workspace": "remaining",
            "entries": entries,
            **workspace_references(base, Path("/proc")),
        }
        if registered_entries(base, expected["run"]) != (entries, revision):
            return {"workspace": "changed_during_review"}
    if workspace_objects(layout, run, node) != first:
        return {"workspace": "changed_during_review"}
    return result


def registered_entries(base, expected):
    # Pin the exact inode before enumerating. A renamed tree or a symlink cannot select a new target.
    if (
        os.scandir not in os.supports_fd
        or not hasattr(os, "O_NOFOLLOW")
        or not hasattr(os, "O_DIRECTORY")
    ):
        raise OSError("Pinned directory inventory is unavailable")
    fd = os.open(base, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        row = os.fstat(fd)
        if [row.st_dev, row.st_ino] != expected:
            raise ValueError("Workspace changed before inventory")
        with os.scandir(fd) as children:
            return count_entries(children, row)
    finally:
        os.close(fd)


def count_entries(children, row):
    entries = {"code": "absent", "env": "absent", "runtime": "absent", "other_entries": 0}
    revision = {}
    for count, entry in enumerate(children, 1):
        if count > 4096:
            raise ValueError("Run inventory exceeds its budget")
        if entry.name in {"code", "env", "runtime"}:
            child = entry.stat(follow_symlinks=False)
            revision[entry.name] = (child.st_dev, child.st_ino, child.st_ctime_ns)
            entries[entry.name] = "directory" if stat.S_ISDIR(child.st_mode) else "unrecognized"
        else:
            entries["other_entries"] += 1
    return entries, (row.st_ctime_ns, row.st_mtime_ns, revision)


@cache
def workspace_program():
    from .pd_owned_run import check_node, container_inventory

    functions = (
        fleet_worker.docker_access,
        fleet_worker.docker_environment,
        fleet_worker.docker,
        check_node,
        container_inventory,
        executor_marker,
        workspace_inventory,
        workspace_objects,
        valid_objects,
        missing_staging_parent,
        workspace_references,
        count_entries,
        registered_entries,
        inspect_staging,
        inspect_workspace,
    )
    return "\n".join(
        [
            "import json,os,re,stat,subprocess,sys,time",
            "from pathlib import Path",
            *(node_source(fn) for fn in functions),
            "print(json.dumps(inspect_workspace(json.load(sys.stdin),check_node,container_inventory)))",
        ]
    )


def valid_objects(value):
    if not isinstance(value, dict) or set(value) != {"parent", "model", "run"}:
        return False
    return all(
        isinstance(pair, list)
        and len(pair) == 2
        and all(type(n) is int for n in pair)
        and pair[0] >= 0
        and pair[1] > 0
        for pair in value.values()
    )


def missing_staging_parent(request, check_node):
    """Prove ENOENT for the single direct parent underneath the original, still registered executor."""
    from pathlib import Path

    layout = request["workspace"]
    root = Path(layout["executor_root"])
    run = request["run_id"]
    node = request["node_identity"]
    if (not valid_objects(layout["objects"]) or layout.get("node_identity") != node
            or not re.fullmatch("[a-f0-9]{32}", run) or not root.is_absolute()
            or Path(layout["base"]) != root / "pd-rehearsals" / run
            or root.resolve(strict=True) != root):
        return False
    check_node(request, require_boot=True)
    # The parent inode is gone. Pin the grandparent, verify the epoch and check the exact
    # child name using the descriptor. A dangling symlink or a replacement parent is present.
    flags = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY
    fd = os.open(root, flags)
    try:
        identity = os.fstat(fd)
        if (not stat.S_ISDIR(identity.st_mode) or identity.st_dev != layout["root_device"]
                or not os.path.samestat(identity, root.lstat())):
            return False
        for _ in range(2):
            marker = executor_marker(root / "pilot-executor.json")
            if (marker.get("executor_epoch") != layout["epoch"] or marker.get("node_identity") != node
                    or marker.get("owner_namespace") != layout["owner_namespace"]):
                return False
            try:
                os.stat("pd-rehearsals", dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError as exc:
                import errno
                if exc.errno != errno.ENOENT:
                    return False
            else:
                return False
        return root.resolve(strict=True) == root and os.path.samestat(identity, root.lstat())
    finally:
        os.close(fd)


def archived_evidence(db, history, bindings, owner_namespace):
    run, task = history["run_id"], history["task_id"]
    stages = history.get("stages") or []
    evidence = {
        "owner_receipt_sha256": digest(
            {
                key: history.get(key)
                for key in (
                    "run_id",
                    "task_id",
                    "execution_mode",
                    "baseline_role",
                    "server_id",
                    "plan_digest",
                    "binding_digest",
                    "workspace_digest",
                    "stages",
                )
            }
        )
    }
    missing = []
    if not all(
        valid_objects(p.get("workspace", {}).get("objects"))
        and p["workspace"].get("node_identity") == p["node_identity"]
        and p["workspace"].get("task_storage") in {"tmpfs", "dedicated_bind"}
        and p["workspace"].get("env_storage") in {"run_bind", "shared_cache", "unused"}
        for p in bindings.values()
    ):
        missing.append("prelaunch_workspace_identity_missing")
    terminal = {"workload_measured", "workload_incomplete", "interrupted", "generation_failed"}
    diagnostic = history.get("execution_mode") == "state_batch_diagnostic"
    if diagnostic:
        terminal.add("transport_benchmark_measured")
    if not history.get("workload_requests"):
        terminal.add("generation_observed")
    ended = stages and stages[-1].get("stage") in terminal and history.get("peer_path_collection") != "pending"
    if not ended and not (
        type(history.get("deadline")) is int and time.time() >= history["deadline"]
    ):
        missing.append("run_active")
    if history.get("container_cleanup_confirmed") is not True:
        missing.append("container_settlement_pending")
    if history.get("execution_mode") == "single_node_baseline":
        probe = next(
            (
                s
                for s in reversed(stages)
                if s.get("stage") in {"generation_observed", "generation_failed", "interrupted"}
            ),
            {},
        )
        if (
            probe.get("execution_mode") == "single_node_baseline"
            and re.fullmatch("[0-9a-f]{32}", str(probe.get("probe_id")))
        ) or (
            probe.get("stage") == "interrupted"
            and probe.get("failed_stage")
            and probe.get("error_type")
        ):
            evidence.update(baseline_probe_sha256=digest(probe), trial_stage=probe["stage"])
        else:
            missing.append("archived_baseline_probe_missing")
    elif diagnostic:
        from .pd_transport_benchmark import reviewed_benchmark

        saved = db.execute("SELECT data FROM pd_tasks WHERE id=?", (task,)).fetchone()
        try:
            report = reviewed_benchmark(db, retained_object(saved), run, owner_namespace)
        except (ValueError, KeyError, TypeError):
            report = None
        last = stages[-1] if stages else {}
        if report:
            evidence.update(transport_benchmark_sha256=report["evidence_sha256"], trial_stage="transport_benchmark_measured")
            if "peer_path" in report:
                evidence["peer_path"] = {"collection": report["peer_path"]["collection"],
                                         "receipt_sha256": digest(report["peer_path"])}
        elif last.get("stage") == "interrupted" and last.get("failed_stage") and last.get("error_type"):
            evidence.update(interruption_sha256=digest(last), trial_stage="interrupted")
        else:
            missing.append("archived_benchmark_missing")
    else:
        trial = db.execute(
            "SELECT t.summary,i.input_digest FROM pd_trials t JOIN pd_trial_inputs i ON t.id=i.id "
            "WHERE t.id=? AND t.task_id=?",
            (run, task),
        ).fetchone()
        summary = retained_object(trial)
        if (
            summary.get("run_id") == run
            and summary.get("plan_digest") == history.get("plan_digest")
            and summary.get("formal_acceptance") is False
            and re.fullmatch("[a-z_]{1,80}", str(summary.get("stage")))
            and re.fullmatch("[a-f0-9]{64}", str(trial[1]))
        ):
            evidence.update(
                trial_summary_sha256=digest(summary),
                trial_input_sha256=trial[1],
                trial_stage=summary["stage"],
            )
        else:
            missing.append("archived_trial_missing")
    if any(stage.get("stage") == "workload_measured" for stage in stages):
        row = db.execute(
            "SELECT raw,measured_digest FROM pd_runner_batches WHERE id=? AND task_id=?",
            (run, task),
        ).fetchone()
        raw = retained_object(row)
        if (
            isinstance(raw, dict)
            and set(raw) == {"measured", "warmup"}
            and all(isinstance(batch, dict) for batch in raw.values())
            and digest(raw["measured"]) == row[1]
        ):
            evidence.update(measured_sha256=row[1], batches_sha256=digest(raw))
        else:
            missing.append("archived_measurement_missing")
    return evidence, missing


def retained_object(row):
    try:
        value = json.loads(row[0]) if row else None
        return value if isinstance(value, dict) else {}
    except (TypeError, ValueError):
        return {}


def registered_workspace(service, key, proof):
    layout = proof["workspace"]
    executor = service.assets.executor(key)
    return (executor["root"] == layout["executor_root"] and executor["owner_namespace"] == layout["owner_namespace"]
            and executor["node_identity"] == proof["node_identity"] and executor["probe"]["executor_epoch"] == layout["epoch"]
            and executor["storage_devices"]["root"] == layout["root_device"])


def cleanup_plan_prepared(service, task_id, run_id):
    """Archive the most recent Owner cleanup review locally; no node, resource lock or lease is mutated."""
    from .pd_owned_run import _cleanup_node, _stored_run

    if not isinstance(run_id, str) or not re.fullmatch("[a-f0-9]{32}", run_id):
        raise ValueError("Invalid rehearsal run ID")
    with service.store.db() as db:
        history, bindings = _stored_run(db, task_id, run_id)
        evidence, archived_reasons = archived_evidence(db, history, bindings, digest(str(service.root)))
    reasons = archived_reasons.copy()
    started = time.time()
    program = workspace_program()

    def inventory(key):
        proof = bindings[key]
        try:
            server = _cleanup_node(service, key, proof)
            if (
                server.get("enabled") is not True
                or server["revision"] != proof["binding"]["server_revision"]
            ):
                raise ValueError("Original server registration changed")
            if not registered_workspace(service, key, proof):
                raise ValueError("Current executor differs from pre-launch registration")
            raw = service.assets.transport.exchange(
                server,
                ["python3", "-B", "-c", program],
                {**proof, "server_id": key, "run_id": run_id},
                timeout=60,
            )
            return checked_observation(raw, proof["workspace"])
        except Exception as exc:
            return {
                "workspace": "unconfirmed",
                "container": "unconfirmed",
                "error_type": type(exc).__name__,
            }

    nodes = {key: {"workspace": "unobserved", "container": "unobserved"} for key in bindings}
    if not reasons:
        with ThreadPoolExecutor(max_workers=2) as pool:
            nodes = dict(zip(bindings, pool.map(inventory, bindings), strict=True))
    state = "blocked"
    if not reasons:
        if any(value["container"] != "absent" for value in nodes.values()):
            reasons.append("registered_containers_not_confirmed_absent")
        if all(value["workspace"] == "path_absent" for value in nodes.values()):
            state = "paths_absent"
        elif any(
            value["workspace"] not in {"path_absent", "remaining"} for value in nodes.values()
        ):
            reasons.append("workspace_identity_unconfirmed")
        else:
            state = "owner_review_required"
            reasons.append("exclusive_access_not_established")
            if any(value.get("mounts") == "observed" for value in nodes.values()):
                reasons.append("subtree_mount_observed")
            if any(value.get("holders") == "observed" for value in nodes.values()):
                reasons.append("process_reference_observed")
            if any(
                value.get("holders") == "incomplete" or value.get("mounts") == "unknown"
                for value in nodes.values()
            ):
                reasons.append("inventory_incomplete")
    actions = []
    if state == "owner_review_required":
        actions = [
            "locate_remaining_entries_under_registered_executor",
            "coordinate_exclusive_maintenance_with_node_owner",
            "resolve_mounts_and_holders_before_removing_verified_run_staging",
            "repeat_cleanup_plan",
        ]
    elif state == "blocked":
        actions_by_reason = {
            "prelaunch_workspace_identity_missing": "consult_original_owner_staging_record",
            "run_active": "wait_for_run_to_finish",
            "container_settlement_pending": "settle_registered_containers",
            "archived_trial_missing": "archive_trial_receipt",
            "archived_baseline_probe_missing": "inspect_owner_probe_receipt",
            "archived_measurement_missing": "verify_local_workload_archive",
            "archived_benchmark_missing": "verify_local_transport_archive",
            "registered_containers_not_confirmed_absent": "verify_original_container_inventory",
            "workspace_identity_unconfirmed": "verify_original_node_epoch_and_workspace",
        }
        actions = [actions_by_reason[reason] for reason in reasons]
    review = {
        "task_id": task_id,
        "run_id": run_id,
        "plan_digest": history["plan_digest"],
        "state": state,
        "next_steps": actions,
        "mutation_performed": False,
        "formal_acceptance": False,
        "reasons": reasons,
        "nodes": nodes,
        "registered_executor_relative_path": f"pd-rehearsals/{run_id}",
        "evidence": evidence,
        "reviewed_at": started,
    }
    with service.store.db() as db:
        db.execute("BEGIN IMMEDIATE")
        current, bound = _stored_run(db, task_id, run_id)
        if archived_evidence(db, current, bound, digest(str(service.root))) != (evidence, archived_reasons):
            raise ValueError("Local evidence changed during cleanup review; repeat the review")
        previous = current.get("workspace_cleanup_plan")
        if previous and previous["reviewed_at"] > started:
            return previous
        current["workspace_cleanup_plan"] = review
        db.execute(
            "UPDATE pd_rehearsal_runs SET receipt=? WHERE id=? AND task_id=?",
            (json.dumps(current), run_id, task_id),
        )
    return review


def checked_observation(raw, workspace):
    """Allowlist a fixed node response before persisting the Owner's local review."""
    container, state = raw["container"], raw["workspace"]
    if container not in {"original", "conflict", "absent"} or state not in {
        "unconfirmed",
        "remaining",
        "path_absent",
        "identity_changed",
        "changed_during_review",
    }:
        raise ValueError("Unrecognized workspace observation")
    if container != "absent" and state in {"path_absent", "remaining"}:
        raise ValueError("Unexpected workspace observation for an existing container")
    row = {"container": container, "workspace": state, "env_storage": workspace["env_storage"]}
    if workspace["task_storage"] == "tmpfs":
        row["task_storage"] = (
            "container_tmpfs_removed" if container == "absent" else "container_tmpfs_unconfirmed"
        )
    else:
        row["task_storage"] = "host_dedicated_tmpfs"
    if state == "remaining":
        entries = raw["entries"]
        if (
            raw["mounts"] not in {"observed", "none_observed", "unknown"}
            or raw["holders"] not in {"observed", "none_observed", "incomplete"}
            or set(entries) != {"code", "env", "runtime", "other_entries"}
            or any(
                entries[k] not in {"directory", "absent", "unrecognized"}
                for k in ("code", "env", "runtime")
            )
            or type(entries["other_entries"]) is not int
            or not 0 <= entries["other_entries"] <= 4096
        ):
            raise ValueError("Incomplete residual inventory")
        row.update(
            mounts=raw["mounts"],
            holders=raw["holders"],
            entries=entries,
            visibility="auditor_namespace_snapshot",
        )
    return row
